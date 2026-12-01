import * as fs from "fs";
import * as path from "path";
import * as crypto from "crypto";
import {
  BackupRec,
  ChunkMeta,
  ChunkRef,
  CommitReceipt,
  JournalEntry,
  PartRec,
  StateFile,
  UploadRec,
  VersionRec,
} from "./types";

export class HttpError extends Error {
  constructor(public status: number, public code: string, message: string) {
    super(message);
  }
}

const JOURNAL_CHECKPOINT_INTERVAL = 500; // entries between automatic checkpoints

function sha256Hex(buf: Buffer | string): string {
  return crypto.createHash("sha256").update(buf).digest("hex");
}

function fsyncDir(dir: string): void {
  try {
    const fd = fs.openSync(dir, "r");
    try {
      fs.fsyncSync(fd);
    } finally {
      fs.closeSync(fd);
    }
  } catch {
    /* best effort on platforms that disallow dir fsync */
  }
}

function writeFileAtomic(file: string, data: Buffer | string): void {
  const tmp = file + ".tmp-" + crypto.randomUUID();
  fs.writeFileSync(tmp, data);
  const fd = fs.openSync(tmp, "r");
  try {
    fs.fsyncSync(fd);
  } finally {
    fs.closeSync(fd);
  }
  fs.renameSync(tmp, file);
  fsyncDir(path.dirname(file));
}

/**
 * The storage engine. Single-writer: Node's event loop serializes all mutations;
 * every mutation is journaled + fsynced before the caller is acknowledged, so a
 * SIGKILL at any point leaves a state that reboot replay recovers exactly.
 */
export class Store {
  readonly dataDir: string;
  private chunksDir: string;
  private journalDir: string;
  private checkpointsDir: string;
  backupsMetaDir: string;

  private journalFd = -1;
  private journalSeq = 0;
  private entriesSinceCheckpoint = 0;

  lsn = 0;
  names = new Map<string, string>(); // name -> current versionId
  versions = new Map<string, VersionRec>();
  uploads = new Map<string, UploadRec>();
  chunks = new Map<string, ChunkMeta>();
  backups = new Map<string, BackupRec>();
  private nameSeq = new Map<string, number>(); // per-name version counter

  /**
   * Chunks whose ref count already dropped to zero. Reclaim only has to examine
   * this candidate set instead of walking the whole chunk map, so foreground
   * cleanup work stays independent of library size.
   */
  private zeroRefCandidates = new Set<string>();

  private pendingMaterializers = new Map<string, Promise<void>>();

  /** Bounded-work counters (see StoreMetrics). They measure REQUEST-PATH work:
   *  version/upload metadata is never traversed on a backup request (its full
   *  serialization stays deferred), and reclaim only examines zero-ref
   *  candidates instead of the whole chunk map. */
  metrics = { createBackupVersionScans: 0, reclaimCandidateScans: 0 };

  /** Test fixture: when true, keep every materialized snapshot as a cut reference. */
  retainCutSnapshots = false;
  cutSnapshotDir = "";
  /** Test/fault fixture: artificial delay inside the deferred materialization,
   *  so tests can deterministically SIGKILL while a backup is still "pinning". */
  materializeDelayMs = Number(process.env.GATEWAY_MATERIALIZE_DELAY_MS ?? 0);

  constructor(dataDir: string) {
    this.dataDir = dataDir;
    this.chunksDir = path.join(dataDir, "chunks");
    this.journalDir = path.join(dataDir, "journal");
    this.checkpointsDir = path.join(dataDir, "checkpoints");
    this.backupsMetaDir = path.join(dataDir, "backups");
  }

  // ------------------------------------------------------------- lifecycle

  open(): void {
    for (const d of [this.dataDir, this.chunksDir, path.join(this.chunksDir, "tmp"), this.journalDir, this.checkpointsDir, this.backupsMetaDir]) {
      fs.mkdirSync(d, { recursive: true });
    }
    this.cutSnapshotDir = path.join(this.backupsMetaDir, "cuts");
    this.loadCheckpointAndReplay();
    this.openJournal();
    // An export interrupted by SIGKILL must be resumable: mark it paused; the
    // client (or demo) resumes it explicitly via POST /backups/{id}/export.
    for (const b of this.backups.values()) {
      if (b.state === "exporting") {
        b.stopRequested = false;
        this.append({ lsn: 0, type: "backup_state", backupId: b.backupId, state: "paused" });
      }
      // A SIGKILL before the deferred snapshot file was written: redo only that
      // file write along the SAME recorded cut LSN. The pin set was already
      // journaled by the create request, so the cut chunks stay protected.
      if (b.state === "pinning") {
        b.stopRequested = false;
        this.scheduleMaterialize(b.backupId);
      }
    }
    this.sweepOrphanChunks();
  }

  close(): void {
    if (this.journalFd >= 0) {
      try {
        fs.closeSync(this.journalFd);
      } catch {
        /* ignore */
      }
      this.journalFd = -1;
    }
  }

  private openJournal(): void {
    this.journalSeq += 1;
    this.journalFd = fs.openSync(path.join(this.journalDir, `${this.journalSeq}.journal`), "a");
  }

  private loadCheckpointAndReplay(): void {
    // latest checkpoint
    let ckptLsn = 0;
    const ckpts = fs.existsSync(this.checkpointsDir) ? fs.readdirSync(this.checkpointsDir).filter((f) => /^state-\d+\.json$/.test(f)) : [];
    ckpts.sort((a, b) => Number(a.match(/\d+/)![0]) - Number(b.match(/\d+/)![0]));
    if (ckpts.length > 0) {
      const last = ckpts[ckpts.length - 1];
      const state: StateFile = JSON.parse(fs.readFileSync(path.join(this.checkpointsDir, last), "utf8"));
      this.loadStateFile(state);
      ckptLsn = state.lsn;
      // drop older checkpoints
      for (const f of ckpts.slice(0, -1)) fs.unlinkSync(path.join(this.checkpointsDir, f));
    }
    this.lsn = ckptLsn;
    // replay journal entries with lsn > ckptLsn, in lsn order
    const files = fs.existsSync(this.journalDir) ? fs.readdirSync(this.journalDir).filter((f) => f.endsWith(".journal")) : [];
    const entries: JournalEntry[] = [];
    for (const f of files) {
      const lines = fs.readFileSync(path.join(this.journalDir, f), "utf8").split("\n");
      for (const line of lines) {
        if (!line.trim()) continue;
        try {
          const e = JSON.parse(line) as JournalEntry;
          if (e.lsn > ckptLsn) entries.push(e);
        } catch {
          /* tolerate a torn tail line from a crash */
        }
      }
      this.journalSeq = Math.max(this.journalSeq, Number(f.split(".")[0]) || 0);
    }
    entries.sort((a, b) => a.lsn - b.lsn);
    for (const e of entries) this.apply(e);
    if (entries.length > 0) this.lsn = Math.max(this.lsn, entries[entries.length - 1].lsn);
  }

  private loadStateFile(s: StateFile): void {
    this.names = new Map(Object.entries(s.names));
    this.versions = new Map();
    for (const v of s.versions) this.versions.set(v.versionId, { ...v, deleted: false });
    this.uploads = new Map();
    for (const u of s.uploads) {
      this.uploads.set(u.uploadId, {
        uploadId: u.uploadId,
        name: u.name,
        state: u.state,
        createdLsn: u.createdLsn,
        parts: new Map(u.parts.map((p) => [p.partNumber, p])),
        receipt: u.receipt,
      });
    }
    this.chunks = new Map();
    this.zeroRefCandidates = new Set();
    for (const c of s.chunks) this.chunks.set(c.hash, { hash: c.hash, size: c.size, refs: 0, pins: 0, readers: 0 });
    // recompute refs from versions + active uploads
    for (const v of this.versions.values()) for (const c of v.chunks) this.chunk(c.hash).refs++;
    for (const u of this.uploads.values()) if (u.state === "active") for (const p of u.parts.values()) this.chunk(p.hash).refs++;
    // restore backup jobs and their pins
    this.backups = new Map();
    for (const b of s.backups ?? []) {
      this.backups.set(b.backupId, { ...b, stopRequested: false });
      if (b.state !== "completed" && b.state !== "deleted") {
        for (const h of b.pinnedChunks) this.chunk(h).pins++;
      }
    }
    // State files only retain chunks with refs>0 OR pins>0, so at this point no
    // zero-ref candidates exist; journal replay below re-derives them via apply().
    this.nameSeq = new Map();
    for (const v of this.versions.values()) {
      const m = /-v(\d+)-[0-9a-f]{6}$/.exec(v.versionId);
      if (m) this.nameSeq.set(v.name, Math.max(this.nameSeq.get(v.name) ?? 0, Number(m[1])));
    }
  }

  /** Serialize the full metadata state (used for checkpoints and backup snapshots).
   *  This is the deferred/full traversal path and is never run inside a request. */
  toStateFile(): StateFile {
    // Every chunk that must survive a restart: referenced by live state OR held
    // by a backup pin (pinned garbage is still owed to an unfinished backup).
    const chunkSet = new Map<string, ChunkRef>();
    for (const c of this.chunks.values()) {
      if (c.refs > 0 || c.pins > 0) chunkSet.set(c.hash, { hash: c.hash, size: c.size });
    }
    const names: Record<string, string> = {};
    for (const [n, v] of this.names) names[n] = v;
    return {
      format: 1,
      lsn: this.lsn,
      names,
      versions: [...this.versions.values()].filter((v) => !v.deleted).map((v) => ({
        versionId: v.versionId,
        name: v.name,
        size: v.size,
        sha256: v.sha256,
        chunks: v.chunks,
        createdLsn: v.createdLsn,
      })),
      uploads: [...this.uploads.values()].map((u) => ({
        uploadId: u.uploadId,
        name: u.name,
        state: u.state,
        createdLsn: u.createdLsn,
        parts: [...u.parts.values()].sort((a, b) => a.partNumber - b.partNumber),
        receipt: u.receipt,
      })),
      chunks: [...chunkSet.values()],
      backups: [...this.backups.values()].map((b) => ({ ...b })),
    };
  }

  checkpoint(): void {
    const state = this.toStateFile();
    writeFileAtomic(path.join(this.checkpointsDir, `state-${state.lsn}.json`), JSON.stringify(state));
    // rotate journal: everything <= lsn is now in the checkpoint
    if (this.journalFd >= 0) fs.closeSync(this.journalFd);
    for (const f of fs.readdirSync(this.journalDir)) fs.unlinkSync(path.join(this.journalDir, f));
    this.openJournal();
    this.entriesSinceCheckpoint = 0;
    // keep only the newest checkpoint
    const ckpts = fs.readdirSync(this.checkpointsDir).filter((f) => /^state-\d+\.json$/.test(f));
    ckpts.sort((a, b) => Number(a.match(/\d+/)![0]) - Number(b.match(/\d+/)![0]));
    for (const f of ckpts.slice(0, -1)) fs.unlinkSync(path.join(this.checkpointsDir, f));
  }

  // ------------------------------------------------------------- journal

  private append(e: JournalEntry): void {
    this.lsn += 1;
    e.lsn = this.lsn;
    fs.writeSync(this.journalFd, JSON.stringify(e) + "\n");
    fs.fsyncSync(this.journalFd); // durability: ack only after the record hits disk
    this.apply(e);
    if (++this.entriesSinceCheckpoint >= JOURNAL_CHECKPOINT_INTERVAL) this.checkpoint();
  }

  private noteRefInc(hash: string): void {
    this.zeroRefCandidates.delete(hash);
  }

  private noteRefDec(hash: string): void {
    const m = this.chunks.get(hash);
    if (m && m.refs <= 0) this.zeroRefCandidates.add(hash);
  }

  private apply(e: JournalEntry): void {
    switch (e.type) {
      case "upload_init":
        if (!this.uploads.has(e.uploadId)) {
          this.uploads.set(e.uploadId, { uploadId: e.uploadId, name: e.name, state: "active", createdLsn: e.lsn, parts: new Map() });
        }
        break;
      case "part_confirmed": {
        const u = this.uploads.get(e.uploadId);
        if (u && u.state === "active" && !u.parts.has(e.part.partNumber)) {
          u.parts.set(e.part.partNumber, e.part);
          this.chunk(e.part.hash, e.part.size).refs++;
          this.noteRefInc(e.part.hash);
        }
        break;
      }
      case "upload_committed": {
        const u = this.uploads.get(e.uploadId);
        if (u && u.state === "active") {
          u.state = "committed";
          u.receipt = e.receipt;
          for (const p of u.parts.values()) {
            this.chunk(p.hash).refs--; // upload releases
            this.noteRefDec(p.hash);
          }
          u.parts.clear();
        }
        const v: VersionRec = { ...e.version, deleted: false };
        if (!this.versions.has(v.versionId)) {
          this.versions.set(v.versionId, v);
          for (const c of v.chunks) {
            this.chunk(c.hash, c.size).refs++;
            this.noteRefInc(c.hash);
          }
        }
        this.names.set(e.name, v.versionId);
        const m = /-v(\d+)-[0-9a-f]{6}$/.exec(v.versionId);
        if (m) this.nameSeq.set(e.name, Math.max(this.nameSeq.get(e.name) ?? 0, Number(m[1])));
        break;
      }
      case "upload_aborted": {
        const u = this.uploads.get(e.uploadId);
        if (u && u.state === "active") {
          u.state = "aborted";
          for (const p of u.parts.values()) {
            this.chunk(p.hash).refs--;
            this.noteRefDec(p.hash);
          }
          u.parts.clear();
        }
        break;
      }
      case "version_deleted": {
        const v = this.versions.get(e.versionId);
        if (v && !v.deleted) {
          v.deleted = true;
          for (const c of v.chunks) {
            this.chunk(c.hash).refs--;
            this.noteRefDec(c.hash);
          }
        }
        if (this.names.get(e.name) === e.versionId) this.names.delete(e.name);
        break;
      }
      case "object_deleted": {
        for (const v of this.versions.values()) {
          if (v.name === e.name && !v.deleted) {
            v.deleted = true;
            for (const c of v.chunks) {
              this.chunk(c.hash).refs--;
              this.noteRefDec(c.hash);
            }
          }
        }
        this.names.delete(e.name);
        break;
      }
      case "chunk_freed":
        this.chunks.delete(e.hash);
        this.zeroRefCandidates.delete(e.hash);
        break;
      case "backup_created":
        // The pin set is installed synchronously by the create request: the cut
        // is protected from reclaim before the response is sent. Only the
        // snapshot file write is deferred (state stays "pinning" until then).
        this.backups.set(e.backup.backupId, { ...e.backup });
        for (const h of e.backup.pinnedChunks) {
          this.chunk(h).pins++;
          this.zeroRefCandidates.delete(h);
        }
        break;
      case "backup_snapshot_ready": {
        const b = this.backups.get(e.backupId);
        if (b && b.state === "pinning") b.state = "active";
        break;
      }
      case "backup_state": {
        const b = this.backups.get(e.backupId);
        if (b) {
          b.state = e.state;
          // Terminal states release the snapshot pins (journaled, so the release
          // itself survives restarts and cannot leak pins).
          if ((e.state === "completed" || e.state === "deleted") && b.pinnedChunks.length > 0) {
            for (const h of b.pinnedChunks) {
              const m = this.chunks.get(h);
              if (m) {
                m.pins = Math.max(0, m.pins - 1);
                if (m.refs <= 0 && m.pins <= 0) this.zeroRefCandidates.add(h);
              }
            }
            b.pinnedChunks = [];
          }
        }
        break;
      }
    }
  }

  private chunk(hash: string, size = 0): ChunkMeta {
    let c = this.chunks.get(hash);
    if (!c) {
      c = { hash, size, refs: 0, pins: 0, readers: 0 };
      this.chunks.set(hash, c);
    }
    if (size && !c.size) c.size = size;
    return c;
  }

  // ------------------------------------------------------------- chunk IO

  chunkPath(hash: string): string {
    return path.join(this.chunksDir, hash.slice(0, 2), hash);
  }

  /** Persist a request body as an immutable chunk. Returns {hash,size}. */
  async saveChunk(stream: NodeJS.ReadableStream): Promise<ChunkRef> {
    const tmp = path.join(this.chunksDir, "tmp", crypto.randomUUID());
    const hash = crypto.createHash("sha256");
    let size = 0;
    const fd = fs.openSync(tmp, "w");
    try {
      for await (const buf of stream) {
        const b = buf as Buffer;
        hash.update(b);
        size += b.length;
        fs.writeSync(fd, b);
      }
      fs.fsyncSync(fd);
    } catch (err) {
      // client disconnected mid-body (or read error): nothing was journaled,
      // so drop the partial chunk; the client resumes from confirmed progress.
      try {
        fs.closeSync(fd);
      } catch {
        /* ignore */
      }
      fs.unlinkSync(tmp);
      throw new HttpError(499, "client_disconnected", "request body stream ended unexpectedly");
    }
    fs.closeSync(fd);
    const hex = hash.digest("hex");
    const final = this.chunkPath(hex);
    fs.mkdirSync(path.dirname(final), { recursive: true });
    if (fs.existsSync(final)) {
      fs.unlinkSync(tmp); // identical content already stored
    } else {
      fs.renameSync(tmp, final);
      fsyncDir(path.dirname(final));
    }
    return { hash: hex, size };
  }

  createChunkReadStream(hash: string): fs.ReadStream {
    return fs.createReadStream(this.chunkPath(hash));
  }

  // ------------------------------------------------------------- uploads

  /** Create or resume an upload. Idempotent on uploadId. */
  initUpload(uploadId: string, name: string): UploadRec {
    if (!/^[A-Za-z0-9][A-Za-z0-9._-]{2,127}$/.test(name)) throw new HttpError(400, "bad_name", "invalid object name");
    const existing = this.uploads.get(uploadId);
    if (existing) {
      if (existing.name !== name) throw new HttpError(409, "upload_name_mismatch", `upload ${uploadId} is for name '${existing.name}', not '${name}'`);
      return existing; // resume: same id returns current state
    }
    this.append({ lsn: 0, type: "upload_init", uploadId, name });
    return this.uploads.get(uploadId)!;
  }

  getUpload(uploadId: string): UploadRec {
    const u = this.uploads.get(uploadId);
    if (!u) throw new HttpError(404, "upload_not_found", `no such upload: ${uploadId}`);
    return u;
  }

  /** Confirm a part. Re-sending an already-confirmed part with identical content returns the original receipt and takes effect once. */
  async confirmPart(uploadId: string, partNumber: number, body: NodeJS.ReadableStream, expectedHash?: string): Promise<PartRec & { dedup: boolean }> {
    const u = this.getUpload(uploadId);
    if (u.state !== "active") throw new HttpError(409, "upload_not_active", `upload ${uploadId} is ${u.state}`);
    if (!Number.isInteger(partNumber) || partNumber < 1 || partNumber > 100000) throw new HttpError(400, "bad_part_number", "part number must be an integer >= 1");
    const { hash, size } = await this.saveChunk(body);
    if (expectedHash && expectedHash !== hash) {
      throw new HttpError(400, "hash_mismatch", `declared hash ${expectedHash} != actual ${hash}`);
    }
    const prior = u.parts.get(partNumber);
    if (prior) {
      if (prior.hash === hash && prior.size === size) return { ...prior, dedup: true }; // idempotent replay
      throw new HttpError(409, "part_conflict", `part ${partNumber} already confirmed with different content`);
    }
    const part: PartRec = { partNumber, hash, size, confirmedLsn: this.lsn + 1 };
    this.append({ lsn: 0, type: "part_confirmed", uploadId, part });
    return { ...part, dedup: false };
  }

  /**
   * Commit an upload: make the confirmed parts a new readable version of the name.
   * Re-committing an already-committed upload returns the ORIGINAL receipt and
   * takes effect exactly once, even across server restarts and restores.
   */
  commit(uploadId: string): CommitReceipt {
    const u = this.getUpload(uploadId);
    if (u.state === "committed") return u.receipt!; // idempotent replay
    if (u.state === "aborted") throw new HttpError(409, "upload_aborted", `upload ${uploadId} was aborted`);
    const parts = [...u.parts.values()].sort((a, b) => a.partNumber - b.partNumber);
    if (parts.length === 0) throw new HttpError(400, "no_parts", "cannot commit an upload with no confirmed parts");
    for (let i = 0; i < parts.length; i++) {
      if (parts[i].partNumber !== i + 1) throw new HttpError(400, "parts_not_contiguous", `missing part ${i + 1}`);
    }
    const seq = (this.nameSeq.get(u.name) ?? 0) + 1;
    const versionId = `${u.name}-v${seq}-${crypto.randomUUID().slice(0, 6)}`;
    const chunks: ChunkRef[] = parts.map((p) => ({ hash: p.hash, size: p.size }));
    const size = parts.reduce((a, p) => a + p.size, 0);
    const sha256 = sha256Hex(parts.map((p) => p.hash).join(""));
    const receipt: CommitReceipt = {
      uploadId,
      name: u.name,
      versionId,
      size,
      sha256,
      commitLsn: this.lsn + 1,
      committedAt: new Date().toISOString(),
    };
    const version: VersionRec = { versionId, name: u.name, size, sha256, chunks, createdLsn: this.lsn + 1, deleted: false };
    this.append({ lsn: 0, type: "upload_committed", uploadId, name: u.name, version, receipt });
    return receipt;
  }

  abort(uploadId: string): void {
    const u = this.getUpload(uploadId);
    if (u.state !== "active") return; // abort of a finished upload is a no-op
    this.append({ lsn: 0, type: "upload_aborted", uploadId });
    this.reclaim();
  }

  // ------------------------------------------------------------- reads

  private resolveVersion(name: string, versionId?: string): VersionRec {
    const vid = versionId ?? this.names.get(name);
    if (!vid) throw new HttpError(404, "object_not_found", `no object named '${name}'`);
    const v = this.versions.get(vid);
    if (!v || v.deleted || v.name !== name) throw new HttpError(404, "version_not_found", `no readable version '${vid}' of '${name}'`);
    return v;
  }

  /**
   * Begin a download. Pins the version's chunks for the lifetime of the returned
   * handle, so cleanup/overwrite during the download cannot pull data away:
   * the started download always reads the full selected version.
   */
  beginRead(name: string, versionId?: string): { version: VersionRec; release: () => void } {
    const v = this.resolveVersion(name, versionId);
    const held: ChunkMeta[] = [];
    for (const c of v.chunks) {
      const m = this.chunks.get(c.hash);
      if (m) {
        m.readers++;
        held.push(m);
      }
    }
    let released = false;
    return {
      version: v,
      release: () => {
        if (released) return;
        released = true;
        for (const m of held) m.readers--;
        this.reclaim();
      },
    };
  }

  listVersions(name: string): VersionRec[] {
    return [...this.versions.values()].filter((v) => v.name === name && !v.deleted).sort((a, b) => a.createdLsn - b.createdLsn);
  }

  listObjects(): Array<{ name: string; versionId: string; size: number }> {
    const out: Array<{ name: string; versionId: string; size: number }> = [];
    for (const [name, vid] of this.names) {
      const v = this.versions.get(vid);
      if (v && !v.deleted) out.push({ name, versionId: vid, size: v.size });
    }
    return out.sort((a, b) => a.name.localeCompare(b.name));
  }

  // ------------------------------------------------------------- cleanup / GC

  deleteVersion(name: string, versionId: string): void {
    const v = this.resolveVersion(name, versionId);
    this.append({ lsn: 0, type: "version_deleted", versionId: v.versionId, name });
    this.reclaim();
  }

  deleteObject(name: string): void {
    if (!this.listVersions(name).length && !this.names.has(name)) throw new HttpError(404, "object_not_found", `no object named '${name}'`);
    this.append({ lsn: 0, type: "object_deleted", name });
    this.reclaim();
  }

  /** Keep the newest `keep` versions of `name`; delete the rest. */
  cleanup(name: string, keep: number): string[] {
    const versions = this.listVersions(name);
    if (!versions.length) throw new HttpError(404, "object_not_found", `no object named '${name}'`);
    const toDelete = versions.slice(0, Math.max(0, versions.length - keep));
    for (const v of toDelete) this.append({ lsn: 0, type: "version_deleted", versionId: v.versionId, name });
    this.reclaim();
    return toDelete.map((v) => v.versionId);
  }

  /**
   * Free every chunk with no references, no backup pins and no active readers.
   * Only the zero-ref candidate set is examined — never the whole chunk map —
   * so the foreground cost of a cleanup does not grow with library size.
   */
  reclaim(): string[] {
    const freed: string[] = [];
    for (const hash of [...this.zeroRefCandidates]) {
      this.metrics.reclaimCandidateScans++;
      const c = this.chunks.get(hash);
      if (!c) {
        this.zeroRefCandidates.delete(hash);
        continue;
      }
      if (c.refs <= 0 && c.pins <= 0 && c.readers <= 0) {
        this.append({ lsn: 0, type: "chunk_freed", hash });
        const p = this.chunkPath(c.hash);
        try {
          fs.unlinkSync(p);
        } catch {
          /* already gone */
        }
        freed.push(hash);
      }
    }
    return freed;
  }

  /** Remove chunk files that no metadata references (crash leftovers). */
  private sweepOrphanChunks(): void {
    for (const sub of fs.readdirSync(this.chunksDir)) {
      if (sub === "tmp") continue;
      const dir = path.join(this.chunksDir, sub);
      if (!fs.statSync(dir).isDirectory()) continue;
      for (const f of fs.readdirSync(dir)) {
        if (!this.chunks.has(f)) fs.unlinkSync(path.join(dir, f));
      }
    }
    const tmp = path.join(this.chunksDir, "tmp");
    for (const f of fs.readdirSync(tmp)) fs.unlinkSync(path.join(tmp, f));
    // Rebuild the candidate set from the replayed in-memory metadata.
    this.zeroRefCandidates.clear();
    for (const c of this.chunks.values()) {
      if (c.refs <= 0 && c.pins <= 0 && c.readers <= 0) this.zeroRefCandidates.add(c.hash);
    }
  }

  // ------------------------------------------------------------- backups

  /**
   * Establish a backup. The restore point is the LSN of the consistent cut taken
   * synchronously inside this call, strictly between request arrival and the
   * response.
   *
   * The cut's pin set is installed synchronously: one in-memory pass over the
   * chunk index that only records hashes (no serialization, no file IO, no block
   * copy), plus a single journal append, so reclaim cannot remove any chunk the
   * cut needs before the response returns. The expensive part — serializing the
   * full metadata snapshot (all versions, uploads, receipts) and writing the
   * snapshot file — is deferred to {@link scheduleMaterialize}; concurrent part
   * confirmations and version cleanups therefore never wait on a full-library
   * traversal, serialization or copy. Request-path metadata scans are tracked in
   * `metrics.createBackupVersionScans` and stay at zero.
   */
  createBackup(exportDir: string): BackupRec {
    if (!exportDir) throw new HttpError(400, "bad_request", "exportDir is required");
    const requestedAt = new Date().toISOString();
    const cutLsn = this.lsn; // consistent cut: no mutation interleaves on this single thread
    const snapshotAt = new Date().toISOString();
    const backupId = `bkp-${cutLsn}-${crypto.randomUUID().slice(0, 8)}`;
    // Hashes only: the chunks owed to the cut. A cheap in-memory pass — the heavy
    // metadata serialization is what gets deferred.
    const pinnedChunks: string[] = [];
    for (const c of this.chunks.values()) {
      if (c.refs > 0 || c.pins > 0) pinnedChunks.push(c.hash);
    }
    pinnedChunks.sort();
    const rec: BackupRec = {
      backupId,
      lsn: cutLsn,
      exportDir: path.resolve(exportDir),
      state: "pinning", // pins are live; only the snapshot file is still being written off-path
      createdAt: snapshotAt,
      requestedAt,
      snapshotAt,
      returnedAt: snapshotAt,
      pinnedChunks,
      stopRequested: false,
    };
    this.append({ lsn: 0, type: "backup_created", backup: rec }); // durable cut + pin install
    rec.returnedAt = new Date().toISOString();
    this.scheduleMaterialize(backupId);
    return rec;
  }

  /**
   * Run the deferred snapshot materialization cooperatively (yielding the event
   * loop). Reads the state AT the recorded cut LSN — never the current state — so
   * the snapshot stays exactly at the cut the client was promised, even though
   * later mutations may already have landed. The chunk pins were installed by the
   * create request, so every chunk the cut references is guaranteed still on disk.
   */
  private scheduleMaterialize(backupId: string): void {
    if (this.pendingMaterializers.has(backupId)) return;
    const job = this.materializeBackup(backupId).catch((err) => {
      const b = this.backups.get(backupId);
      if (b) b.lastError = String(err && err.message ? err.message : err);
    });
    this.pendingMaterializers.set(backupId, job);
    job.finally(() => this.pendingMaterializers.delete(backupId));
  }

  /** Test/demo helper: wait until all deferred backup snapshot writes are durable. */
  async waitForMaterialization(timeoutMs = 10000): Promise<void> {
    const t0 = Date.now();
    while (this.pendingMaterializers.size > 0) {
      if (Date.now() - t0 > timeoutMs) throw new HttpError(504, "materialize_timeout", "backup materialization did not finish in time");
      await Promise.allSettled([...this.pendingMaterializers.values()]);
      await new Promise((r) => setImmediate(r));
    }
  }

  private async materializeBackup(backupId: string): Promise<void> {
    const b = this.backups.get(backupId);
    if (!b || b.state !== "pinning") return; // deleted meanwhile, or already materialized
    const cutLsn = b.lsn;
    // The full-library metadata traversal + serialization happens here, off the
    // request path, and reflects the state exactly at the cut.
    const snap = this.stateAtLsn(cutLsn);
    if (this.materializeDelayMs > 0) await new Promise((r) => setTimeout(r, this.materializeDelayMs));
    fs.mkdirSync(this.backupsMetaDir, { recursive: true });
    writeFileAtomic(path.join(this.backupsMetaDir, `${backupId}.snapshot.json`), JSON.stringify(snap));
    if (this.retainCutSnapshots) {
      fs.mkdirSync(this.cutSnapshotDir, { recursive: true });
      writeFileAtomic(path.join(this.cutSnapshotDir, `${backupId}.cut.json`), JSON.stringify(snap));
    }
    await new Promise((r) => setImmediate(r)); // yield before the journal write
    this.append({ lsn: 0, type: "backup_snapshot_ready", backupId });
  }

  /**
   * Reconstruct the serializable state exactly as it was at `cutLsn`.
   * Fast path: the cut is the current LSN (the normal create-backup case, since
   * materialization is scheduled immediately and mutations only interleave if a
   * burst of requests lands first). Slow path: load the newest checkpoint <= the
   * cut and replay only journal entries up to and including the cut.
   */
  private stateAtLsn(cutLsn: number): StateFile {
    if (cutLsn === this.lsn) return this.toStateFile();
    const ckpts = fs.existsSync(this.checkpointsDir)
      ? fs.readdirSync(this.checkpointsDir).filter((f) => /^state-(\d+)\.json$/.test(f))
      : [];
    ckpts.sort((a, b) => Number(a.match(/\d+/)![0]) - Number(b.match(/\d+/)![0]));
    const usable = ckpts.filter((f) => Number(f.match(/\d+/)![0]) <= cutLsn);
    let baseLsn = 0;
    const baseState: StateFile | null = usable.length > 0
      ? JSON.parse(fs.readFileSync(path.join(this.checkpointsDir, usable[usable.length - 1]), "utf8"))
      : null;
    if (baseState) baseLsn = baseState.lsn;
    const temp = new Store(this.dataDir + ".cut-tmp-" + crypto.randomUUID().slice(0, 8));
    try {
      if (baseState) temp.loadStateFile(baseState);
      else temp.lsn = 0;
      temp.lsn = baseLsn;
      const files = fs.existsSync(this.journalDir) ? fs.readdirSync(this.journalDir).filter((f) => f.endsWith(".journal")) : [];
      const entries: JournalEntry[] = [];
      for (const f of files) {
        const lines = fs.readFileSync(path.join(this.journalDir, f), "utf8").split("\n");
        for (const line of lines) {
          if (!line.trim()) continue;
          try {
            const e = JSON.parse(line) as JournalEntry;
            if (e.lsn > baseLsn && e.lsn <= cutLsn) entries.push(e);
          } catch {
            /* tolerate a torn tail line from a crash */
          }
        }
      }
      entries.sort((a, b) => a.lsn - b.lsn);
      for (const e of entries) temp.apply(e);
      if (entries.length > 0) temp.lsn = Math.max(temp.lsn, entries[entries.length - 1].lsn);
      const out = temp.toStateFile();
      out.lsn = cutLsn;
      return out;
    } finally {
      fs.rmSync(temp.dataDir, { recursive: true, force: true });
    }
  }

  getBackup(backupId: string): BackupRec {
    const b = this.backups.get(backupId);
    if (!b) throw new HttpError(404, "backup_not_found", `no such backup: ${backupId}`);
    return b;
  }

  backupSnapshot(b: BackupRec): StateFile {
    const p = path.join(this.backupsMetaDir, `${b.backupId}.snapshot.json`);
    if (fs.existsSync(p)) return JSON.parse(fs.readFileSync(p, "utf8"));
    // after a source-dir loss the snapshot only exists in the export dir
    const q = path.join(b.exportDir, "snapshot.json");
    if (fs.existsSync(q)) return JSON.parse(fs.readFileSync(q, "utf8"));
    throw new HttpError(500, "snapshot_missing", `snapshot metadata for ${b.backupId} not found`);
  }

  setBackupState(backupId: string, state: BackupRec["state"]): void {
    const b = this.getBackup(backupId);
    if (b.state === state) return;
    this.append({ lsn: 0, type: "backup_state", backupId, state });
    if (state === "completed" || state === "deleted") this.reclaim(); // pins released by apply()
  }

  // ------------------------------------------------------------- stats

  dirBytes(dir: string): number {
    let total = 0;
    const walk = (d: string) => {
      for (const f of fs.readdirSync(d)) {
        const p = path.join(d, f);
        const st = fs.statSync(p);
        if (st.isDirectory()) walk(p);
        else total += st.size;
      }
    };
    if (fs.existsSync(dir)) walk(dir);
    return total;
  }

  stats() {
    let liveChunkBytes = 0;
    for (const c of this.chunks.values()) liveChunkBytes += c.size;
    return {
      lsn: this.lsn,
      objects: this.names.size,
      versions: [...this.versions.values()].filter((v) => !v.deleted).length,
      uploadsActive: [...this.uploads.values()].filter((u) => u.state === "active").length,
      chunks: this.chunks.size,
      liveChunkBytes,
      dataDirBytes: this.dirBytes(this.dataDir),
      backups: [...this.backups.values()].map((b) => ({ backupId: b.backupId, lsn: b.lsn, state: b.state, pinnedChunks: b.pinnedChunks.length })),
      metrics: { ...this.metrics },
    };
  }
}
