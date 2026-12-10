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
  constructor(public status: number, public code: string, message: string, public details?: unknown) {
    super(message);
  }
}

/** Ownership record placed in an export directory. Exactly one store may own a directory. */
export interface ExportOwner {
  format: 1;
  storeId: string; // stable id of the owning store's data dir
  backupId: string; // backup the directory was claimed for
  lsn: number; // restore point of that backup
  createdAt: string;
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
  /** Stable id of this data dir (recorded in export-dir ownership records). */
  storeId = "";
  names = new Map<string, string>(); // name -> current versionId
  versions = new Map<string, VersionRec>();
  uploads = new Map<string, UploadRec>();
  chunks = new Map<string, ChunkMeta>();
  backups = new Map<string, BackupRec>();
  private nameSeq = new Map<string, number>(); // per-name version counter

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
    this.loadCheckpointAndReplay();
    this.loadOrCreateStoreId();
    this.openJournal();
    // An export interrupted by SIGKILL must be resumable: mark it paused; the
    // client (or demo) resumes it explicitly via POST /backups/{id}/export.
    for (const b of this.backups.values()) {
      if (b.state === "exporting") {
        b.stopRequested = false;
        this.append({ lsn: 0, type: "backup_state", backupId: b.backupId, state: "paused" });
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
    this.nameSeq = new Map();
    for (const v of this.versions.values()) {
      const m = /-v(\d+)-[0-9a-f]{6}$/.exec(v.versionId);
      if (m) this.nameSeq.set(v.name, Math.max(this.nameSeq.get(v.name) ?? 0, Number(m[1])));
    }
  }

  /** Load (or create once) the stable identity of this data dir. */
  private loadOrCreateStoreId(): void {
    const p = path.join(this.dataDir, "store-id");
    if (fs.existsSync(p)) {
      this.storeId = fs.readFileSync(p, "utf8").trim();
      if (this.storeId) return;
    }
    this.storeId = crypto.randomUUID();
    writeFileAtomic(p, this.storeId + "\n");
  }

  /** Serialize the full metadata state (used for checkpoints and backup snapshots). */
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
        }
        break;
      }
      case "upload_committed": {
        const u = this.uploads.get(e.uploadId);
        if (u && u.state === "active") {
          u.state = "committed";
          u.receipt = e.receipt;
          for (const p of u.parts.values()) this.chunk(p.hash).refs--; // upload releases
          u.parts.clear();
        }
        const v: VersionRec = { ...e.version, deleted: false };
        if (!this.versions.has(v.versionId)) {
          this.versions.set(v.versionId, v);
          for (const c of v.chunks) this.chunk(c.hash, c.size).refs++;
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
          for (const p of u.parts.values()) this.chunk(p.hash).refs--;
          u.parts.clear();
        }
        break;
      }
      case "version_deleted": {
        const v = this.versions.get(e.versionId);
        if (v && !v.deleted) {
          v.deleted = true;
          for (const c of v.chunks) this.chunk(c.hash).refs--;
        }
        if (this.names.get(e.name) === e.versionId) this.names.delete(e.name);
        break;
      }
      case "object_deleted": {
        for (const v of this.versions.values()) {
          if (v.name === e.name && !v.deleted) {
            v.deleted = true;
            for (const c of v.chunks) this.chunk(c.hash).refs--;
          }
        }
        this.names.delete(e.name);
        break;
      }
      case "chunk_freed":
        this.chunks.delete(e.hash);
        break;
      case "backup_created":
        // Applying the same backup twice must not double-count pins (replay is
        // idempotent on backupId).
        if (!this.backups.has(e.backup.backupId)) {
          this.backups.set(e.backup.backupId, { ...e.backup });
          for (const h of e.backup.pinnedChunks) this.chunk(h).pins++;
        }
        break;
      case "backup_state": {
        const b = this.backups.get(e.backupId);
        if (b) {
          b.state = e.state;
          // Terminal states release the snapshot pins (journaled, so the release
          // itself survives restarts and cannot leak pins).
          if ((e.state === "completed" || e.state === "deleted" || e.state === "failed") && b.pinnedChunks.length > 0) {
            for (const h of b.pinnedChunks) {
              const m = this.chunks.get(h);
              if (m) m.pins = Math.max(0, m.pins - 1);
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

  readChunk(hash: string): Buffer {
    const p = this.chunkPath(hash);
    if (!fs.existsSync(p)) throw new HttpError(500, "chunk_missing", `chunk ${hash} missing from store`);
    return fs.readFileSync(p);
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

  /** Free every chunk with no references, no backup pins and no active readers. */
  reclaim(): string[] {
    const freed: string[] = [];
    for (const c of [...this.chunks.values()]) {
      if (c.refs <= 0 && c.pins <= 0 && c.readers <= 0) {
        this.append({ lsn: 0, type: "chunk_freed", hash: c.hash });
        const p = this.chunkPath(c.hash);
        try {
          fs.unlinkSync(p);
        } catch {
          /* already gone */
        }
        freed.push(c.hash);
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
  }

  // ------------------------------------------------------------- backups

  /** Path of the ownership record that makes an export dir single-writer. */
  claimPath(exportDir: string): string {
    return path.join(exportDir, ".gateway-owner.json");
  }

  /** Read the ownership record; null when absent. Unparsable != absent: signal conservatively. */
  readClaim(exportDir: string): ExportOwner | null {
    const p = this.claimPath(exportDir);
    if (!fs.existsSync(p)) return null;
    try {
      const o = JSON.parse(fs.readFileSync(p, "utf8")) as ExportOwner;
      if (o && typeof o.storeId === "string" && typeof o.backupId === "string") return o;
    } catch {
      /* fall through */
    }
    return { format: 1, storeId: "", backupId: "", lsn: -1, createdAt: "" };
  }

  /**
   * Publish an ownership record atomically, first-writer-wins. A hard link from a
   * fully written temp file is used so the record is never visible half-written;
   * link() fails EEXIST if another store already claimed the dir.
   */
  private publishClaimExclusive(exportDir: string, rec: ExportOwner): boolean {
    const final = this.claimPath(exportDir);
    const tmp = final + ".tmp-" + crypto.randomUUID();
    fs.writeFileSync(tmp, JSON.stringify(rec));
    const fd = fs.openSync(tmp, "r");
    try {
      fs.fsyncSync(fd);
    } finally {
      fs.closeSync(fd);
    }
    try {
      fs.linkSync(tmp, final);
      fsyncDir(exportDir);
      return true;
    } catch (err: any) {
      if (err && err.code === "EEXIST") return false;
      throw err;
    } finally {
      try {
        fs.unlinkSync(tmp);
      } catch {
        /* ignore */
      }
    }
  }

  private conflict(exportDir: string, owner: ExportOwner | null, what: string): HttpError {
    return new HttpError(409, "export_dir_conflict", `export directory ${exportDir} is already owned by ${what}`, {
      exportDir,
      owner: owner ? { storeId: owner.storeId, backupId: owner.backupId, lsn: owner.lsn } : null,
      attemptedBy: this.storeId,
    });
  }

  /**
   * Validate that the files in an export dir all belong to this backup's cut.
   * Mixed-in progress/completion from another cut is a hard error (409).
   */
  validateExportDir(b: BackupRec): void {
    const dir = path.resolve(b.exportDir);
    const mixed = (what: string, got: unknown) =>
      new HttpError(409, "export_dir_mixed", `export directory ${dir} contains ${what} from a different restore point than backup ${b.backupId} (lsn ${b.lsn})`, {
        exportDir: dir,
        backupId: b.backupId,
        expectedLsn: b.lsn,
        found: got,
      });
    const claim = this.readClaim(dir);
    if (claim && (claim.storeId !== this.storeId || claim.backupId !== b.backupId)) {
      throw this.conflict(dir, claim, `another backup (store ${claim.storeId || "unknown"}, backup ${claim.backupId || "unknown"}, lsn ${claim.lsn})`);
    }
    if (!claim) {
      // Our claim vanished (e.g. repaired/removed out of band): never trust a dir
      // we no longer own.
      throw this.conflict(dir, null, `another store (claim missing)`);
    }
    const checkJson = (file: string, what: string, id: (o: any) => string | number | undefined, expected: string | number) => {
      const p = path.join(dir, file);
      if (!fs.existsSync(p)) return;
      let o: any;
      try {
        o = JSON.parse(fs.readFileSync(p, "utf8"));
      } catch {
        throw mixed(what, "unreadable " + file);
      }
      const got = id(o);
      if (got !== expected) throw mixed(what, got);
    };
    checkJson("snapshot.json", "a snapshot", (o) => o.lsn, b.lsn);
    checkJson("progress.json", "export progress", (o) => (o.backupId === b.backupId && o.lsn === b.lsn ? b.lsn : `${o.backupId}@${o.lsn}`), b.lsn);
    checkJson("backup-complete.json", "a completion marker", (o) => (o.backupId === b.backupId && o.lsn === b.lsn ? b.lsn : `${o.backupId}@${o.lsn}`), b.lsn);
  }

  private exportDirClaimedFiles(dir: string): string[] {
    return ["snapshot.json", "progress.json", "backup-complete.json"].map((f) => path.join(dir, f)).concat(
      fs.readdirSync(dir).filter((f) => f.startsWith(".snapshot.json.tmp-")).map((f) => path.join(dir, f))
    );
  }

  /** True when the dir holds a completion marker naming the given backup. */
  private exportDirComplete(dir: string, backupId: string): boolean {
    const marker = path.join(dir, "backup-complete.json");
    if (!fs.existsSync(marker)) return false;
    try {
      return JSON.parse(fs.readFileSync(marker, "utf8")).backupId === backupId;
    } catch {
      return true;
    }
  }

  /**
   * Whether a dir carrying OUR claim (but no live record, e.g. after a crash
   * before the reply) may be reseeded for a fresh cut. Only provably stale
   * residue (no snapshot, or records that name the claimed backup itself) is
   * reclaimable; a complete backup or records of any other cut are not.
   */
  private exportDirReclaimable(dir: string, claim: ExportOwner): boolean {
    const marker = path.join(dir, "backup-complete.json");
    if (fs.existsSync(marker)) return false;
    const snap = path.join(dir, "snapshot.json");
    if (fs.existsSync(snap)) {
      try {
        const o = JSON.parse(fs.readFileSync(snap, "utf8"));
        if (o.lsn !== claim.lsn) return false; // a different cut wrote it
      } catch {
        return false;
      }
    }
    const prog = path.join(dir, "progress.json");
    if (fs.existsSync(prog)) {
      try {
        const o = JSON.parse(fs.readFileSync(prog, "utf8"));
        if (o.backupId !== claim.backupId || o.lsn !== claim.lsn) return false; // foreign progress
      } catch {
        return false;
      }
    }
    return true;
  }

  /**
   * Establish a backup. The restore point is the LSN of the consistent cut taken
   * synchronously inside this call, i.e. strictly between request arrival and the
   * response. Only metadata is snapshotted here (in-memory maps -> JSON); chunk
   * bytes are pinned in place and copied lazily by export, so writers never wait
   * for a full-store traversal or copy.
   *
   * The export dir is claimed by exactly one store at a time (see claimPath). A
   * second store asking for the same dir gets a 409 conflict and journals
   * nothing — no backup record, no pins, no source-dir growth.
   */
  createBackup(exportDir: string): BackupRec {
    if (!exportDir) throw new HttpError(400, "bad_request", "exportDir is required");
    const dir = path.resolve(exportDir);
    fs.mkdirSync(dir, { recursive: true });

    // Fast path: an existing foreign claim is a conflict before any work is done.
    const claim = this.readClaim(dir);
    if (claim && claim.storeId !== this.storeId) throw this.conflict(dir, claim, `store ${claim.storeId || "unknown"}`);

    // Our own claim may exist because we were SIGKILLed before answering: if the
    // backup record also survived, that same cut is resumed; if it is a stale
    // residue with no record, the dir is reclaimed for a fresh cut (unless it
    // already holds records naming a different cut / a complete backup, which
    // are never overwritten).
    if (claim) {
      const prior = this.backups.get(claim.backupId);
      // Same cut, same dir -> resume that backup record (covers a SIGKILL before
      // the create reply: the record is journaled before the claim is published).
      if (prior && prior.state !== "deleted" && path.resolve(prior.exportDir) === dir) {
        if (!this.exportDirComplete(dir, prior.backupId)) return prior;
        throw this.conflict(dir, claim, `completed backup ${claim.backupId}`); // done: never overwritten
      }
      // Otherwise a killed-before-reply claim leaves no record and the dir is
      // reclaimed for a fresh cut — the crash never consumed the store. Reclaiming
      // is refused for a complete backup or for records of any other cut.
      if (!this.exportDirReclaimable(dir, claim)) throw this.conflict(dir, claim, `completed backup or records of another cut (${claim.backupId})`);
      for (const f of this.exportDirClaimedFiles(dir)) {
        try {
          fs.unlinkSync(f);
        } catch {
          /* ignore */
        }
      }
      fs.unlinkSync(this.claimPath(dir)); // take the dir over synchronously
    }

    const requestedAt = new Date().toISOString();
    // No claim: the dir may still hold identity less records. Anything that is
    // not provably ours is a mixed-cut error rather than silent overwriting.
    if (!claim) {
      for (const f of ["snapshot.json", "progress.json", "backup-complete.json"]) {
        if (fs.existsSync(path.join(dir, f))) {
          throw new HttpError(409, "export_dir_mixed", `export directory ${dir} already holds ${f} from a cut this store did not claim`, {
            exportDir: dir,
            found: f,
          });
        }
      }
    }
    const snap = this.toStateFile(); // consistent cut at the current LSN
    const snapshotAt = new Date().toISOString();
    const backupId = `bkp-${snap.lsn}-${crypto.randomUUID().slice(0, 8)}`;
    const pinnedChunks = snap.chunks.map((c) => c.hash).sort();
    const rec: BackupRec = {
      backupId,
      lsn: snap.lsn,
      exportDir: dir,
      state: "active",
      createdAt: snapshotAt,
      requestedAt,
      snapshotAt,
      returnedAt: snapshotAt,
      pinnedChunks,
      stopRequested: false,
    };
    const owner: ExportOwner = { format: 1, storeId: this.storeId, backupId, lsn: snap.lsn, createdAt: snapshotAt };
    // Write the cut to a private temp name and only publish it (under snapshot.json)
    // after winning the exclusive claim, so a losing store can never clobber the
    // winner's identity files.
    const snapTmp = path.join(dir, `.snapshot.json.tmp-${crypto.randomUUID()}`);
    fs.writeFileSync(snapTmp, JSON.stringify(snap));
    if (!this.publishClaimExclusive(dir, owner)) {
      try {
        fs.unlinkSync(snapTmp);
      } catch {
        /* ignore */
      }
      throw this.conflict(dir, this.readClaim(dir), `another store`);
    }
    fs.renameSync(snapTmp, path.join(dir, "snapshot.json"));
    // Test/fault fixture: simulate a SIGKILL exactly between publishing the
    // ownership record (+snapshot) and answering the create request.
    if (process.env.GATEWAY_CRASH_AFTER_CLAIM === "1") process.kill(process.pid, "SIGKILL");
    fs.mkdirSync(this.backupsMetaDir, { recursive: true });
    writeFileAtomic(path.join(this.backupsMetaDir, `${backupId}.snapshot.json`), JSON.stringify(snap));
    this.append({ lsn: 0, type: "backup_created", backup: rec });
    rec.returnedAt = new Date().toISOString();
    return rec;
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
    if (state === "completed" || state === "deleted" || state === "failed") this.reclaim(); // pins released by apply()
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
    };
  }
}
