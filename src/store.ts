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
import { ReplayState, applyEntry, chunkOf, entryChunks, serializeState, stateFromFile } from "./replay";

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

  /**
   * WAL retention floor for continuous archiving. When set, checkpoints never
   * discard a journal file that still contains an entry above this LSN; the
   * unarchived tail therefore survives journal consolidation ("log 整理") and a
   * SIGKILL, so archiving can backfill it after restart.
   */
  private journalRetentionFromLsn: number | null = null;
  /** Chunks held only for the archive backlog (transient, recomputed on boot). */
  private retentionPins = new Set<string>();
  /** In-process observers of committed journal entries (archive writer). */
  private appendListeners: Array<(e: JournalEntry) => void> = [];
  private journalFloorFile: string;

  lsn = 0;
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
    this.journalFloorFile = path.join(dataDir, "journal-floor.json");
  }

  // ------------------------------------------------------------- lifecycle

  open(): void {
    for (const d of [this.dataDir, this.chunksDir, path.join(this.chunksDir, "tmp"), this.journalDir, this.checkpointsDir, this.backupsMetaDir]) {
      fs.mkdirSync(d, { recursive: true });
    }
    this.loadJournalFloor();
    this.loadCheckpointAndReplay();
    this.openJournal();
    // Recompute the transient retention pins (archive backlog) before sweeping,
    // so chunks that an unfinished archive still needs are never orphan-swept.
    if (this.journalRetentionFromLsn !== null) this.refreshRetentionPins();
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
      this.adoptState(stateFromFile(state, true));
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

  private adoptState(s: ReplayState): void {
    this.names = s.names;
    this.versions = s.versions;
    this.uploads = s.uploads;
    this.chunks = s.chunks;
    this.backups = s.backups;
    this.nameSeq = s.nameSeq;
  }

  /** Serialize the full metadata state (used for checkpoints and backup snapshots). */
  toStateFile(): StateFile {
    // Every chunk that must survive a restart: referenced by live state, held by
    // a backup pin (pinned garbage is still owed to an unfinished backup), or
    // retained so the unarchived journal tail stays replayable.
    return serializeState(this as unknown as ReplayState, this.lsn, this.retentionPins);
  }

  checkpoint(): void {
    const state = this.toStateFile();
    writeFileAtomic(path.join(this.checkpointsDir, `state-${state.lsn}.json`), JSON.stringify(state));
    // rotate journal: entries <= lsn are now in the checkpoint
    if (this.journalFd >= 0) fs.closeSync(this.journalFd);
    this.journalFd = -1;
    this.openJournal();
    const activeFile = `${this.journalSeq}.journal`;
    for (const f of fs.readdirSync(this.journalDir)) {
      if (f === activeFile) continue;
      this.retireJournalFile(f);
    }
    this.entriesSinceCheckpoint = 0;
    // keep only the newest checkpoint
    const ckpts = fs.readdirSync(this.checkpointsDir).filter((f) => /^state-\d+\.json$/.test(f));
    ckpts.sort((a, b) => Number(a.match(/\d+/)![0]) - Number(b.match(/\d+/)![0]));
    for (const f of ckpts.slice(0, -1)) fs.unlinkSync(path.join(this.checkpointsDir, f));
  }

  /**
   * A journal file becomes garbage once nothing in it can help reboot or
   * archiving. With retention set, a file is kept while it still holds an entry
   * above the archive floor (or above the checkpoint, which is the same here).
   * Without retention every entry is checkpointed, so files are always dropped.
   */
  private retireJournalFile(file: string): void {
    if (this.journalRetentionFromLsn !== null) {
      const p = path.join(this.journalDir, file);
      const lines = fs.readFileSync(p, "utf8").trim().split("\n");
      for (const line of lines) {
        if (!line.trim()) continue;
        try {
          const e = JSON.parse(line) as JournalEntry;
          if (e.lsn > this.journalRetentionFromLsn!) return; // still owed to the archive
        } catch {
          /* torn tail: a crash record that was never acknowledged */
        }
      }
    }
    fs.rmSync(path.join(this.journalDir, file), { force: true });
  }

  // ------------------------------------------------------- journal retention

  private loadJournalFloor(): void {
    if (!fs.existsSync(this.journalFloorFile)) return;
    try {
      const j = JSON.parse(fs.readFileSync(this.journalFloorFile, "utf8"));
      if (typeof j.retainFromLsn === "number") this.journalRetentionFromLsn = j.retainFromLsn;
    } catch {
      /* unreadable floor file: treat as no retention (safe: no archive recorded complete) */
    }
  }

  /**
   * Persist the archive retention floor. Checkpoints keep every journal entry
   * with lsn > floor, so the unarchived tail survives journal consolidation and
   * a SIGKILL and can be backfilled after restart.
   */
  setJournalRetentionFloor(lsn: number | null): void {
    if (lsn === this.journalRetentionFromLsn) return;
    this.journalRetentionFromLsn = lsn;
    if (lsn === null) {
      fs.rmSync(this.journalFloorFile, { force: true });
      this.retentionPins.clear();
    } else {
      writeFileAtomic(this.journalFloorFile, JSON.stringify({ retainFromLsn: lsn }));
      this.refreshRetentionPins();
    }
  }

  get journalRetentionFrom(): number | null {
    return this.journalRetentionFromLsn;
  }

  /** Recompute which chunk payloads the unarchived journal still needs. */
  refreshRetentionPins(): void {
    const pins = new Set<string>();
    if (this.journalRetentionFromLsn !== null) {
      const floor = this.journalRetentionFromLsn;
      const files = fs.existsSync(this.journalDir) ? fs.readdirSync(this.journalDir).filter((f) => f.endsWith(".journal")) : [];
      for (const f of files) {
        for (const line of fs.readFileSync(path.join(this.journalDir, f), "utf8").trim().split("\n")) {
          if (!line.trim()) continue;
          try {
            const e = JSON.parse(line) as JournalEntry;
            if (e.lsn > floor) for (const c of entryChunks(e)) {
              pins.add(c.hash);
              this.chunk(c.hash, c.size); // keep metadata so checkpoint/read still see it
            }
          } catch {
            /* torn tail */
          }
        }
      }
    }
    this.retentionPins = pins;
  }

  /**
   * Return the journal entries with lsn > `floor` that are still held by the
   * source store (durable copies), oldest first. Used by the archive writer.
   */
  readJournalSince(floor: number): JournalEntry[] {
    const out: JournalEntry[] = [];
    const files = fs.existsSync(this.journalDir) ? fs.readdirSync(this.journalDir).filter((f) => f.endsWith(".journal")) : [];
    for (const f of files) {
      for (const line of fs.readFileSync(path.join(this.journalDir, f), "utf8").trim().split("\n")) {
        if (!line.trim()) continue;
        try {
          const e = JSON.parse(line) as JournalEntry;
          if (e.lsn > floor) out.push(e);
        } catch {
          /* torn tail */
        }
      }
    }
    out.sort((a, b) => a.lsn - b.lsn);
    return out;
  }

  /** Register an observer of committed journal entries (called synchronously on append). */
  onAppend(cb: (e: JournalEntry) => void): void {
    this.appendListeners.push(cb);
  }

  // ------------------------------------------------------------- journal

  private append(e: JournalEntry): void {
    this.lsn += 1;
    e.lsn = this.lsn;
    fs.writeSync(this.journalFd, JSON.stringify(e) + "\n");
    fs.fsyncSync(this.journalFd); // durability: ack only after the record hits disk
    this.apply(e);
    if (this.journalRetentionFromLsn !== null) for (const c of entryChunks(e)) {
      this.retentionPins.add(c.hash);
      this.chunk(c.hash, c.size);
    }
    for (const cb of this.appendListeners) {
      try {
        cb(e);
      } catch {
        /* an observer must never break a committed mutation */
      }
    }
    if (++this.entriesSinceCheckpoint >= JOURNAL_CHECKPOINT_INTERVAL) this.checkpoint();
  }

  private apply(e: JournalEntry): void {
    applyEntry(this as unknown as ReplayState, e);
  }

  private chunk(hash: string, size = 0): ChunkMeta {
    return chunkOf(this as unknown as ReplayState, hash, size);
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

  /** Free every chunk with no references, no backup pins, no archive retention and no active readers. */
  reclaim(): string[] {
    const freed: string[] = [];
    for (const c of [...this.chunks.values()]) {
      if (c.refs <= 0 && c.pins <= 0 && c.readers <= 0 && !this.retentionPins.has(c.hash)) {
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
    const keep = (h: string) => this.chunks.has(h) || this.retentionPins.has(h);
    for (const sub of fs.readdirSync(this.chunksDir)) {
      if (sub === "tmp") continue;
      const dir = path.join(this.chunksDir, sub);
      if (!fs.statSync(dir).isDirectory()) continue;
      for (const f of fs.readdirSync(dir)) {
        if (!keep(f)) fs.unlinkSync(path.join(dir, f));
      }
    }
    const tmp = path.join(this.chunksDir, "tmp");
    for (const f of fs.readdirSync(tmp)) fs.unlinkSync(path.join(tmp, f));
  }

  // ------------------------------------------------------------- backups

  /**
   * Establish a backup. The restore point is the LSN of the consistent cut taken
   * synchronously inside this call, i.e. strictly between request arrival and the
   * response. Only metadata is snapshotted here (in-memory maps -> JSON); chunk
   * bytes are pinned in place and copied lazily by export, so writers never wait
   * for a full-store traversal or copy.
   */
  createBackup(exportDir: string): BackupRec {
    if (!exportDir) throw new HttpError(400, "bad_request", "exportDir is required");
    const requestedAt = new Date().toISOString();
    const snap = this.toStateFile(); // consistent cut at the current LSN
    const snapshotAt = new Date().toISOString();
    const backupId = `bkp-${snap.lsn}-${crypto.randomUUID().slice(0, 8)}`;
    const pinnedChunks = snap.chunks.map((c) => c.hash).sort();
    const rec: BackupRec = {
      backupId,
      lsn: snap.lsn,
      exportDir: path.resolve(exportDir),
      state: "active",
      createdAt: snapshotAt,
      requestedAt,
      snapshotAt,
      returnedAt: snapshotAt,
      pinnedChunks,
      stopRequested: false,
    };
    this.append({ lsn: 0, type: "backup_created", backup: rec });
    fs.mkdirSync(this.backupsMetaDir, { recursive: true });
    writeFileAtomic(path.join(this.backupsMetaDir, `${backupId}.snapshot.json`), JSON.stringify(snap));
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
    };
  }
}
