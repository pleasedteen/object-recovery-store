import * as fs from "fs";
import * as path from "path";
import * as crypto from "crypto";
import { Store, HttpError } from "./store";
import { JournalEntry, StateFile } from "./types";
import { entryChunks } from "./replay";

/**
 * Continuous (incremental) archiving, enabled after a full backup exists.
 *
 * A full backup is a point-in-time image. When continuous archiving is enabled
 * the gateway takes a fresh consistent metadata cut (the archive *base*), keeps
 * it in the archive directory, and then appends delta segments of journal
 * records. So after the source store is gone, the full backup's chunk payloads
 * + the archive's base metadata + delta segments replay to ANY archived LSN:
 * every part confirmation and every commit receipt.
 *
 * Archive layout (metered separately from the full backup):
 *   <archiveDir>/
 *     archive.json                  header: base backup id + base LSN
 *     base-state.json               metadata snapshot at baseLsn
 *     segments/<from>-<to>.json     contiguous journal records (one range)
 *     chunks/<aa>/<sha256>          payloads needed beyond the full backup
 *
 * Only chunks referenced by live state at the base, or by journal entries after
 * it, are copied — and only if the full backup does not already hold them. The
 * bulk of the store is in the full backup and is never re-archived, so the
 * archive stays proportional to the write delta, not to the store size.
 *
 * Retention while paused: the source journal is retained above the archived LSN
 * (Store.setJournalRetentionFloor), and chunks the unarchived tail references
 * are pinned against cleanup. A checkpoint / log compaction therefore cannot
 * discard the tail, and a SIGKILL leaves it replayable; on restart the archive
 * backfills it from the retained journal.
 */

export interface ArchiveRec {
  archiveId: string;
  backupId: string;
  baseLsn: number;
  backupExportDir: string;
  exportDir: string;
  state: "active" | "paused";
  archivedThroughLsn: number;
  createdAt: string;
  lastError?: string;
}

export interface ArchiveSegment {
  format: 1;
  fromLsn: number;
  toLsn: number;
  entries: JournalEntry[];
  chunks: Array<{ hash: string; size: number }>;
}

export interface ArchiveHeader {
  format: 1;
  archiveId: string;
  backupId: string;
  baseLsn: number;
  createdAt: string;
}

function writeFileAtomic(file: string, data: string | Buffer): void {
  const tmp = file + ".tmp-" + crypto.randomUUID();
  fs.writeFileSync(tmp, data);
  const fd = fs.openSync(tmp, "r");
  try {
    fs.fsyncSync(fd);
  } finally {
    fs.closeSync(fd);
  }
  fs.renameSync(tmp, file);
}

export class ArchiveManager {
  private jobs = new Map<string, ArchiveRec>();
  private pending = new Set<string>();
  private flushing = new Set<string>();
  private timer: NodeJS.Timeout | null = null;
  private jobsDir: string;
  /** Coalescing window for live writes -> one archive segment. */
  private debounceMs = Number(process.env.GATEWAY_ARCHIVE_DEBOUNCE_MS ?? 50);
  /** backupId -> hashes already present in that full backup (delta filter). */
  private backupChunks = new Map<string, Set<string>>();
  private listening = false;

  constructor(private store: Store) {
    this.jobsDir = path.join(store.dataDir, "archives");
  }

  /** Called once after the store is open: reload jobs and backfill their tail. */
  init(): void {
    fs.mkdirSync(this.jobsDir, { recursive: true });
    for (const f of fs.readdirSync(this.jobsDir).filter((x) => x.endsWith(".json"))) {
      try {
        const rec = JSON.parse(fs.readFileSync(path.join(this.jobsDir, f), "utf8")) as ArchiveRec;
        if (rec.archiveId && rec.backupId) this.jobs.set(rec.archiveId, rec);
      } catch {
        /* ignore a torn job record */
      }
    }
    if (!this.listening) {
      this.store.onAppend(() => this.scheduleAll());
      this.listening = true;
    }
    // A crash midway through continuous archiving must not lose the window. On
    // boot every archive backfills the retained journal tail first (this is what
    // makes "log compaction + SIGKILL" recoverable); active jobs then keep
    // streaming, paused jobs remain paused for future writes.
    for (const j of this.jobs.values()) {
      try {
        this.flush(j);
      } catch (err) {
        j.lastError = String(err && (err as Error).message ? (err as Error).message : err);
        this.persist(j);
      }
      if (j.state === "active") this.schedule(j.archiveId);
    }
    this.recomputeFloor();
  }

  private jobPath(id: string): string {
    return path.join(this.jobsDir, `${id}.json`);
  }

  private persist(j: ArchiveRec): void {
    fs.mkdirSync(this.jobsDir, { recursive: true });
    writeFileAtomic(this.jobPath(j.archiveId), JSON.stringify(j));
  }

  /**
   * The archive floor is the lowest LSN any live archive still needs: journal
   * entries above it must be kept by checkpoints. With a single archive this is
   * simply its archivedThroughLsn.
   */
  private recomputeFloor(): void {
    let floor: number | null = null;
    for (const j of this.jobs.values()) {
      floor = floor === null ? j.archivedThroughLsn : Math.min(floor, j.archivedThroughLsn);
    }
    this.store.setJournalRetentionFloor(floor);
  }

  create(backupId: string, exportDir: string): ArchiveRec {
    if (!exportDir) throw new HttpError(400, "bad_request", "exportDir is required");
    const b = this.store.getBackup(backupId);
    if (b.state !== "completed") throw new HttpError(409, "backup_not_complete", `backup ${backupId} is ${b.state}; only a completed backup can seed an archive`);
    const existing = [...this.jobs.values()].find((j) => j.backupId === backupId);
    if (existing) {
      this.resume(existing.archiveId);
      return existing;
    }
    const dir = path.resolve(exportDir);
    fs.mkdirSync(dir, { recursive: true });
    fs.mkdirSync(path.join(dir, "segments"), { recursive: true });
    fs.mkdirSync(path.join(dir, "chunks"), { recursive: true });

    // Prefer the full backup's restore point as the archive base, so that every
    // LSN since the backup (not just since archiving was enabled) is restorable.
    // That is only possible when the journal still holds a contiguous tail from
    // backupLsn+1 to now; if it was already compacted, start from a fresh cut.
    const tail = this.store.readJournalSince(b.lsn);
    let contiguous = true;
    let expect = b.lsn + 1;
    for (const e of tail) {
      if (e.lsn !== expect) {
        contiguous = false;
        break;
      }
      expect++;
    }
    const coversNow = tail.length === 0 ? this.store.lsn === b.lsn : tail[tail.length - 1].lsn === this.store.lsn;
    let baseState: StateFile;
    if (contiguous && coversNow) {
      baseState = this.store.backupSnapshot(b);
      baseState = { ...baseState, lsn: b.lsn };
    } else {
      baseState = this.store.toStateFile();
    }

    const rec: ArchiveRec = {
      archiveId: `arc-${baseState.lsn}-${crypto.randomUUID().slice(0, 8)}`,
      backupId,
      baseLsn: baseState.lsn,
      backupExportDir: b.exportDir,
      exportDir: dir,
      state: "active",
      archivedThroughLsn: baseState.lsn,
      createdAt: new Date().toISOString(),
    };
    const header: ArchiveHeader = {
      format: 1,
      archiveId: rec.archiveId,
      backupId,
      baseLsn: rec.baseLsn,
      createdAt: rec.createdAt,
    };
    writeFileAtomic(path.join(dir, "archive.json"), JSON.stringify(header));
    writeFileAtomic(path.join(dir, "base-state.json"), JSON.stringify(baseState));

    // Copy the payloads the base needs that the full backup does not already have.
    const inBackup = this.backupChunkSet(rec);
    for (const c of baseState.chunks) {
      if (inBackup.has(c.hash)) continue;
      this.copyChunk(rec, c.hash, c.size);
    }

    this.jobs.set(rec.archiveId, rec);
    this.persist(rec);
    this.recomputeFloor();
    this.schedule(rec.archiveId);
    return rec;
  }

  get(id: string): ArchiveRec {
    const j = this.jobs.get(id);
    if (!j) throw new HttpError(404, "archive_not_found", `no such archive: ${id}`);
    return j;
  }

  list(): ArchiveRec[] {
    return [...this.jobs.values()];
  }

  status(id: string) {
    const j = this.get(id);
    const segs = this.segmentList(j);
    return {
      archiveId: j.archiveId,
      backupId: j.backupId,
      baseLsn: j.baseLsn,
      state: j.state,
      exportDir: j.exportDir,
      archivedThroughLsn: j.archivedThroughLsn,
      segments: segs.length,
      segmentRanges: segs.map((s) => ({ from: s.from, to: s.to })),
      lastSegment: segs.length ? segs[segs.length - 1] : null,
      pendingWrites: this.pending.size > 0 || this.flushing.has(id),
      bytes: this.dirBytes(j.exportDir),
      lastError: j.lastError,
    };
  }

  segmentList(j: ArchiveRec): Array<{ from: number; to: number; file: string }> {
    const dir = path.join(j.exportDir, "segments");
    if (!fs.existsSync(dir)) return [];
    const out: Array<{ from: number; to: number; file: string }> = [];
    for (const f of fs.readdirSync(dir)) {
      const m = /^(\d+)-(\d+)\.json$/.exec(f);
      if (m) out.push({ from: Number(m[1]), to: Number(m[2]), file: f });
    }
    return out.sort((a, b) => a.from - b.from);
  }

  pause(id: string): void {
    const j = this.get(id);
    if (j.state === "paused") return;
    j.state = "paused";
    this.persist(j);
    this.pending.delete(id);
  }

  resume(id: string): void {
    const j = this.get(id);
    if (j.state === "active") {
      this.schedule(id);
      return;
    }
    j.state = "active";
    this.persist(j);
    this.schedule(id);
  }

  /** Synchronous backfill of everything currently retained (demo/tests/ops). */
  flushNow(id: string): void {
    const j = this.get(id);
    if (j.state !== "active") throw new HttpError(409, "archive_paused", `archive ${id} is paused`);
    this.flush(j);
  }

  private scheduleAll(): void {
    for (const j of this.jobs.values()) if (j.state === "active") this.pending.add(j.archiveId);
    this.kick();
  }

  schedule(id: string): void {
    const j = this.jobs.get(id);
    if (!j || j.state === "paused") return;
    this.pending.add(id);
    this.kick();
  }

  private kick(): void {
    if (this.timer || this.pending.size === 0) return;
    // Coalesce a burst of writes into one segment: wait a short debounce so a
    // long stream of commits does not emit one tiny segment per write.
    this.timer = setTimeout(() => {
      this.timer = null;
      void this.drain();
    }, this.debounceMs);
  }

  private async drain(): Promise<void> {
    for (const id of [...this.pending]) {
      this.pending.delete(id);
      const j = this.jobs.get(id);
      if (!j || j.state === "paused" || this.flushing.has(id)) continue;
      this.flushing.add(id);
      try {
        this.flush(j);
      } catch (err) {
        j.lastError = String(err && (err as Error).message ? (err as Error).message : err);
        this.persist(j);
      } finally {
        this.flushing.delete(id);
      }
    }
    if (this.pending.size > 0) this.kick();
  }

  /** Chunks already in the full backup need not be copied into the archive. */
  private backupChunkSet(j: ArchiveRec): Set<string> {
    const cached = this.backupChunks.get(j.backupId);
    if (cached) return cached;
    const out = new Set<string>();
    for (const p of [path.join(j.backupExportDir, "snapshot.json"), path.join(j.exportDir, "snapshot.json")]) {
      try {
        const snap = JSON.parse(fs.readFileSync(p, "utf8"));
        for (const c of snap.chunks ?? []) out.add(c.hash);
        this.backupChunks.set(j.backupId, out);
        return out;
      } catch {
        /* try the next location */
      }
    }
    this.backupChunks.set(j.backupId, out);
    return out;
  }

  private copyChunk(j: ArchiveRec, hash: string, size: number): void {
    const dest = path.join(j.exportDir, "chunks", hash.slice(0, 2), hash);
    if (fs.existsSync(dest)) return;
    const data = this.store.readChunk(hash);
    if (size && data.length !== size) throw new Error(`chunk ${hash} size ${data.length} != expected ${size}`);
    fs.mkdirSync(path.dirname(dest), { recursive: true });
    writeFileAtomic(dest, data);
  }

  /** Copy all journal records above the archived-through LSN into one new segment. */
  flush(j: ArchiveRec): void {
    const entries = this.store.readJournalSince(j.archivedThroughLsn);
    if (entries.length === 0) return;
    const fromLsn = j.archivedThroughLsn + 1;
    const toLsn = entries[entries.length - 1].lsn;
    const base = this.backupChunkSet(j);
    const baseState = this.loadBaseState(j);
    const baseHashes = new Set(baseState.chunks.map((c) => c.hash));
    const chunks = new Map<string, number>();
    for (const e of entries) {
      for (const c of entryChunks(e)) {
        if (base.has(c.hash)) continue; // in the full backup
        if (baseHashes.has(c.hash)) continue; // already in base-state / earlier segment
        chunks.set(c.hash, c.size);
      }
    }
    for (const [hash, size] of chunks) this.copyChunk(j, hash, size);

    const seg: ArchiveSegment = {
      format: 1,
      fromLsn,
      toLsn,
      entries,
      chunks: [...chunks.entries()].map(([hash, size]) => ({ hash, size })),
    };
    const segDir = path.join(j.exportDir, "segments");
    fs.mkdirSync(segDir, { recursive: true });
    writeFileAtomic(path.join(segDir, `${fromLsn}-${toLsn}.json`), JSON.stringify(seg));

    j.archivedThroughLsn = toLsn;
    this.persist(j);
    // The delta is now durable in the archive: advance the retention floor and
    // let reclaim free payloads the archive no longer needs.
    this.recomputeFloor();
    this.store.reclaim();
  }

  private loadBaseState(j: ArchiveRec): { chunks: Array<{ hash: string; size: number }> } {
    const p = path.join(j.exportDir, "base-state.json");
    return JSON.parse(fs.readFileSync(p, "utf8"));
  }

  /** Wait until no flush is pending (tests/demo). */
  async waitIdle(timeoutMs = 15000): Promise<void> {
    const t0 = Date.now();
    while (Date.now() - t0 < timeoutMs) {
      if (this.pending.size === 0 && this.flushing.size === 0 && !this.timer) return;
      await new Promise((r) => setTimeout(r, 10));
    }
    throw new HttpError(504, "archive_timeout", "archive flush did not drain in time");
  }

  private dirBytes(dir: string): number {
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
}
