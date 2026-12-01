import * as fs from "fs";
import * as path from "path";
import * as crypto from "crypto";
import { Store, HttpError } from "./store";
import { BackupRec, StateFile } from "./types";

/**
 * Export layout (the export dir is metered separately from the source dir):
 *   <exportDir>/
 *     snapshot.json          point-in-time metadata (names, versions, uploads, receipts)
 *     chunks/<aa>/<sha256>   immutable chunk payloads
 *     progress.json          resumability + audit state (survives SIGKILL)
 *     backup-complete.json   written atomically at the end; its presence == "complete backup"
 *
 * progress.json records, per export session, exactly which chunk ranges were
 * read from the source store. A chunk already confirmed in the export dir is
 * never re-read from the source on resume.
 */
interface ExportProgress {
  backupId: string;
  lsn: number;
  copied: Record<string, number>; // chunk hash -> size confirmed in export dir
  bytesReadFromSource: number;
  sessions: Array<{ startedAt: string; endedAt?: string; reads: Array<{ hash: string; offset: number; size: number }> }>;
}

function writeFileAtomic(file: string, data: string | Buffer): Promise<void> {
  const tmp = file + ".tmp-" + crypto.randomUUID();
  return new Promise((resolve, reject) => {
    fs.writeFile(tmp, data, (errW) => {
      if (errW) return reject(errW);
      fs.open(tmp, "r", (errOpen, fd) => {
        if (errOpen) return reject(errOpen);
        fs.fsync(fd, (errSync) => {
          fs.close(fd, () => {
            if (errSync) return reject(errSync);
            fs.rename(tmp, file, (errRen) => (errRen ? reject(errRen) : resolve()));
          });
        });
      });
    });
  });
}

/**
 * Stream one immutable chunk from the source store into the export dir without
 * ever holding the event loop for a whole-chunk blocking read/write. The copy is
 * published atomically (tmp -> rename) and fsynced, so a SIGKILL can never leave
 * a half-written chunk that progress.json would mistake for a confirmed one.
 */
function streamChunkAtomic(src: string, dest: string): Promise<void> {
  return new Promise((resolve, reject) => {
    fs.mkdir(path.dirname(dest), { recursive: true }, (errMk) => {
      if (errMk) return reject(errMk);
      const tmp = dest + ".tmp-" + crypto.randomUUID();
      const rs = fs.createReadStream(src);
      const ws = fs.createWriteStream(tmp);
      let settled = false;
      const fail = (err: Error) => {
        if (settled) return;
        settled = true;
        rs.destroy();
        ws.destroy();
        fs.unlink(tmp, () => reject(err));
      };
      rs.on("error", fail);
      ws.on("error", fail);
      ws.on("finish", () => {
        const fd = fs.openSync(tmp, "r");
        try {
          fs.fsyncSync(fd); // durability of the published chunk before we record progress
        } finally {
          fs.closeSync(fd);
        }
        fs.rename(tmp, dest, (errRen) => {
          if (errRen) return fail(errRen);
          settled = true;
          resolve();
        });
      });
      rs.pipe(ws);
    });
  });
}

export class BackupManager {
  /** backupId -> running export task */
  private tasks = new Map<string, Promise<void>>();
  /** Test/fault fixture: per-chunk artificial delay so demos can pause or
   *  SIGKILL mid-export. 0 in production. */
  private throttleMs = Number(process.env.GATEWAY_EXPORT_THROTTLE_MS ?? 0);

  constructor(private store: Store) {}

  status(backupId: string) {
    const b = this.store.getBackup(backupId);
    const progress = this.loadProgress(b);
    const copied = progress ? Object.keys(progress.copied).length : 0;
    return {
      backupId: b.backupId,
      lsn: b.lsn,
      state: b.state,
      exportDir: b.exportDir,
      requestedAt: b.requestedAt,
      snapshotAt: b.snapshotAt,
      returnedAt: b.returnedAt,
      materializing: b.state === "pinning",
      totalChunks: b.pinnedChunks.length || (progress ? Object.keys(progress.copied).length : 0),
      copiedChunks: copied,
      bytesReadFromSource: progress?.bytesReadFromSource ?? 0,
      sessions: progress?.sessions.length ?? 0,
      running: this.tasks.has(backupId),
      lastError: b.lastError,
    };
  }

  progressOf(backupId: string): ExportProgress | null {
    return this.loadProgress(this.store.getBackup(backupId));
  }

  private progressPath(b: BackupRec): string {
    return path.join(b.exportDir, "progress.json");
  }

  private loadProgress(b: BackupRec): ExportProgress | null {
    const p = this.progressPath(b);
    if (!fs.existsSync(p)) return null;
    return JSON.parse(fs.readFileSync(p, "utf8"));
  }

  private async saveProgress(b: BackupRec, p: ExportProgress): Promise<void> {
    await writeFileAtomic(this.progressPath(b), JSON.stringify(p));
  }

  /** Start (or resume) an export. Runs cooperatively in-process; returns immediately. */
  startExport(backupId: string): void {
    const b = this.store.getBackup(backupId);
    if (b.state === "completed") return;
    if (this.tasks.has(backupId)) return; // already running
    if (b.state === "pinning") {
      // The create request returned already, but its deferred materialization
      // (pin set + snapshot at the original cut) has not landed yet. Export must
      // wait for it rather than block the caller on a full-library traversal.
      throw new HttpError(409, "backup_materializing", `backup ${backupId} is still materializing its cut; retry export shortly`);
    }
    b.stopRequested = false;
    this.store.setBackupState(backupId, "exporting");
    const task = this.runExport(b)
      .catch((err) => {
        b.lastError = String(err && err.message ? err.message : err);
        try {
          if (this.store.getBackup(backupId).state === "exporting") this.store.setBackupState(backupId, "paused");
        } catch {
          /* store may be closed */
        }
      })
      .finally(() => this.tasks.delete(backupId));
    this.tasks.set(backupId, task);
  }

  pauseExport(backupId: string): void {
    const b = this.store.getBackup(backupId);
    b.stopRequested = true;
  }

  private async runExport(b: BackupRec): Promise<void> {
    const snap: StateFile = this.store.backupSnapshot(b);
    await fs.promises.mkdir(path.join(b.exportDir, "chunks"), { recursive: true });
    // The export dir must be self-contained for restore: persist the snapshot there first.
    const snapPath = path.join(b.exportDir, "snapshot.json");
    if (!fs.existsSync(snapPath)) await writeFileAtomic(snapPath, JSON.stringify(snap));

    let progress = this.loadProgress(b);
    if (!progress) {
      progress = { backupId: b.backupId, lsn: snap.lsn, copied: {}, bytesReadFromSource: 0, sessions: [] };
    }
    const session = { startedAt: new Date().toISOString(), endedAt: undefined as string | undefined, reads: [] as Array<{ hash: string; offset: number; size: number }> };
    progress.sessions.push(session);
    await this.saveProgress(b, progress);

    const wanted = snap.chunks.map((c) => c.hash).sort();
    const sizeOf = new Map(snap.chunks.map((c) => [c.hash, c.size]));
    for (const hash of wanted) {
      if (b.stopRequested) {
        session.endedAt = new Date().toISOString();
        await this.saveProgress(b, progress);
        this.store.setBackupState(b.backupId, "paused");
        return;
      }
      const dest = path.join(b.exportDir, "chunks", hash.slice(0, 2), hash);
      if (progress.copied[hash] !== undefined && fs.existsSync(dest)) {
        continue; // already confirmed in the backup: do NOT re-read from source
      }
      // Stream exactly this chunk's bytes from the source store (no blocking
      // whole-chunk read) and record the byte range actually read.
      const src = this.store.chunkPath(hash);
      await streamChunkAtomic(src, dest); // atomic + fsynced publish in the export dir
      const size = sizeOf.get(hash)!;
      progress.copied[hash] = size;
      progress.bytesReadFromSource += size;
      session.reads.push({ hash, offset: 0, size });
      await this.saveProgress(b, progress); // checkpoint after every chunk: resume never re-reads it
      if (this.throttleMs > 0) await new Promise((r) => setTimeout(r, this.throttleMs));
      else await new Promise((r) => setImmediate(r)); // yield so uploads/cleans never wait on export
    }

    session.endedAt = new Date().toISOString();
    await this.saveProgress(b, progress);
    // Atomic completion marker: a backup is restorable iff this file exists.
    await writeFileAtomic(
      path.join(b.exportDir, "backup-complete.json"),
      JSON.stringify({
        format: 1,
        backupId: b.backupId,
        lsn: snap.lsn,
        completedAt: new Date().toISOString(),
        snapshotSha256: crypto.createHash("sha256").update(fs.readFileSync(snapPath)).digest("hex"),
        chunks: snap.chunks,
        chunkBytes: snap.chunks.reduce((a, c) => a + c.size, 0),
      })
    );
    this.store.setBackupState(b.backupId, "completed"); // also releases pins + reclaims
  }

  /** Wait for a running export (used by tests/demo). */
  async wait(backupId: string, timeoutMs = 30000): Promise<void> {
    const t0 = Date.now();
    while (this.tasks.has(backupId)) {
      if (Date.now() - t0 > timeoutMs) throw new HttpError(504, "export_timeout", "export did not finish in time");
      await new Promise((r) => setTimeout(r, 25));
    }
  }
}
