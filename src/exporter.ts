import * as fs from "fs";
import * as path from "path";
import * as crypto from "crypto";

/**
 * Standalone backup exporter — a process INDEPENDENT of the gateway.
 *
 *   node dist/exporter.js --source <sourceDataDir> --backup <backupId> \
 *        --export-dir <dir> --epoch <n> --token <token> [--throttle-ms N] \
 *        [--hold-before-complete-ms N]
 *
 * The gateway normally launches this under `flock -n <exportDir>/export.lock`,
 * i.e. a real kernel advisory lock whose lifetime is bound to the process:
 * SIGKILL releases it automatically. The authoritative single-writer safety,
 * however, is the epoch fence in export-lease.json, which also survives the
 * gateway's own death/restart.
 *
 * Contract:
 *  - reads ONLY from <sourceDataDir> (snapshot metadata + immutable chunks);
 *    it never mutates the source store, so killing the exporter cannot affect
 *    gateway uploads, commits or cleanup.
 *  - writes ONLY inside <exportDir>.
 *  - every durable write is fenced: if the gateway restarted (or handed the
 *    backup to another exporter) the lease epoch/token no longer match and this
 *    process exits BEFORE writing anything.
 *  - progress.json is fsynced after every chunk, so SIGKILL at any point leaves
 *    a resumable export: the next session never re-reads a chunk whose bytes
 *    are already confirmed in the export directory.
 */

interface ExportProgress {
  backupId: string;
  lsn: number;
  leaseEpoch: number;
  copied: Record<string, number>;
  bytesReadFromSource: number;
  sessions: Array<{ startedAt: string; endedAt?: string; reads: Array<{ hash: string; offset: number; size: number }> }>;
}

interface Lease {
  backupId: string;
  epoch: number;
  token: string;
  pid: number;
  startedAt: string;
}

interface SnapshotChunk {
  hash: string;
  size: number;
}

interface StateSnapshot {
  lsn: number;
  chunks: SnapshotChunk[];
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
  try {
    const dfd = fs.openSync(path.dirname(file), "r");
    try {
      fs.fsyncSync(dfd);
    } finally {
      fs.closeSync(dfd);
    }
  } catch {
    /* directory fsync best effort */
  }
}

class FenceError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "FenceError";
  }
}

function arg(flag: string): string {
  const i = process.argv.indexOf(flag);
  if (i < 0 || !process.argv[i + 1]) throw new Error(`missing required argument ${flag}`);
  return process.argv[i + 1]!;
}
function optArg(flag: string, dflt: string): string {
  const i = process.argv.indexOf(flag);
  return i >= 0 && process.argv[i + 1] ? process.argv[i + 1]! : dflt;
}

function waitMs(ms: number): void {
  // Blocking wait is fine: the exporter is a separate process, serves no
  // requests, and this keeps it alive in a well-defined fault-injection window.
  const until = Date.now() + ms;
  while (Date.now() < until) {
    /* spin */
  }
}

/**
 * Fallback mutual exclusion for platforms without /usr/bin/flock (the gateway
 * normally wraps us under flock itself). Token-guarded file with a live-PID
 * probe so a crashed exporter's stale lock is reclaimed.
 */
function acquireFallbackLock(lockPath: string, token: string): () => void {
  if (fs.existsSync(lockPath)) {
    try {
      const prev = JSON.parse(fs.readFileSync(lockPath, "utf8")) as { token: string; pid: number };
      if (prev.pid && process.kill(prev.pid, 0)) {
        throw new FenceError(`export lock held by live pid ${prev.pid}`);
      }
    } catch (e) {
      if (e instanceof FenceError) throw e;
      /* corrupt/stale lock: fall through and reclaim */
    }
  }
  writeFileAtomic(lockPath, JSON.stringify({ token, pid: process.pid, at: new Date().toISOString() }));
  return () => {
    try {
      const cur = JSON.parse(fs.readFileSync(lockPath, "utf8")) as { token: string };
      if (cur.token === token) fs.unlinkSync(lockPath);
    } catch {
      /* already superseded */
    }
  };
}

function main(): void {
  const sourceDir = path.resolve(arg("--source"));
  const backupId = arg("--backup");
  const exportDir = path.resolve(arg("--export-dir"));
  const epoch = Number(arg("--epoch"));
  const token = arg("--token");
  const throttleMs = Number(optArg("--throttle-ms", process.env.GATEWAY_EXPORT_THROTTLE_MS ?? "0"));
  const holdBeforeCompleteMs = Number(optArg("--hold-before-complete-ms", process.env.GATEWAY_EXPORT_HOLD_BEFORE_COMPLETE_MS ?? "0"));

  const leasePath = path.join(exportDir, "export-lease.json");
  const lockPath = path.join(exportDir, "export.lock");
  const progressPath = path.join(exportDir, "progress.json");
  const snapPath = path.join(exportDir, "snapshot.json");

  const readLease = (): Lease => {
    if (!fs.existsSync(leasePath)) throw new FenceError("lease file vanished");
    const lease = JSON.parse(fs.readFileSync(leasePath, "utf8")) as Lease;
    if (lease.backupId !== backupId || lease.epoch !== epoch || lease.token !== token) {
      throw new FenceError(`lease superseded (holder epoch=${lease.epoch}, mine=${epoch})`);
    }
    return lease;
  };

  const fence = (): void => {
    readLease(); // throws FenceError once the gateway has moved on
    if (fs.existsSync(progressPath)) {
      const p = JSON.parse(fs.readFileSync(progressPath, "utf8")) as ExportProgress;
      if (p.leaseEpoch > epoch) {
        throw new FenceError(`progress already advanced by epoch ${p.leaseEpoch}`);
      }
    }
  };

  fs.mkdirSync(path.join(exportDir, "chunks"), { recursive: true });

  // 1) same-host lock (no-op when the gateway already wrapped us under flock),
  //    then validate the lease before ANY write.
  const releaseLock = process.env.GATEWAY_UNDER_FLOCK === "1" ? () => undefined : acquireFallbackLock(lockPath, token);
  try {
    readLease();

    // 2) load the point-in-time snapshot straight from the source data dir
    //    (no gateway process involved). The export dir must be self-contained,
    //    so snapshot.json is published first.
    const metaCandidates = [
      path.join(sourceDir, "backups", `${backupId}.snapshot.json`),
      snapPath, // source dir already lost: use the copy published by a prior session
    ];
    let snap: StateSnapshot | null = null;
    for (const c of metaCandidates) {
      if (fs.existsSync(c)) {
        snap = JSON.parse(fs.readFileSync(c, "utf8")) as StateSnapshot;
        break;
      }
    }
    if (!snap) throw new Error(`snapshot for ${backupId} not found in source dir or export dir`);
    if (!fs.existsSync(snapPath)) {
      fence();
      writeFileAtomic(snapPath, JSON.stringify(snap));
    }

    // 3) open / initialize resumable progress at OUR fence epoch
    let progress: ExportProgress;
    if (fs.existsSync(progressPath)) {
      progress = JSON.parse(fs.readFileSync(progressPath, "utf8")) as ExportProgress;
      if (progress.backupId !== backupId) throw new Error("progress.json belongs to a different backup");
      if (progress.leaseEpoch > epoch) throw new FenceError("progress belongs to a newer lease epoch");
    } else {
      progress = { backupId, lsn: snap.lsn, leaseEpoch: epoch, copied: {}, bytesReadFromSource: 0, sessions: [] };
    }
    const session = { startedAt: new Date().toISOString(), endedAt: undefined as string | undefined, reads: [] as Array<{ hash: string; offset: number; size: number }> };
    progress.sessions.push(session);
    fence();
    writeFileAtomic(progressPath, JSON.stringify(progress));

    // 4) copy every snapshot chunk along the ORIGINAL cut. Chunks already
    //    confirmed in the export dir are skipped — never re-read from source.
    const wanted = snap.chunks.map((c) => c.hash).sort();
    const sizeOf = new Map(snap.chunks.map((c) => [c.hash, c.size]));
    for (const hash of wanted) {
      fence();
      const dest = path.join(exportDir, "chunks", hash.slice(0, 2), hash);
      if (progress.copied[hash] !== undefined && fs.existsSync(dest)) continue;

      // The source chunk is guaranteed present: the backup's pin blocks the
      // gateway reclaimer until the backup completes.
      const src = path.join(sourceDir, "chunks", hash.slice(0, 2), hash);
      if (!fs.existsSync(src)) {
        if (!fs.existsSync(dest)) throw new Error(`source chunk ${hash} unavailable and not present in export dir`);
        continue; // source dir lost mid-run; an earlier session already copied it
      }
      const data = fs.readFileSync(src); // exact bytes read from source for this session
      const digest = crypto.createHash("sha256").update(data).digest("hex");
      if (digest !== hash) throw new Error(`source chunk ${hash} failed content verification`);
      fs.mkdirSync(path.dirname(dest), { recursive: true });
      writeFileAtomic(dest, data); // atomic publish inside the export dir
      const size = sizeOf.get(hash)!;
      progress.copied[hash] = size;
      progress.bytesReadFromSource += size;
      session.reads.push({ hash, offset: 0, size });
      fence();
      writeFileAtomic(progressPath, JSON.stringify(progress)); // checkpoint after each chunk
      if (throttleMs > 0) waitMs(throttleMs);
    }

    session.endedAt = new Date().toISOString();
    fence();
    writeFileAtomic(progressPath, JSON.stringify(progress));

    // 5) completion handoff window. The demo can kill the gateway here while
    //    the exporter is still alive; the fence decides who may publish. Only
    //    the holder of the current lease can write the completion marker.
    if (holdBeforeCompleteMs > 0) waitMs(holdBeforeCompleteMs);
    fence();

    const completePath = path.join(exportDir, "backup-complete.json");
    if (!fs.existsSync(completePath)) {
      writeFileAtomic(
        completePath,
        JSON.stringify({
          format: 1,
          backupId,
          lsn: snap.lsn,
          leaseEpoch: epoch,
          completedAt: new Date().toISOString(),
          snapshotSha256: crypto.createHash("sha256").update(fs.readFileSync(snapPath)).digest("hex"),
          chunks: snap.chunks,
          chunkBytes: snap.chunks.reduce((a, c) => a + c.size, 0),
        })
      );
    }
    console.log(`[exporter ${backupId}] complete epoch=${epoch} chunks=${Object.keys(progress.copied).length}/${wanted.length}`);
  } finally {
    releaseLock();
  }
}

try {
  main();
} catch (e) {
  if (e instanceof FenceError) {
    // Expected when a newer gateway/export session has taken over.
    console.log(`[exporter] fenced, exiting without writing: ${e.message}`);
    process.exit(0);
  }
  console.error(`[exporter] failed: ${(e as Error).stack || e}`);
  process.exit(1);
}
