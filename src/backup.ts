import * as fs from "fs";
import * as path from "path";
import * as crypto from "crypto";
import { spawn, ChildProcess } from "child_process";
import { Store } from "./store";
import { BackupRec } from "./types";

/**
 * Export layout (the export dir is metered separately from the source dir):
 *   <exportDir>/
 *     snapshot.json          point-in-time metadata (names, versions, uploads, receipts)
 *     chunks/<aa>/<sha256>   immutable chunk payloads
 *     progress.json          resumability + audit state (fsynced per chunk)
 *     export-lease.json      fencing lease: epoch + token of the sole valid writer
 *     export.lock            flock(2) kernel lock serializing live exporters
 *     backup-complete.json   written atomically at the end; presence == "complete backup"
 *
 * The export itself runs in a STANDALONE process (exporter.js), independently
 * killable with SIGKILL. The gateway keeps serving uploads and cleanup while
 * an export runs, and dying does not kill the export. Single-writer safety
 * across gateway restarts comes from the fencing lease:
 *
 *   - every export attempt gets a new monotonic epoch and random token;
 *   - the exporter re-validates the lease before every durable write and
 *     refuses to publish the completion marker once superseded;
 *   - on boot the gateway bumps the epoch, fencing any exporter orphaned by a
 *     killed gateway before it can write another byte.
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

interface CompleteMarker {
  format: 1;
  backupId: string;
  lsn: number;
  leaseEpoch: number;
  completedAt: string;
  snapshotSha256: string;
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
    /* best effort */
  }
}

interface RunningExport {
  child: ChildProcess;
  epoch: number;
  token: string;
  attempt: number;
  sessionsAtSpawn: number;
}

const MAX_LOCK_RETRIES = 25; // ~25 * 200ms = 5s, longer than any chunk fence window
const LOCK_RETRY_DELAY_MS = 200;

export class BackupManager {
  /** backupId -> currently supervised exporter process */
  private tasks = new Map<string, RunningExport>();
  private throttleMs = Number(process.env.GATEWAY_EXPORT_THROTTLE_MS ?? 0);
  private holdBeforeCompleteMs = Number(process.env.GATEWAY_EXPORT_HOLD_BEFORE_COMPLETE_MS ?? 0);
  private reconciled = false;

  constructor(private store: Store) {}

  // ------------------------------------------------------------- status IO

  status(backupId: string) {
    const b = this.store.getBackup(backupId);
    const progress = this.loadProgress(b);
    const lease = this.loadLease(b);
    const marker = this.loadMarker(b);
    const copied = progress ? Object.keys(progress.copied).length : 0;
    const running = this.tasks.has(backupId);
    return {
      backupId: b.backupId,
      lsn: b.lsn,
      state: b.state,
      exportDir: b.exportDir,
      requestedAt: b.requestedAt,
      snapshotAt: b.snapshotAt,
      returnedAt: b.returnedAt,
      totalChunks: b.pinnedChunks.length || (progress ? Object.keys(progress.copied).length : 0),
      copiedChunks: copied,
      bytesReadFromSource: progress?.bytesReadFromSource ?? 0,
      sessions: progress?.sessions.length ?? 0,
      leaseEpoch: lease?.epoch ?? 0,
      completeMarker: marker ? true : false,
      running,
      exporterPid: running ? this.tasks.get(backupId)!.child.pid : null,
      lastError: b.lastError,
    };
  }

  progressOf(backupId: string): ExportProgress | null {
    return this.loadProgress(this.store.getBackup(backupId));
  }

  private progressPath(b: BackupRec): string {
    return path.join(b.exportDir, "progress.json");
  }
  private leasePath(b: BackupRec): string {
    return path.join(b.exportDir, "export-lease.json");
  }
  private markerPath(b: BackupRec): string {
    return path.join(b.exportDir, "backup-complete.json");
  }

  private loadProgress(b: BackupRec): ExportProgress | null {
    const p = this.progressPath(b);
    if (!fs.existsSync(p)) return null;
    return JSON.parse(fs.readFileSync(p, "utf8"));
  }
  private loadLease(b: BackupRec): Lease | null {
    const p = this.leasePath(b);
    if (!fs.existsSync(p)) return null;
    return JSON.parse(fs.readFileSync(p, "utf8"));
  }
  private loadMarker(b: BackupRec): CompleteMarker | null {
    const p = this.markerPath(b);
    if (!fs.existsSync(p)) return null;
    return JSON.parse(fs.readFileSync(p, "utf8"));
  }

  private nextEpoch(b: BackupRec): number {
    const lease = this.loadLease(b);
    const progress = this.loadProgress(b);
    const marker = this.loadMarker(b);
    const seen = [lease?.epoch ?? 0, progress?.leaseEpoch ?? 0, marker?.leaseEpoch ?? 0];
    return Math.max(...seen) + 1;
  }

  // ------------------------------------------------------------- lifecycle

  /**
   * Boot reconciliation. Every exporter orphaned by a killed gateway is fenced
   * off by bumping the lease epoch BEFORE any new export can start; an export
   * that already published its completion marker is recognized and finalized
   * (this also releases the snapshot pins). Called once when the store opens.
   */
  reconcile(): void {
    if (this.reconciled) return;
    this.reconciled = true;
    for (const b of this.store.backups.values()) {
      try {
        if (b.state === "completed" || b.state === "deleted") continue;
        fs.mkdirSync(b.exportDir, { recursive: true });
        const marker = this.loadMarker(b);
        if (marker && marker.backupId === b.backupId) {
          if (!this.markerMatchesSnapshot(b, marker)) {
            b.lastError = "completion marker failed verification; ignored";
            this.fence(b);
            continue;
          }
          this.finalizeCompleted(b);
          continue;
        }
        if (b.state === "exporting") this.store.setBackupState(b.backupId, "paused");
        this.fence(b); // orphan exporter from the previous gateway can no longer write
      } catch (e) {
        b.lastError = `reconcile: ${String((e as Error).message ?? e)}`;
      }
    }
  }

  /** Supersede any current writer: the next startExport() gets a fresh epoch. */
  private fence(b: BackupRec): Lease {
    fs.mkdirSync(b.exportDir, { recursive: true });
    const epoch = this.nextEpoch(b);
    const lease: Lease = {
      backupId: b.backupId,
      epoch,
      token: crypto.randomUUID(),
      pid: process.pid,
      startedAt: new Date().toISOString(),
    };
    writeFileAtomic(this.leasePath(b), JSON.stringify(lease));
    return lease;
  }

  // ------------------------------------------------------------- export control

  /** Start (or resume) an export in a standalone process. Returns immediately. */
  startExport(backupId: string): void {
    const b = this.store.getBackup(backupId);
    if (b.state === "completed") return;
    const running = this.tasks.get(backupId);
    if (running) {
      if (running.child.exitCode === null) return; // one live exporter per backup, in this gateway
      this.tasks.delete(backupId); // defunct entry: its exit handler lost the identity race
    }
    this.stopSupervised(b.backupId);

    // A marker may have appeared since the last check (exporter finished while
    // the gateway was busy). Validate and finalize instead of spawning.
    const marker = this.loadMarker(b);
    if (marker && marker.backupId === b.backupId) {
      if (this.markerMatchesSnapshot(b, marker)) {
        this.finalizeCompleted(b);
        return;
      }
      this.quarantineMarker(b, marker, "marker failed snapshot verification");
    }
    this.spawnExport(b, 0);
  }

  /**
   * Spawn one fenced exporter attempt. `attempt` bounds the lock-contention
   * retry: a fenced orphan from a previous gateway may briefly keep the flock;
   * flock -n then exits immediately and we re-spawn with a fresh lease once the
   * orphan's drain window elapses.
   */
  private spawnExport(b: BackupRec, attempt: number): void {
    const backupId = b.backupId;
    const lease = this.fence(b); // a brand-new fence epoch for this attempt
    this.store.setBackupState(backupId, "exporting");
    // Sessions present before this attempt: a flock -n rejection never reaches
    // the exporter, so it cannot append a session. This is how the exit handler
    // tells lock contention apart from an external SIGKILL of a running export.
    const sessionsAtSpawn = this.loadProgress(b)?.sessions.length ?? 0;

    const exporterJs = path.join(__dirname, "exporter.js");
    const args = [
      exporterJs,
      "--source",
      this.store.dataDir,
      "--backup",
      backupId,
      "--export-dir",
      b.exportDir,
      "--epoch",
      String(lease.epoch),
      "--token",
      lease.token,
      "--throttle-ms",
      String(this.throttleMs),
      "--hold-before-complete-ms",
      String(this.holdBeforeCompleteMs),
    ];

    const logFile = path.join(b.exportDir, "export.lock.log");
    const logFd = fs.openSync(logFile, "a");
    const flockBin = process.env.GATEWAY_FLOCK_BIN || "/usr/bin/flock";
    const useFlock = fs.existsSync(flockBin);
    let child: ChildProcess;
    const commonEnv = { ...process.env, GATEWAY_UNDER_FLOCK: useFlock ? "1" : "0" };
    if (useFlock) {
      // Own process group (detached) so a single negative-pid signal reaches
      // BOTH flock and the node exporter; the kernel lock lives for the group's
      // lifetime and is released automatically by SIGKILL.
      child = spawn(
        flockBin,
        ["-n", path.join(b.exportDir, "export.lock"), process.execPath, ...args],
        { stdio: ["ignore", logFd, logFd], env: commonEnv, detached: true }
      );
    } else {
      child = spawn(process.execPath, args, { stdio: ["ignore", logFd, logFd], env: commonEnv, detached: true });
    }
    fs.closeSync(logFd);
    child.unref(); // the gateway must not stay alive just because an export is running

    const entry: RunningExport = { child, epoch: lease.epoch, token: lease.token, attempt, sessionsAtSpawn };
    this.tasks.set(backupId, entry);
    child.once("exit", (code) => this.onExporterExit(b.backupId, entry, code, useFlock));
  }

  /**
   * Cooperative pause: SIGTERM the detached exporter group. The exporter has no
   * signal handler, so it terminates at the current chunk boundary (progress is
   * fsynced after every chunk); the exit handler flips the job to "paused".
   */
  pauseExport(backupId: string): void {
    const running = this.tasks.get(backupId);
    if (running && running.child.exitCode === null) this.signalGroup(running.child, "SIGTERM");
  }

  private stopSupervised(backupId: string): void {
    const r = this.tasks.get(backupId);
    if (!r) return;
    this.tasks.delete(backupId);
    if (r.child.exitCode === null) this.signalGroup(r.child, "SIGTERM");
  }

  /** Signal the whole detached process group (flock wrapper + node exporter). */
  private signalGroup(child: ChildProcess, sig: NodeJS.Signals): void {
    try {
      if (child.pid) process.kill(-child.pid, sig);
    } catch {
      try {
        child.kill(sig); // group already gone: fall back to the direct child
      } catch {
        /* exited */
      }
    }
  }

  /**
   * Called only when the HTTP server itself closes. Exporter processes are
   * detached and intentionally keep running when the gateway is killed: the
   * lease fence decides what they may still write. Journaled state, pins and
   * on-disk export progress all survive without this call.
   */
  shutdown(): void {
    for (const id of [...this.tasks.keys()]) {
      const r = this.tasks.get(id)!;
      this.tasks.delete(id);
      // Best-effort: drop bookkeeping only; do NOT signal the detached group,
      // so an in-flight export can finish or be resumed by the next gateway.
      r.child.removeAllListeners("exit");
    }
  }

  /** Hard stop of the supervised exporter group (used by backup deletion). */
  killExportGroup(backupId: string): void {
    const r = this.tasks.get(backupId);
    if (!r) return;
    this.tasks.delete(backupId);
    if (r.child.exitCode === null) this.signalGroup(r.child, "SIGKILL");
  }

  private onExporterExit(backupId: string, entry: RunningExport, code: number | null, usedFlock: boolean): void {
    const current = this.tasks.get(backupId);
    if (current === entry) this.tasks.delete(backupId);
    let b: BackupRec;
    try {
      b = this.store.getBackup(backupId);
    } catch {
      return; // backup deleted meanwhile
    }
    const marker = this.loadMarker(b);
    if (marker && marker.backupId === b.backupId) {
      if (this.markerMatchesSnapshot(b, marker)) {
        // Single-writer rule, made explicit: accept only a marker published by
        // the lease currently in force. A fenced (older) exporter cannot pass
        // its own fence() check, so this branch is defense-in-depth plus audit.
        const lease = this.loadLease(b);
        if (!lease || marker.leaseEpoch !== lease.epoch) {
          this.quarantineMarker(b, marker, `marker epoch ${marker.leaseEpoch} does not match lease ${lease?.epoch ?? "none"}`);
        } else {
          this.finalizeCompleted(b);
          return;
        }
      } else {
        this.quarantineMarker(b, marker, "marker failed snapshot verification");
      }
    }
    // Lock contention: flock -n exits non-zero almost immediately when a fenced
    // orphan still holds the kernel lock. The exporter never starts, so it adds
    // no progress session. Re-spawn with a fresh lease after a short backoff
    // until the orphan drains. An external SIGKILL of a RUNNING exporter, by
    // contrast, DID append a session and must surface as "paused", not retry.
    const sessionsNow = this.loadProgress(b)?.sessions.length ?? 0;
    const lockRejected = usedFlock && code !== 0 && sessionsNow === entry.sessionsAtSpawn;
    if (lockRejected && entry.attempt < MAX_LOCK_RETRIES && b.state === "exporting") {
      b.lastError = `export lock busy (attempt ${entry.attempt + 1}); retrying`;
      setTimeout(() => {
        // Skip the retry if a newer request superseded this entry or the job
        // reached a terminal state while the timer was pending.
        if (this.tasks.has(backupId) || b.state !== "exporting") return;
        try {
          this.spawnExport(b, entry.attempt + 1);
        } catch (e) {
          b.lastError = `retry spawn failed: ${String((e as Error).message ?? e)}`;
          this.store.setBackupState(backupId, "paused");
        }
      }, LOCK_RETRY_DELAY_MS);
      return;
    }
    // No accepted completion marker: the export is interrupted/paused. Resume
    // along the same backup id and cut on the next startExport() call.
    if (b.state === "exporting") {
      b.lastError = code === 0 ? "exporter exited before completion (fenced or paused)" : `exporter exited with code ${code}`;
      this.store.setBackupState(backupId, "paused");
    }
  }

  // ------------------------------------------------------------- completion

  private markerMatchesSnapshot(b: BackupRec, marker: CompleteMarker): boolean {
    const snapPath = path.join(b.exportDir, "snapshot.json");
    if (!fs.existsSync(snapPath)) return false;
    const digest = crypto.createHash("sha256").update(fs.readFileSync(snapPath)).digest("hex");
    if (digest !== marker.snapshotSha256) return false;
    if (marker.lsn !== b.lsn) return false;
    // Every chunk the snapshot requires must be present and content-valid.
    const snap = JSON.parse(fs.readFileSync(snapPath, "utf8")) as { chunks: Array<{ hash: string; size: number }> };
    for (const c of snap.chunks) {
      const p = path.join(b.exportDir, "chunks", c.hash.slice(0, 2), c.hash);
      if (!fs.existsSync(p)) return false;
      const data = fs.readFileSync(p);
      if (data.length !== c.size || crypto.createHash("sha256").update(data).digest("hex") !== c.hash) return false;
    }
    return true;
  }

  private quarantineMarker(b: BackupRec, marker: CompleteMarker, reason: string): void {
    b.lastError = reason;
    const p = this.markerPath(b);
    try {
      fs.renameSync(p, path.join(b.exportDir, `rejected-backup-complete-${marker.leaseEpoch}.json`));
    } catch {
      /* already gone */
    }
    if (b.state === "exporting") this.store.setBackupState(b.backupId, "paused");
  }

  /**
   * Publish the authoritative "completed" state through the gateway journal.
   * This is the ONLY path that releases the backup's pins, and it can run at
   * most once: setBackupState is a no-op when the state is already terminal.
   */
  private finalizeCompleted(b: BackupRec): void {
    if (b.state === "completed") return;
    this.store.setBackupState(b.backupId, "completed"); // journaled; apply() releases pins; reclaims garbage
    b.lastError = undefined;
    this.stopSupervised(b.backupId);
  }
}
