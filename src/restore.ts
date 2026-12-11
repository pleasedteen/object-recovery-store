import * as fs from "fs";
import * as path from "path";
import * as crypto from "crypto";
import { StateFile } from "./types";
import { ArchiveHeader, ArchiveSegment } from "./archive";
import { ReplayState, applyEntry, stateFromFile, serializeState } from "./replay";

/**
 * Restore a data directory from a COMPLETE backup export, optionally advanced
 * through a continuous-archive directory to a chosen LSN (or a chosen commit
 * receipt), with no access to the original source directory:
 *
 *   node dist/restore.js --backup <exportDir> --data <newDataDir>
 *   node dist/restore.js --backup <exportDir> --archive <archiveDir> --data <newDataDir>
 *   node dist/restore.js --backup <exportDir> --archive <archiveDir> --data <newDataDir> --lsn <N>
 *   node dist/restore.js --backup <exportDir> --archive <archiveDir> --data <newDataDir> --receipt <uploadId>
 *
 * The restored directory is a fully independent gateway data dir: name
 * pointers, all readable versions, commit receipts and the confirmed bytes of
 * unfinished uploads all correspond to the chosen point in time. With a selector
 * the restore lands exactly on that commit: the original receipt, name pointer
 * and readable versions are what a client saw when it was acknowledged, and the
 * original upload id keeps working (re-commit returns the original receipt,
 * unfinished uploads resume).
 */

export interface RestoreOptions {
  lsn?: number;
  receiptUploadId?: string;
}

export interface RestoreSummary {
  lsn: number;
  objects: number;
  versions: number;
  uploadsActive: number;
  chunks: number;
  bytes: number;
  fromArchive: boolean;
  receipt?: unknown;
}

function loadArchive(archiveDir: string): { header: ArchiveHeader; base: StateFile; segments: ArchiveSegment[] } {
  const headerPath = path.join(archiveDir, "archive.json");
  if (!fs.existsSync(headerPath)) throw new Error(`refusing to restore: ${headerPath} missing — not an archive directory`);
  const header = JSON.parse(fs.readFileSync(headerPath, "utf8")) as ArchiveHeader;
  const basePath = path.join(archiveDir, "base-state.json");
  if (!fs.existsSync(basePath)) throw new Error(`refusing to restore: ${basePath} missing — archive base state incomplete`);
  const base = JSON.parse(fs.readFileSync(basePath, "utf8")) as StateFile;
  const segDir = path.join(archiveDir, "segments");
  const segments: ArchiveSegment[] = [];
  if (fs.existsSync(segDir)) {
    for (const f of fs.readdirSync(segDir)) {
      if (!/^\d+-\d+\.json$/.test(f)) continue;
      segments.push(JSON.parse(fs.readFileSync(path.join(segDir, f), "utf8")) as ArchiveSegment);
    }
  }
  segments.sort((a, b) => a.fromLsn - b.fromLsn);
  return { header, base, segments };
}

function contiguousThrough(segments: ArchiveSegment[], baseLsn: number): number {
  let cur = baseLsn;
  for (const s of segments) {
    if (s.fromLsn > cur + 1) break;
    if (s.toLsn > cur) cur = s.toLsn;
  }
  return cur;
}

function findReceipt(segments: ArchiveSegment[], uploadId: string): { lsn: number; receipt: unknown } | null {
  for (const seg of segments) {
    for (const e of seg.entries) {
      if (e.type === "upload_committed" && e.uploadId === uploadId) return { lsn: e.lsn, receipt: e.receipt };
    }
  }
  return null;
}

export function restore(backupDir: string, dataDir: string, opts: RestoreOptions = {}, archiveDir?: string): RestoreSummary {
  const completePath = path.join(backupDir, "backup-complete.json");
  if (!fs.existsSync(completePath)) {
    throw new Error(`refusing to restore: ${completePath} missing — the backup is not complete`);
  }
  const complete = JSON.parse(fs.readFileSync(completePath, "utf8"));
  const snapPath = path.join(backupDir, "snapshot.json");
  const snapRaw = fs.readFileSync(snapPath);
  const digest = crypto.createHash("sha256").update(snapRaw).digest("hex");
  if (digest !== complete.snapshotSha256) {
    throw new Error(`snapshot.json sha256 mismatch (expected ${complete.snapshotSha256}, got ${digest})`);
  }
  const snap: StateFile = JSON.parse(snapRaw.toString("utf8"));

  // Base metadata: the backup's point-in-time snapshot, advanced to the archive
  // base cut when continuous archiving is present.
  let state: ReplayState = stateFromFile(snap, false);
  let baseLsn = complete.lsn;
  let archiveChunkDir = "";
  let segments: ArchiveSegment[] = [];
  let fromArchive = false;

  if (archiveDir) {
    const arc = loadArchive(archiveDir);
    if (arc.header.backupId !== complete.backupId) {
      throw new Error(`archive ${arc.header.archiveId} belongs to backup ${arc.header.backupId}, not ${complete.backupId}`);
    }
    if (arc.base.lsn < complete.lsn) {
      throw new Error(`archive base LSN ${arc.base.lsn} is before the backup restore point ${complete.lsn}`);
    }
    state = stateFromFile(arc.base, false);
    baseLsn = arc.base.lsn;
    segments = arc.segments;
    archiveChunkDir = path.join(archiveDir, "chunks");
    if (baseLsn > complete.lsn) fromArchive = true;
  }

  // Resolve the target point in time.
  let targetLsn = baseLsn;
  let receipt: unknown;
  if (segments.length > 0) {
    if (opts.receiptUploadId) {
      const hit = findReceipt(segments, opts.receiptUploadId);
      if (hit) {
        targetLsn = hit.lsn;
        receipt = hit.receipt;
      } else {
        const u = state.uploads.get(opts.receiptUploadId);
        if (!u?.receipt) throw new Error(`no commit receipt for upload '${opts.receiptUploadId}' at or after the archive base`);
        targetLsn = baseLsn;
        receipt = u.receipt;
      }
    } else if (opts.lsn !== undefined) {
      targetLsn = opts.lsn;
    } else {
      targetLsn = segments[segments.length - 1].toLsn;
    }
  } else if (opts.receiptUploadId) {
    const u = state.uploads.get(opts.receiptUploadId);
    if (!u?.receipt) throw new Error(`no commit receipt for upload '${opts.receiptUploadId}'`);
    receipt = u.receipt;
  }
  if (targetLsn < baseLsn) throw new Error(`requested LSN ${targetLsn} is before the archive base ${baseLsn}`);
  const covered = contiguousThrough(segments, baseLsn);
  if (targetLsn > covered) throw new Error(`requested LSN ${targetLsn} is beyond the archived window (through ${covered})`);

  if (targetLsn > baseLsn) {
    const toApply = [];
    for (const seg of segments) for (const e of seg.entries) if (e.lsn > baseLsn && e.lsn <= targetLsn) toApply.push(e);
    toApply.sort((a, b) => a.lsn - b.lsn);
    for (const e of toApply) applyEntry(state, e);
    fromArchive = true;
  }
  // Backup jobs are not carried into the restored directory, so their snapshot
  // pins (replayed from archive backup_created/backup_state records) must not
  // leak into the restored chunk metadata.
  for (const c of state.chunks.values()) c.pins = 0;
  state.backups.clear();

  if (fs.existsSync(dataDir) && fs.readdirSync(dataDir).length > 0) {
    throw new Error(`refusing to restore into non-empty directory: ${dataDir}`);
  }
  const chunksDir = path.join(dataDir, "chunks");
  fs.mkdirSync(path.join(chunksDir, "tmp"), { recursive: true });
  fs.mkdirSync(path.join(dataDir, "journal"), { recursive: true });
  fs.mkdirSync(path.join(dataDir, "checkpoints"), { recursive: true });
  fs.mkdirSync(path.join(dataDir, "backups"), { recursive: true });

  // Copy + verify every chunk the restored state references. Payloads come from
  // the full backup first, then from the archive delta.
  const live = new Set<string>();
  for (const v of state.versions.values()) if (!v.deleted) for (const c of v.chunks) live.add(c.hash);
  for (const u of state.uploads.values()) if (u.state === "active") for (const p of u.parts.values()) live.add(p.hash);

  let bytes = 0;
  for (const hash of live) {
    const meta = state.chunks.get(hash);
    const size = meta ? meta.size : 0;
    let src: string | null = null;
    const inBackup = path.join(backupDir, "chunks", hash.slice(0, 2), hash);
    if (fs.existsSync(inBackup)) src = inBackup;
    else if (archiveChunkDir) {
      const inArchive = path.join(archiveChunkDir, hash.slice(0, 2), hash);
      if (fs.existsSync(inArchive)) src = inArchive;
    }
    if (!src) throw new Error(`chunk ${hash} missing from backup and archive`);
    const data = fs.readFileSync(src);
    const h = crypto.createHash("sha256").update(data).digest("hex");
    if (h !== hash) throw new Error(`chunk ${hash} corrupt (content hash ${h})`);
    if (size && data.length !== size) throw new Error(`chunk ${hash} size mismatch (${data.length} != ${size})`);
    const dst = path.join(chunksDir, hash.slice(0, 2), hash);
    fs.mkdirSync(path.dirname(dst), { recursive: true });
    fs.writeFileSync(dst, data);
    bytes += data.length;
  }

  // Materialize the metadata checkpoint at the restore LSN. Backup jobs and the
  // archive retention floor are NOT carried over: the restored dir is a plain,
  // independent gateway dir at exactly that point in time.
  const out: StateFile = serializeState(state, targetLsn);
  out.backups = [];
  const ckpt = path.join(dataDir, "checkpoints", `state-${targetLsn}.json`);
  fs.writeFileSync(ckpt, JSON.stringify(out));
  const fd = fs.openSync(ckpt, "r");
  try {
    fs.fsyncSync(fd);
  } finally {
    fs.closeSync(fd);
  }

  return {
    lsn: targetLsn,
    objects: Object.keys(out.names).length,
    versions: out.versions.length,
    uploadsActive: out.uploads.filter((u) => u.state === "active").length,
    chunks: live.size,
    bytes,
    fromArchive,
    receipt,
  };
}

function arg(flag: string): string | undefined {
  const i = process.argv.indexOf(flag);
  return i >= 0 ? process.argv[i + 1] : undefined;
}

if (require.main === module) {
  const backupDir = arg("--backup");
  const dataDir = arg("--data");
  const archiveDir = arg("--archive");
  const lsnArg = arg("--lsn");
  const receiptArg = arg("--receipt");
  if (!backupDir || !dataDir) {
    console.error("usage: node dist/restore.js --backup <exportDir> [--archive <archiveDir> [--lsn <N> | --receipt <uploadId>]] --data <newDataDir>");
    process.exit(2);
  }
  const opts: RestoreOptions = {};
  if (lsnArg !== undefined) opts.lsn = Number(lsnArg);
  if (receiptArg !== undefined) opts.receiptUploadId = receiptArg;
  const summary = restore(path.resolve(backupDir), path.resolve(dataDir), opts, archiveDir ? path.resolve(archiveDir) : undefined);
  console.log(
    `[restore] ok: lsn=${summary.lsn} objects=${summary.objects} versions=${summary.versions} activeUploads=${summary.uploadsActive} chunks=${summary.chunks} bytes=${summary.bytes}` +
      (summary.fromArchive ? " (archive applied)" : "")
  );
  if (summary.receipt) console.log(`[restore] receipt: ${JSON.stringify(summary.receipt)}`);
  console.log(`[restore] start the gateway with: node dist/server.js --data ${dataDir} --port <port>`);
}
