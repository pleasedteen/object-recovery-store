import * as fs from "fs";
import * as path from "path";
import * as crypto from "crypto";
import { StateFile } from "./types";

/**
 * Restore a data directory from a COMPLETE backup export, with no access to the
 * original source directory:
 *
 *   node dist/restore.js --backup <exportDir> --data <newDataDir>
 *
 * The restored directory is a fully independent gateway data dir: name pointers,
 * all readable versions, commit receipts and the confirmed bytes of unfinished
 * uploads all correspond to the backup's restore point (its LSN). Original
 * upload ids keep working: re-committing a committed upload returns the original
 * receipt; an unfinished upload resumes from its confirmed parts.
 */
export function restore(backupDir: string, dataDir: string): { lsn: number; objects: number; versions: number; uploadsActive: number; chunks: number; bytes: number } {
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
  if (complete.lsn !== snap.lsn) {
    throw new Error(`refusing to restore: completion marker lsn ${complete.lsn} != snapshot lsn ${snap.lsn} (mixed export dir)`);
  }

  if (fs.existsSync(dataDir) && fs.readdirSync(dataDir).length > 0) {
    throw new Error(`refusing to restore into non-empty directory: ${dataDir}`);
  }
  const chunksDir = path.join(dataDir, "chunks");
  fs.mkdirSync(path.join(chunksDir, "tmp"), { recursive: true });
  fs.mkdirSync(path.join(dataDir, "journal"), { recursive: true });
  fs.mkdirSync(path.join(dataDir, "checkpoints"), { recursive: true });
  fs.mkdirSync(path.join(dataDir, "backups"), { recursive: true });

  // Copy + verify every chunk that live state references. The backup alone must
  // be sufficient. (Chunks pinned-but-garbage at the restore point are skipped:
  // nothing readable references them.)
  const live = new Set<string>();
  for (const v of snap.versions) for (const c of v.chunks) live.add(c.hash);
  for (const u of snap.uploads) if (u.state === "active") for (const p of u.parts) live.add(p.hash);
  let bytes = 0;
  for (const c of snap.chunks) {
    if (!live.has(c.hash)) continue;
    const src = path.join(backupDir, "chunks", c.hash.slice(0, 2), c.hash);
    if (!fs.existsSync(src)) throw new Error(`chunk ${c.hash} missing from backup`);
    const data = fs.readFileSync(src);
    const h = crypto.createHash("sha256").update(data).digest("hex");
    if (h !== c.hash) throw new Error(`chunk ${c.hash} corrupt in backup (content hash ${h})`);
    if (data.length !== c.size) throw new Error(`chunk ${c.hash} size mismatch in backup`);
    const dst = path.join(chunksDir, c.hash.slice(0, 2), c.hash);
    fs.mkdirSync(path.dirname(dst), { recursive: true });
    fs.writeFileSync(dst, data);
    bytes += data.length;
  }

  // Materialize the metadata checkpoint at the backup's LSN. The fresh journal
  // starts empty; the next mutation gets LSN restorePoint+1. Backup jobs are NOT
  // carried over: the restored dir starts with no pins and no backup records.
  const state: StateFile = { ...snap, lsn: complete.lsn, backups: [], chunks: snap.chunks.filter((c) => live.has(c.hash)) };
  const ckpt = path.join(dataDir, "checkpoints", `state-${complete.lsn}.json`);
  fs.writeFileSync(ckpt, JSON.stringify(state));
  const fd = fs.openSync(ckpt, "r");
  try {
    fs.fsyncSync(fd);
  } finally {
    fs.closeSync(fd);
  }

  return {
    lsn: complete.lsn,
    objects: Object.keys(snap.names).length,
    versions: snap.versions.length,
    uploadsActive: snap.uploads.filter((u) => u.state === "active").length,
    chunks: snap.chunks.length,
    bytes,
  };
}

function arg(flag: string): string | undefined {
  const i = process.argv.indexOf(flag);
  return i >= 0 ? process.argv[i + 1] : undefined;
}

if (require.main === module) {
  const backupDir = arg("--backup");
  const dataDir = arg("--data");
  if (!backupDir || !dataDir) {
    console.error("usage: node dist/restore.js --backup <exportDir> --data <newDataDir>");
    process.exit(2);
  }
  const summary = restore(path.resolve(backupDir), path.resolve(dataDir));
  console.log(`[restore] ok: lsn=${summary.lsn} objects=${summary.objects} versions=${summary.versions} activeUploads=${summary.uploadsActive} chunks=${summary.chunks} bytes=${summary.bytes}`);
  console.log(`[restore] start the gateway with: node dist/server.js --data ${dataDir} --port <port>`);
}
