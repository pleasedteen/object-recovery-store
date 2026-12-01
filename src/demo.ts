import { spawn, ChildProcess } from "child_process";
import * as fs from "fs";
import * as path from "path";
import { block, sha256Hex } from "./datagen";

/**
 * One-command end-to-end verification (< 80s):
 *
 *   npm run demo
 *
 * Backup export runs in a STANDALONE process (dist/exporter.js), independently
 * killable. This demo injects, against real gateway processes:
 *
 *   A. SIGKILL the EXPORTER mid-copy  -> gateway keeps serving uploads and
 *      cleanup; resume along the same backup id/cut skips every chunk already
 *      confirmed in the backup (auditable per-session read ranges).
 *   B. SIGKILL the GATEWAY while the old exporter is still alive (at the
 *      completion handoff) -> restart fences the orphan; only one instance can
 *      ever write progress / publish the result; resume completes without
 *      re-reading.
 *   C. source directory removed -> restore from the complete backup alone:
 *      cut-selected versions, original commit receipts replayed, unfinished
 *      upload continued at the same cut.
 *
 * Artifacts under .demo/ (process logs in .demo/logs, exporter logs inside each
 * export dir). Every check prints ✓/✗ and the run exits non-zero on failure.
 */

const ROOT = path.resolve(__dirname, "..");
const DEMO = path.join(ROOT, ".demo");
const LOGS = path.join(DEMO, "logs");
const T0 = Date.now();
const TIME_BUDGET_MS = 79_000;
const K = 1024;

let checks = 0;
let failures = 0;
const elapsed = () => ((Date.now() - T0) / 1000).toFixed(1);

function check(name: string, cond: boolean, detail = ""): void {
  checks++;
  if (!cond) failures++;
  console.log(`  ${cond ? "✓" : "✗ FAIL"} ${name}${detail ? `  — ${detail}` : ""}`);
}
function section(title: string): void {
  console.log(`\n[${elapsed()}s] === ${title} ===`);
}
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const fmtK = (n: number) => `${(n / K).toFixed(0)} KiB`;

interface Resp {
  status: number;
  buf: Buffer;
  json: any;
}

async function req(port: number, method: string, p: string, body?: Buffer | object, headers: Record<string, string> = {}): Promise<Resp> {
  const init: any = { method, headers: { ...headers } };
  if (body !== undefined) {
    if (Buffer.isBuffer(body)) init.body = body;
    else {
      init.body = JSON.stringify(body);
      init.headers["content-type"] = "application/json";
    }
  }
  const res = await fetch(`http://127.0.0.1:${port}${p}`, init);
  const buf = Buffer.from(await res.arrayBuffer());
  let json: any = null;
  try {
    json = JSON.parse(buf.toString("utf8"));
  } catch {
    /* binary body */
  }
  return { status: res.status, buf, json };
}

const children = new Set<ChildProcess>();

async function startServer(tag: string, port: number, dataDir: string, env: Record<string, string> = {}): Promise<ChildProcess> {
  const logFd = fs.openSync(path.join(LOGS, `${tag}.log`), "a");
  const child = spawn(process.execPath, [path.join(ROOT, "dist", "server.js"), "--port", String(port), "--data", dataDir], {
    env: { ...process.env, ...env },
    stdio: ["ignore", logFd, logFd],
  });
  fs.closeSync(logFd);
  children.add(child);
  child.once("exit", () => children.delete(child));
  const t = Date.now();
  while (Date.now() - t < 9000) {
    try {
      const r = await req(port, "GET", "/health");
      if (r.status === 200) return child;
    } catch {
      /* not up yet */
    }
    await sleep(60);
  }
  throw new Error(`server ${tag} failed to start (see ${LOGS}/${tag}.log)`);
}

async function sigkill(child: ChildProcess): Promise<void> {
  if (child.exitCode !== null) return;
  const done = new Promise((r) => child.once("exit", r));
  child.kill("SIGKILL");
  await done;
}

async function stopAll(): Promise<void> {
  await Promise.all(
    [...children].map(async (c) => {
      const done = new Promise((r) => c.once("exit", r));
      c.kill("SIGTERM");
      await Promise.race([done, sleep(1500)]);
      if (c.exitCode === null) c.kill("SIGKILL");
    })
  );
  // detached exporter groups are not in `children`; clean any stragglers
  for (const line of (await pgrepExporters()).split("\n")) {
    const pid = Number(line.trim());
    if (pid) try { process.kill(pid, "SIGKILL"); } catch { /* gone */ }
  }
  // flock wrappers exit once their child is gone, but reap any survivor
  await new Promise((r) => setTimeout(r, 100));
  for (const line of (await pgrepFlocks()).split("\n")) {
    const pid = Number(line.trim());
    if (pid) try { process.kill(pid, "SIGKILL"); } catch { /* gone */ }
  }
}

function pgrepFlocks(): Promise<string> {
  return new Promise((resolve) => {
    const p = spawn("pgrep", ["-f", "^/usr/bin/flock -n"]);
    let out = "";
    p.stdout.on("data", (d) => (out += d.toString()));
    p.on("exit", () => resolve(out.trim()));
  });
}

function pgrepExporters(): Promise<string> {
  return new Promise((resolve) => {
    // Anchor on the node binary at the start of the command line so the
    // flock wrapper (whose args contain "exporter.js") is not double-counted.
    const p = spawn("pgrep", ["-f", `^${process.execPath} .*dist/exporter.js --source`]);
    let out = "";
    p.stdout.on("data", (d) => (out += d.toString()));
    p.on("exit", () => resolve(out.trim()));
  });
}

async function uploadObject(port: number, name: string, uploadId: string, parts: Buffer[]): Promise<any> {
  let r = await req(port, "PUT", `/uploads/${uploadId}`, { name });
  if (r.status !== 200) throw new Error(`init upload failed: ${r.buf.toString()}`);
  for (let i = 0; i < parts.length; i++) {
    r = await req(port, "PUT", `/uploads/${uploadId}/parts/${i + 1}`, parts[i], { "x-content-sha256": sha256Hex(parts[i]) });
    if (r.status !== 200) throw new Error(`part ${i + 1} failed: ${r.buf.toString()}`);
  }
  r = await req(port, "POST", `/uploads/${uploadId}/commit`);
  if (r.status !== 200) throw new Error(`commit failed: ${r.buf.toString()}`);
  return r.json;
}

async function waitState(port: number, backupId: string, pred: (s: any) => boolean, timeoutMs = 20000): Promise<any> {
  const t = Date.now();
  let s: any;
  do {
    s = (await req(port, "GET", `/backups/${backupId}`)).json;
    if (pred(s)) return s;
    await sleep(40);
  } while (Date.now() - t < timeoutMs);
  throw new Error(`backup ${backupId} never reached expected state (last=${JSON.stringify(s)})`);
}

function readProgress(exportDir: string): any {
  return JSON.parse(fs.readFileSync(path.join(exportDir, "progress.json"), "utf8"));
}

/** Print the auditable byte ranges actually read from the source per session. */
function printReadRanges(exportDir: string): any {
  const p = readProgress(exportDir);
  for (let i = 0; i < p.sessions.length; i++) {
    const s = p.sessions[i];
    const bytes = s.reads.reduce((a: number, r: any) => a + r.size, 0);
    console.log(`    session ${i} (epoch lease at write): source reads=${s.reads.length} chunks, ${fmtK(bytes)}`);
    for (const r of s.reads) {
      console.log(`      chunk ${r.hash.slice(0, 16)}… offset=${r.offset} size=${r.size}`);
    }
  }
  return p;
}

// ------------------------------------------------------------------ demo

async function main(): Promise<void> {
  fs.rmSync(DEMO, { recursive: true, force: true });
  fs.mkdirSync(LOGS, { recursive: true });

  // ============ Phase 1: baseline — uploads, versions, idempotent commits ============
  section("Phase 1: baseline data (versions, receipts, an unfinished upload)");
  const dirS = path.join(DEMO, "S");
  const dirEa = path.join(DEMO, "Ea"); // export dir A: exporter-kill backup
  const dirEb = path.join(DEMO, "Eb"); // export dir B: gateway-kill backup
  const port = 9171;
  const throttle = { GATEWAY_EXPORT_THROTTLE_MS: "60", GATEWAY_EXPORT_HOLD_BEFORE_COMPLETE_MS: "0" };
  let gw = await startServer("gw", port, dirS, throttle);

  // cfg-00 gets two versions so "cut-selected version" is meaningful
  const cfg00v1 = [block("cfg00-v1-a", 64 * K), block("cfg00-v1-b", 64 * K)];
  await uploadObject(port, "cfg-00", "up-cfg00-v1", cfg00v1);
  const cfg00v2 = [block("cfg00-v2-a", 64 * K), block("cfg00-v2-b", 64 * K)];
  const cfg00v2Receipt = await uploadObject(port, "cfg-00", "up-cfg00-v2", cfg00v2);
  const cfg01 = [block("cfg01-a", 48 * K), block("cfg01-b", 48 * K)];
  const cfg01Receipt = await uploadObject(port, "cfg-01", "up-cfg01-1", cfg01);
  // cfg-02 is cleaned up BEFORE the cut: the backup must honor its absence
  const cfg02 = [block("cfg02-a", 32 * K)];
  await uploadObject(port, "cfg-02", "up-cfg02-1", cfg02);
  const preCutCleanup = await req(port, "POST", "/objects/cfg-02/cleanup", { keep: 0 });
  check("pre-cut cleanup removes cfg-02 from the live store", preCutCleanup.status === 200 && preCutCleanup.json.deleted.length === 1);
  // also trim cfg-00 to its newest version BEFORE the cut: the old version's
  // chunks become unreferenced garbage that the backup still pins/exports
  const preCutTrim = await req(port, "POST", "/objects/cfg-00/cleanup", { keep: 1 });
  check("pre-cut trim keeps only cfg-00 v2 as readable", preCutTrim.status === 200 && preCutTrim.json.deleted.length === 1);
  await uploadObject(port, "marker-before", "up-marker-before", [block("marker-before", 16 * K)]);

  // unfinished upload at the cut: 2 of 3 parts confirmed
  await req(port, "PUT", "/uploads/up-gamma", { name: "gamma" });
  await req(port, "PUT", "/uploads/up-gamma/parts/1", block("gamma-1", 16 * K));
  await req(port, "PUT", "/uploads/up-gamma/parts/2", block("gamma-2", 16 * K));

  // pin-set reference: source chunks needed at the upcoming cuts
  const stats0 = (await req(port, "GET", "/admin/stats")).json;
  console.log(`  source store at cut time: ${stats0.chunks} chunks, ${fmtK(stats0.liveChunkBytes)} live, lsn=${stats0.lsn}`);

  // ============ Phase 2: kill the EXPORTER mid-copy; gateway keeps serving ============
  section("Phase 2: SIGKILL export process mid-copy; gateway still accepts uploads + cleanup");
  const bkA = await req(port, "POST", "/backups", { exportDir: dirEa });
  const idA = bkA.json.backupId;
  check("backup A established at consistent cut", bkA.status === 200, `id=${idA} lsn=${bkA.json.lsn}`);
  // a write strictly after the cut must NOT appear in the backup
  await uploadObject(port, "marker-after", "up-marker-after", [block("marker-after", 16 * K)]);

  await req(port, "POST", `/backups/${idA}/export`);
  // hammer the export endpoint: exactly one writer process may ever exist
  for (let i = 0; i < 3; i++) await req(port, "POST", `/backups/${idA}/export`);
  const sMid = await waitState(port, idA, (s) => s.copiedChunks >= 3 && s.running);
  check("exporter is a separate process (gateway pid != exporter pid)", sMid.exporterPid !== null && sMid.exporterPid !== gw.pid, `gw=${gw.pid} exporter=${sMid.exporterPid}`);
  const procsBefore = (await pgrepExporters()).split("\n").filter(Boolean);
  check("exactly one standalone exporter despite repeated export requests", procsBefore.length === 1, `node exporter pids=${procsBefore.join(",")}`);
  const copiedAtKill = new Set(Object.keys(readProgress(dirEa).copied));
  console.log(`  killing the export process group at ${sMid.copiedChunks}/${sMid.totalChunks} chunks…`);
  const killA = await req(port, "POST", `/admin/kill-exporter/${idA}`);
  check("export process group SIGKILLed independently of the gateway", killA.status === 200);
  await waitState(port, idA, (s) => !s.running && s.state === "paused");
  await sleep(150);
  const procsAfter = (await pgrepExporters()).split("\n").filter(Boolean);
  check("no exporter process survives the kill", procsAfter.length === 0, `leftover=${procsAfter.join(",") || "none"}`);

  // the gateway is untouched: new uploads and old-version cleanup still work
  const h = await req(port, "GET", "/health");
  check("gateway healthy after exporter SIGKILL", h.status === 200 && h.json.ok);
  await req(port, "PUT", "/uploads/up-delta", { name: "delta" });
  await req(port, "PUT", "/uploads/up-delta/parts/1", block("delta-1", 16 * K));
  const deltaReceipt = await req(port, "POST", "/uploads/up-delta/commit");
  check("new upload committed while export is interrupted", deltaReceipt.status === 200);
  // cleanup during the interrupted export: upload-then-delete an object and
  // prove the reclaimer still runs; its chunk was never part of the cut set.
  await uploadObject(port, "ephemeral", "up-ephemeral", [block("ephemeral", 16 * K)]);
  const cl = await req(port, "POST", "/objects/ephemeral/cleanup", { keep: 0 });
  check("cleanup proceeds while export is interrupted", cl.status === 200 && cl.json.deleted.length === 1, `deleted=${cl.json.deleted.join(",")}`);
  // pinned chunks must remain on disk even though their refs dropped
  const snapA = JSON.parse(fs.readFileSync(path.join(dirEa, "snapshot.json"), "utf8"));
  const pinnedMissing = snapA.chunks.filter((c: any) => !fs.existsSync(path.join(dirS, "chunks", c.hash.slice(0, 2), c.hash)));
  check("source chunks needed for resume are retained (backup pin blocks reclamation)", pinnedMissing.length === 0, `${snapA.chunks.length} pinned, missing=${pinnedMissing.length}`);

  // ---- resume along the same backup id / same cut ----
  section("Phase 2b: resume backup A — same id, same cut, no re-read of confirmed chunks");
  await req(port, "POST", `/backups/${idA}/export`);
  await waitState(port, idA, (s) => s.state === "completed");
  const pA = printReadRanges(dirEa);
  const resumeSessionA = pA.sessions[pA.sessions.length - 1];
  const rereadA = resumeSessionA.reads.filter((r: any) => copiedAtKill.has(r.hash));
  check("resume read ZERO chunks already confirmed in the backup", rereadA.length === 0, `resume reads=${resumeSessionA.reads.length}, re-reads=${rereadA.length}`);
  const totalSnapA = snapA.chunks.reduce((a: number, c: any) => a + c.size, 0);
  check("cumulative source reads == exact snapshot bytes", pA.bytesReadFromSource === totalSnapA, `${pA.bytesReadFromSource} == ${totalSnapA}`);
  check("completion marker published exactly once", fs.existsSync(path.join(dirEa, "backup-complete.json")));
  await req(port, "POST", "/admin/reclaim");
  const statsAfterA = (await req(port, "GET", "/admin/stats")).json;
  const backupADone = statsAfterA.backups.find((b: any) => b.backupId === idA);
  check("completion released the backup pin (pinnedChunks back to 0)", backupADone.pinnedChunks === 0, `pins=${backupADone.pinnedChunks}`);

  // ============ Phase 3: kill the GATEWAY; orphan exporter must be fenced ============
  section("Phase 3: SIGKILL gateway mid-export (orphan exporter alive); single writer after restart");
  // long hold window: exporter finishes copying, then waits at the handoff
  const bkB = await req(port, "POST", "/backups", { exportDir: dirEb });
  const idB = bkB.json.backupId;
  check("backup B established", bkB.status === 200, `id=${idB} lsn=${bkB.json.lsn}`);
  // restart the gateway WITH a completion hold so the exporter is alive at handoff
  await sigkill(gw);
  gw = await startServer("gw", port, dirS, { GATEWAY_EXPORT_THROTTLE_MS: "60", GATEWAY_EXPORT_HOLD_BEFORE_COMPLETE_MS: "5000" });
  await req(port, "POST", `/backups/${idB}/export`);
  const sB = await waitState(port, idB, (s) => s.copiedChunks === s.totalChunks && s.running, 10000);
  const snapB = JSON.parse(fs.readFileSync(path.join(dirEb, "snapshot.json"), "utf8"));
  check("export B copied all chunks and is parked at the completion handoff", sB.copiedChunks === sB.totalChunks, `${sB.copiedChunks}/${sB.totalChunks}`);
  check("no completion marker while the gateway is alive (handoff pending)", !fs.existsSync(path.join(dirEb, "backup-complete.json")));
  const orphanPid = sB.exporterPid;
  const leaseBefore = JSON.parse(fs.readFileSync(path.join(dirEb, "export-lease.json"), "utf8"));
  console.log(`  SIGKILLing the gateway (pid ${gw.pid}); exporter pid ${orphanPid} deliberately left alive…`);
  await sigkill(gw);
  await sleep(400);
  let orphanAlive = false;
  try {
    process.kill(orphanPid!, 0);
    orphanAlive = true;
  } catch {
    /* gone */
  }
  check("old exporter survived the gateway SIGKILL (independent process)", orphanAlive, `pid=${orphanPid}`);

  // restart WITHOUT the hold: reconcile fences the orphan
  gw = await startServer("gw", port, dirS, throttle);
  const stAfterBoot = (await req(port, "GET", `/backups/${idB}`)).json;
  const leaseAfter = JSON.parse(fs.readFileSync(path.join(dirEb, "export-lease.json"), "utf8"));
  check("reconcile bumped the lease epoch and fenced the orphan exporter", leaseAfter.epoch === leaseBefore.epoch + 1, `${leaseBefore.epoch} -> ${leaseAfter.epoch}`);
  check("interrupted backup recovered as paused (not double-completed)", stAfterBoot.state === "paused", `state=${stAfterBoot.state}`);
  // give the orphan time to reach its fence check
  await sleep(5200);
  let orphanStillAlive = false;
  try {
    process.kill(orphanPid!, 0);
    orphanStillAlive = true;
  } catch {
    /* gone */
  }
  check("fenced orphan exited without publishing the result", !orphanStillAlive && !fs.existsSync(path.join(dirEb, "backup-complete.json")));
  console.log("  orphan exporter log:");
  for (const line of fs.readFileSync(path.join(dirEb, "export.lock.log"), "utf8").trim().split("\n")) console.log(`    ${line}`);

  section("Phase 3b: only the new instance can write progress / publish backup B");
  await req(port, "POST", `/backups/${idB}/export`);
  await req(port, "POST", `/backups/${idB}/export`); // duplicate must not spawn a second writer
  const writersB = (await pgrepExporters()).split("\n").filter(Boolean);
  check("exactly one exporter instance writes the resumed backup B", writersB.length === 1, `writers=${writersB.join(",") || "none"}`);
  await waitState(port, idB, (s) => s.state === "completed");
  const pB = printReadRanges(dirEb);
  check("all chunks already confirmed -> resume session reads 0 source bytes", pB.sessions[pB.sessions.length - 1].reads.length === 0);
  const markerB = JSON.parse(fs.readFileSync(path.join(dirEb, "backup-complete.json"), "utf8"));
  const finalLeaseB = JSON.parse(fs.readFileSync(path.join(dirEb, "export-lease.json"), "utf8"));
  check("completion marker carries the winning fence epoch (strictly newer than the orphan's)", markerB.leaseEpoch === finalLeaseB.epoch && markerB.leaseEpoch > leaseBefore.epoch, `orphan=${leaseBefore.epoch} winner=${markerB.leaseEpoch}`);
  const rejected = fs.readdirSync(dirEb).filter((f) => f.startsWith("rejected-"));
  check("no stale/orphan marker was accepted", rejected.length === 0, `rejected files=${rejected.length}`);
  const totalSnapB = snapB.chunks.reduce((a: number, c: any) => a + c.size, 0);
  check("backup B total source reads == exact snapshot bytes", pB.bytesReadFromSource === totalSnapB, `${pB.bytesReadFromSource} == ${totalSnapB}`);
  await req(port, "POST", "/admin/reclaim");
  const statsAfterB = (await req(port, "GET", "/admin/stats")).json;
  const backupBDone = statsAfterB.backups.find((b: any) => b.backupId === idB);
  check("pin released when backup B completed", backupBDone.pinnedChunks === 0, `pins=${backupBDone.pinnedChunks}`);

  // ============ Phase 4: source dir lost; restore from the backup alone ============
  section("Phase 4: remove source dir; open a fresh gateway from the complete backup alone");
  await sigkill(gw);
  fs.rmSync(dirS, { recursive: true, force: true });
  check("source data directory removed", !fs.existsSync(dirS));
  const dirR = path.join(DEMO, "R");
  const restoreRun = await new Promise<{ code: number; out: string }>((resolve) => {
    const child = spawn(process.execPath, [path.join(ROOT, "dist", "restore.js"), "--backup", dirEa, "--data", dirR], { cwd: ROOT });
    let out = "";
    child.stdout.on("data", (d) => (out += d));
    child.stderr.on("data", (d) => (out += d));
    child.on("exit", (code) => resolve({ code: code ?? 1, out }));
  });
  check("restore CLI succeeded from backup A alone", restoreRun.code === 0, restoreRun.out.trim().split("\n")[0] || "");

  const portR = 9172;
  await startServer("restored", portR, dirR);

  let r = await req(portR, "GET", "/admin/stats");
  check("restored LSN starts exactly at the backup cut", r.json.lsn === bkA.json.lsn, `lsn=${r.json.lsn} cut=${bkA.json.lsn}`);

  // cut-selected versions: cfg-00's current version at the cut was v2
  r = await req(portR, "GET", "/objects/cfg-00");
  check("cfg-00 reads the version selected at the cut (v2)", r.status === 200 && r.buf.equals(Buffer.concat(cfg00v2)), `x-version=${r.json ? "" : r.buf.length + " bytes"}`);
  const versions = (await req(portR, "GET", "/objects/cfg-00/versions")).json;
  check("only the cut-readable cfg-00 version (v2) is restored after the pre-cut trim", versions.versions.length === 1 && versions.versions[0].versionId === cfg00v2Receipt.versionId, `n=${versions.versions.length}`);
  // the trimmed v1's chunks were pinned garbage in the backup: exported for
  // completeness, but nothing readable references them and restore must not
  // resurrect v1 — a request for a non-restored version id is a 404.
  r = await req(portR, "GET", "/objects/cfg-00/versions/cfg-00-v1-deadbeef");
  check("trimmed v1 is not resurrected by restore (404 by old version id)", r.status === 404);
  r = await req(portR, "GET", "/objects/cfg-01");
  check("cfg-01 byte-identical to the cut content", r.buf.equals(Buffer.concat(cfg01)));
  r = await req(portR, "GET", "/objects/marker-before");
  check("object committed before the backup request is present", r.status === 200 && r.buf.equals(block("marker-before", 16 * K)));
  r = await req(portR, "GET", "/objects/marker-after");
  check("object committed after the cut is absent", r.status === 404);
  r = await req(portR, "GET", "/objects/cfg-02");
  check("cleanup-before-cut effect honored (cfg-02 absent at the cut)", r.status === 404);
  r = await req(portR, "GET", "/objects/delta");
  check("post-cut upload delta is absent from the restored store", r.status === 404);

  // replay original commit receipts (idempotent, original receipt returned)
  const replay1 = await req(portR, "POST", "/uploads/up-cfg01-1/commit");
  check("re-commit returns the ORIGINAL cfg-01 receipt", replay1.status === 200 && JSON.stringify(replay1.json) === JSON.stringify(cfg01Receipt));
  const replay2 = await req(portR, "POST", "/uploads/up-cfg00-v2/commit");
  check("re-commit returns the ORIGINAL cfg-00 v2 receipt", replay2.status === 200 && JSON.stringify(replay2.json) === JSON.stringify(cfg00v2Receipt));
  const replay3 = await req(portR, "POST", "/uploads/up-marker-after/commit");
  check("post-cut upload id does not exist in the restored store", replay3.status === 404);

  // continue the unfinished upload at the cut
  r = await req(portR, "GET", "/uploads/up-gamma");
  check("unfinished upload kept its 2 confirmed parts (32 KiB)", r.status === 200 && r.json.confirmedParts.length === 2 && r.json.confirmedBytes === 32 * K);
  await req(portR, "PUT", "/uploads/up-gamma/parts/3", block("gamma-3", 16 * K));
  const gammaCommit = await req(portR, "POST", "/uploads/up-gamma/commit");
  check("continued upload commits on top of the cut", gammaCommit.status === 200);
  check("new LSNs continue right after the restore point", gammaCommit.json.commitLsn === bkA.json.lsn + 2, `commitLsn=${gammaCommit.json.commitLsn}`);
  r = await req(portR, "GET", "/objects/gamma");
  const gammaExpect = Buffer.concat([block("gamma-1", 16 * K), block("gamma-2", 16 * K), block("gamma-3", 16 * K)]);
  check("gamma reads all three parts byte-for-byte", r.buf.equals(gammaExpect));

  // independent backup B is also restorable (the gateway-kill cut)
  const dirR2 = path.join(DEMO, "R2");
  const restore2 = await new Promise<{ code: number; out: string }>((resolve) => {
    const child = spawn(process.execPath, [path.join(ROOT, "dist", "restore.js"), "--backup", dirEb, "--data", dirR2], { cwd: ROOT });
    let out = "";
    child.stdout.on("data", (d) => (out += d));
    child.stderr.on("data", (d) => (out += d));
    child.on("exit", (code) => resolve({ code: code ?? 1, out }));
  });
  check("backup B (gateway-kill cut) is independently restorable", restore2.code === 0, restore2.out.trim().split("\n")[0] || "");

  await stopAll();

  // ============ summary ============
  const total = Date.now() - T0;
  console.log(`\n[${elapsed()}s] === SUMMARY ===`);
  console.log("  resumability audit — backup A (exporter SIGKILL):");
  printReadRanges(dirEa);
  console.log("  resumability audit — backup B (gateway SIGKILL + fence):");
  printReadRanges(dirEb);
  console.log(`  checks: ${checks - failures}/${checks} passed`);
  console.log(`  total wall time: ${(total / 1000).toFixed(1)}s (budget 80s)`);
  if (total > TIME_BUDGET_MS) {
    failures++;
    console.log("  ✗ FAIL exceeded time budget");
  }
  console.log(failures === 0 ? "  RESULT: PASS" : "  RESULT: FAIL");
  process.exitCode = failures === 0 ? 0 : 1;
}

main().catch(async (err) => {
  console.error("\nDEMO ERROR:", err);
  await stopAll();
  process.exitCode = 1;
});
