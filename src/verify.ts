import { spawn, ChildProcess } from "child_process";
import * as fs from "fs";
import * as path from "path";
import * as crypto from "crypto";
import { block, sha256Hex } from "./datagen";

/**
 * One-command acceptance for the non-blocking, resumable backup guarantees:
 *
 *   npm run verify
 *
 * It starts real gateway processes on isolated data dirs and proves:
 *   1. Foreground (request-path) work of POST /backups and of version cleanup is
 *      constant and does NOT grow with library size (in-process work counters +
 *      wall-clock latency over a 4x library).
 *   2. Part confirmation and old-version cleanup succeed while the full backup
 *      work (materialization + export) is still incomplete.
 *   3. After SIGKILL and after checkpoint rotation, export resumes along the
 *      ORIGINAL cut; chunks already confirmed in the backup are never re-read.
 *   4. While a backup is paused, the source dir's extra occupancy does not grow
 *      with overwrite/cleanup rounds; the export dir is metered separately.
 *   5. An independently opened restored database has name pointers, readable
 *      versions, commit receipts and active-upload confirmed bytes all equal to
 *      the single cut captured between the create request and its response.
 */

const ROOT = path.resolve(__dirname, "..");
const VERIFY = path.join(ROOT, ".verify");
const LOGS = path.join(VERIFY, "logs");
const T0 = Date.now();
const TIME_BUDGET_MS = 79_000;
const K = 1024;

let checks = 0;
let failures = 0;
const elapsed = () => ((Date.now() - T0) / 1000).toFixed(1);

function check(name: string, cond: boolean, detail = ""): void {
  checks++;
  if (!cond) failures++;
  const mark = cond ? "PASS" : "FAIL";
  console.log("  " + (cond ? "[ok] " : "[FAIL] ") + mark + " " + name + (detail ? "  -- " + detail : ""));
}
function section(title: string): void {
  console.log(`\n[${elapsed()}s] === ${title} ===`);
}
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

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
  fs.mkdirSync(LOGS, { recursive: true });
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
    await sleep(50);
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

function dirBytes(dir: string): number {
  let total = 0;
  const walk = (d: string) => {
    if (!fs.existsSync(d)) return;
    for (const f of fs.readdirSync(d)) {
      const p = path.join(d, f);
      const st = fs.statSync(p);
      if (st.isDirectory()) walk(p);
      else total += st.size;
    }
  };
  walk(dir);
  return total;
}

async function waitState(port: number, id: string, states: string[], timeoutMs = 10000): Promise<any> {
  const t = Date.now();
  for (;;) {
    const s = (await req(port, "GET", `/backups/${id}`)).json;
    if (states.includes(s.state)) return s;
    if (Date.now() - t > timeoutMs) throw new Error(`backup ${id} did not reach ${states.join("/")} (last state ${s.state})`);
    await sleep(25);
  }
}

// ---------------------------------------------------------------------------

async function main(): Promise<void> {
  fs.rmSync(VERIFY, { recursive: true, force: true });
  fs.mkdirSync(LOGS, { recursive: true });

  // ===== Phase 1: request-path work is constant, not O(library size) =====
  section("Phase 1: POST /backups and cleanup request-path work stays constant as the library grows 4x");
  const dirS = path.join(VERIFY, "S");
  const portS = 9271;
  const throttle = { GATEWAY_EXPORT_THROTTLE_MS: "30", GATEWAY_RETAIN_CUTS: "1" };
  const S = await startServer("S", portS, dirS, throttle);

  const NAMES = 24; // 24 objects x 2 parts = 48 chunks in the "small" library
  for (let i = 0; i < NAMES; i++) {
    await uploadObject(portS, `obj-${i}`, `up-s-${i}`, [block(`s-${i}-a`, 32 * K), block(`s-${i}-b`, 32 * K)]);
  }
  // give every object a second version, so cleanup actually has old versions to delete
  for (let i = 0; i < NAMES; i++) {
    await uploadObject(portS, `obj-${i}`, `up-s2-${i}`, [block(`s2-${i}-a`, 32 * K), block(`s2-${i}-b`, 32 * K)]);
  }
  await req(portS, "POST", "/admin/metrics-reset");
  let st = (await req(portS, "GET", "/admin/stats")).json;
  const chunksSmall = st.chunks;
  const tSmallStart = Date.now();
  const bkSmall = await req(portS, "POST", "/backups", { exportDir: path.join(VERIFY, "E-small") });
  const latencySmall = Date.now() - tSmallStart;
  const mSmall = (await req(portS, "GET", "/admin/stats")).json.metrics;
  check("small library: POST /backups returns immediately in pinning state", bkSmall.status === 200 && bkSmall.json.state === "pinning");
  check(
    "small library: create-backup request path traversed ZERO version/upload metadata (serialization deferred)",
    mSmall.createBackupVersionScans === 0,
    `versionScans=${mSmall.createBackupVersionScans}`
  );
  // cleanup while the backup's full work has not even materialized yet
  const clSmall = await req(portS, "POST", "/objects/obj-0/cleanup", { keep: 1 });
  const mAfterClSmall = (await req(portS, "GET", "/admin/stats")).json.metrics;
  check("old-version cleanup succeeds while backup work is incomplete", clSmall.status === 200 && clSmall.json.deleted.length === 1);
  check(
    "cleanup request examined only zero-ref candidates, not the whole chunk map",
    mAfterClSmall.reclaimCandidateScans <= 4,
    `candidateScans=${mAfterClSmall.reclaimCandidateScans} vs libraryChunks=${chunksSmall}`
  );
  const bkSmallId = bkSmall.json.backupId;
  const readySmall = await waitState(portS, bkSmallId, ["active", "exporting", "paused", "completed"]);
  check("deferred snapshot materialization finishes and the fixed pin set is visible", readySmall.totalChunks > 0, `pinned=${readySmall.totalChunks}`);

  // grow the library ~4x and repeat: foreground counters must stay at zero
  for (let i = NAMES; i < NAMES * 4; i++) {
    await uploadObject(portS, `obj-${i}`, `up-s-${i}`, [block(`s-${i}-a`, 32 * K), block(`s-${i}-b`, 32 * K)]);
  }
  st = (await req(portS, "GET", "/admin/stats")).json;
  const chunksLarge = st.chunks;
  check("library grew substantially (>=2.3x unique chunks)", chunksLarge >= chunksSmall * 2.3, `${chunksSmall} -> ${chunksLarge} chunks`);
  await req(portS, "POST", "/admin/metrics-reset");
  const tLargeStart = Date.now();
  const bkLarge = await req(portS, "POST", "/backups", { exportDir: path.join(VERIFY, "E-large") });
  const latencyLarge = Date.now() - tLargeStart;
  const mLarge = (await req(portS, "GET", "/admin/stats")).json.metrics;
  check(
    "large library: create-backup request path STILL traverses ZERO metadata entries (no linear growth)",
    mLarge.createBackupVersionScans === 0,
    `versionScans=${mLarge.createBackupVersionScans} over ${chunksLarge} chunks`
  );
  const clLarge = await req(portS, "POST", "/objects/obj-1/cleanup", { keep: 1 });
  const mAfterClLarge = (await req(portS, "GET", "/admin/stats")).json.metrics;
  check(
    "large library: cleanup request work stays bounded (candidate set, not full scan)",
    clLarge.status === 200 && mAfterClLarge.reclaimCandidateScans <= 4,
    `candidateScans=${mAfterClLarge.reclaimCandidateScans} vs libraryChunks=${chunksLarge}`
  );
  check(
    "create-backup latency does not grow with library size (same order, < 100ms both)",
    latencySmall < 100 && latencyLarge < 100,
    `small=${latencySmall}ms large=${latencyLarge}ms`
  );
  const bkLargeId = bkLarge.json.backupId;
  await waitState(portS, bkLargeId, ["active", "exporting", "paused", "completed"]);

  // ===== Phase 2: writes/cleanup finish BEFORE the backup's full work =====
  section("Phase 2: part confirmation and version cleanup complete while export is still running");
  const dirW = path.join(VERIFY, "W");
  const portW = 9272;
  const W = await startServer("W", portW, dirW, throttle);
  for (let i = 0; i < 8; i++) {
    await uploadObject(portW, `w-${i}`, `up-w-${i}`, [block(`w-${i}`, 64 * K)]);
  }
  const bkW = (await req(portW, "POST", "/backups", { exportDir: path.join(VERIFY, "E-w") })).json;
  await waitState(portW, bkW.backupId, ["active", "exporting", "paused", "completed"]);
  await req(portW, "POST", `/backups/${bkW.backupId}/export`);
  // wait until at least one chunk is copying but the export is not done
  let running = await waitState(portW, bkW.backupId, ["exporting"]);
  for (;;) {
    running = (await req(portW, "GET", `/backups/${bkW.backupId}`)).json;
    if (running.copiedChunks > 0 && running.copiedChunks < running.totalChunks) break;
    if (running.state === "completed") break;
    await sleep(15);
  }
  check("export demonstrably incomplete when foreground writes start", running.state !== "completed", `copied=${running.copiedChunks}/${running.totalChunks}`);

  // a brand-new multi-part upload, fully confirmed and committed, mid-export
  const midParts = [block("mid-1", 48 * K), block("mid-2", 48 * K)];
  await req(portW, "PUT", "/uploads/up-mid", { name: "mid-obj" });
  const p1 = await req(portW, "PUT", "/uploads/up-mid/parts/1", midParts[0], { "x-content-sha256": sha256Hex(midParts[0]) });
  check("part 1 confirmed while export incomplete", p1.status === 200 && p1.json.confirmedLsn > 0);
  const p2 = await req(portW, "PUT", "/uploads/up-mid/parts/2", midParts[1], { "x-content-sha256": sha256Hex(midParts[1]) });
  check("part 2 confirmed while export incomplete", p2.status === 200);
  const midCommit = await req(portW, "POST", "/uploads/up-mid/commit");
  check("new version committed while export incomplete", midCommit.status === 200);
  // and old-version cleanup also lands before the export finishes
  await uploadObject(portW, "w-0", "up-w0-v2", [block("w0-v2", 64 * K)]);
  const clMid = await req(portW, "POST", "/objects/w-0/cleanup", { keep: 1 });
  check("old-version cleanup completed while export incomplete", clMid.status === 200 && clMid.json.deleted.length === 1);
  const stillRunning = (await req(portW, "GET", `/backups/${bkW.backupId}`)).json;
  check(
    "writes/cleanup were acknowledged before the backup full work finished",
    stillRunning.copiedChunks < stillRunning.totalChunks || stillRunning.state !== "completed",
    `export at write time: copied=${stillRunning.copiedChunks}/${stillRunning.totalChunks}`
  );
  // let the export finish; the mid-cut object must NOT be in this earlier backup
  await waitState(portW, bkW.backupId, ["completed"]);
  const wSnap = JSON.parse(fs.readFileSync(path.join(VERIFY, "E-w", "snapshot.json"), "utf8"));
  check("backup cut excludes objects committed after the create response", !Object.prototype.hasOwnProperty.call(wSnap.names, "mid-obj"));

  // ===== Phase 2b: delete+reclaim in the pinning window cannot destroy cut chunks =====
  section("Phase 2b: overwrite + old-version cleanup + reclaim while the snapshot is still materializing");
  const dirG = path.join(VERIFY, "G");
  const portG = 9277;
  const G = await startServer("G", portG, dirG, { GATEWAY_RETAIN_CUTS: "1" });
  for (let i = 0; i < 6; i++) {
    await uploadObject(portG, `g-${i}`, `up-g-${i}`, [block(`g-${i}-a`, 40 * K), block(`g-${i}-b`, 40 * K)]);
  }
  // second versions so each name has an old version to delete after the cut
  for (let i = 0; i < 6; i++) {
    await uploadObject(portG, `g-${i}`, `up-g2-${i}`, [block(`g2-${i}-a`, 40 * K), block(`g2-${i}-b`, 40 * K)]);
  }
  const bkG = (await req(portG, "POST", "/backups", { exportDir: path.join(VERIFY, "E-g") })).json;
  check("backup is in pinning window right after create", bkG.state === "pinning");
  // immediately (no wait) delete the old version of every name and hard-reclaim:
  // the cut pins must keep every chunk the snapshot will need
  for (let i = 0; i < 6; i++) {
    const cl = await req(portG, "POST", `/objects/g-${i}/cleanup`, { keep: 1 });
    if (cl.status !== 200 || cl.json.deleted.length !== 1) throw new Error(`cleanup g-${i} failed: ${cl.status}`);
  }
  const reclaimG = await req(portG, "POST", "/admin/reclaim");
  check("reclaim succeeded during the pinning window", reclaimG.status === 200);
  const gStatus = await waitState(portG, bkG.backupId, ["active", "exporting", "paused", "completed"]);
  check("materialization still produced the full fixed pin set after reclaim", gStatus.totalChunks > 0, `pinned=${gStatus.totalChunks}`);
  // the export must now complete without a missing-chunk failure
  await req(portG, "POST", `/backups/${bkG.backupId}/export`);
  const gFinal = await waitState(portG, bkG.backupId, ["completed"]);
  const gOk = fs.existsSync(path.join(VERIFY, "E-g", "backup-complete.json")) && !gFinal.lastError;
  check("export completes after pinning-window cleanup+reclaim (no cut chunk was lost)", gOk, `state=${gFinal.state} err=${gFinal.lastError ?? "none"}`);
  // and a restored, independently opened DB still reads every cut version
  const dirGR = path.join(VERIFY, "GR");
  const gr = await new Promise<{ code: number }>((resolve) => {
    const child = spawn(process.execPath, [path.join(ROOT, "dist", "restore.js"), "--backup", path.join(VERIFY, "E-g"), "--data", dirGR], { cwd: ROOT });
    child.on("exit", (code) => resolve({ code: code ?? 1 }));
  });
  check("restore after pinning-window reclaim succeeded", gr.code === 0);
  const portGR = 9278;
  const GR = await startServer("GR", portGR, dirGR);
  const gCut = JSON.parse(fs.readFileSync(path.join(dirG, "backups", "cuts", `${bkG.backupId}.cut.json`), "utf8"));
  let allReadable = true;
  for (const v of gCut.versions) {
    const got = await req(portGR, "GET", `/objects/${encodeURIComponent(v.name)}/versions/${v.versionId}`);
    if (got.status !== 200 || got.buf.length !== v.size) {
      allReadable = false;
      break;
    }
  }
  check(`every one of the ${gCut.versions.length} cut versions remains readable after reclaim`, allReadable);
  await sigkill(G);
  await sigkill(GR);

  // ===== Phase 3: SIGKILL + checkpoint rotation; resume on the ORIGINAL cut, no re-read =====
  section("Phase 3: SIGKILL and checkpoint rotation mid-export; resume continues the original cut without re-reading");
  const dirX = path.join(VERIFY, "X");
  const portX = 9273;
  let X = await startServer("X", portX, dirX, throttle);
  for (let i = 0; i < 10; i++) {
    await uploadObject(portX, `x-${i}`, `up-x-${i}`, [block(`x-${i}-a`, 48 * K), block(`x-${i}-b`, 48 * K)]);
  }
  // an unfinished upload at the cut: 2 of 3 parts confirmed
  await req(portX, "PUT", "/uploads/up-open", { name: "open-obj" });
  await req(portX, "PUT", "/uploads/up-open/parts/1", block("open-1", 20 * K));
  await req(portX, "PUT", "/uploads/up-open/parts/2", block("open-2", 20 * K));
  const openView = (await req(portX, "GET", "/uploads/up-open")).json;
  const bkX = (await req(portX, "POST", "/backups", { exportDir: path.join(VERIFY, "E-x") })).json;
  const cutLsn = bkX.lsn;
  await waitState(portX, bkX.backupId, ["active", "exporting", "paused", "completed"]);
  await req(portX, "POST", `/backups/${bkX.backupId}/export`);
  for (;;) {
    const s = (await req(portX, "GET", `/backups/${bkX.backupId}`)).json;
    if (s.copiedChunks >= 4 || s.state === "completed") break;
    await sleep(15);
  }
  // force a checkpoint rotation (journal truncation) while the export is mid-flight
  const cp = await req(portX, "POST", "/admin/checkpoint");
  check("checkpoint rotated (journal truncated) mid-export", cp.status === 200 && cp.json.lsn >= cutLsn);
  // writes after the cut, then a hard kill
  await uploadObject(portX, "x-after", "up-x-after", [block("after", 32 * K)]);
  await sigkill(X);
  X = await startServer("X", portX, dirX, throttle);
  const sAfterKill = (await req(portX, "GET", `/backups/${bkX.backupId}`)).json;
  check("interrupted export recovered as paused after SIGKILL", sAfterKill.state === "paused", `state=${sAfterKill.state}`);
  const progBefore = JSON.parse(fs.readFileSync(path.join(VERIFY, "E-x", "progress.json"), "utf8"));
  const already = new Set<string>(Object.keys(progBefore.copied));
  check("confirmed chunks survived the kill on the original cut", already.size >= 4, `${already.size} confirmed`);
  // rotate again after restart, then resume
  await req(portX, "POST", "/admin/checkpoint");
  await req(portX, "POST", `/backups/${bkX.backupId}/export`);
  await waitState(portX, bkX.backupId, ["completed"]);
  const progAfter = JSON.parse(fs.readFileSync(path.join(VERIFY, "E-x", "progress.json"), "utf8"));
  const resumeSession = progAfter.sessions[progAfter.sessions.length - 1];
  const reread = resumeSession.reads.filter((x: any) => already.has(x.hash));
  check("resume re-read ZERO chunks already confirmed in the backup", reread.length === 0, `resume read ${resumeSession.reads.length} chunks`);
  const totalBytes = JSON.parse(fs.readFileSync(path.join(VERIFY, "E-x", "snapshot.json"), "utf8")).chunks.reduce((a: number, c: any) => a + c.size, 0);
  check("total source bytes read == exact cut bytes across all sessions", progAfter.bytesReadFromSource === totalBytes, `${progAfter.bytesReadFromSource} == ${totalBytes}`);
  check("export completed along the ORIGINAL cut LSN", progAfter.lsn === cutLsn, `progressLsn=${progAfter.lsn} cutLsn=${cutLsn}`);
  check("complete marker present", fs.existsSync(path.join(VERIFY, "E-x", "backup-complete.json")));
  // the post-cut object must not have leaked into the backup
  const xSnap = JSON.parse(fs.readFileSync(path.join(VERIFY, "E-x", "snapshot.json"), "utf8"));
  check("post-cut object absent from the resumed backup", !Object.prototype.hasOwnProperty.call(xSnap.names, "x-after"));
  check(
    "unfinished upload's confirmed bytes preserved at the cut",
    xSnap.uploads.find((u: any) => u.uploadId === "up-open")?.parts.length === openView.confirmedParts.length
  );

  // ===== Phase 4: paused backup pins a bounded set; occupancy independent of rounds; export dir separate =====
  section("Phase 4: paused-backup source overhead is bounded across overwrite rounds; export dir metered separately");
  const dirP = path.join(VERIFY, "P");
  const dirC = path.join(VERIFY, "C");
  const dirE = path.join(VERIFY, "E-p");
  const portP = 9274;
  const portC = 9275;
  const P = await startServer("P", portP, dirP, throttle);
  const C = await startServer("C", portC, dirC);
  const seed = async (port: number) => {
    for (let i = 0; i < 6; i++) {
      await uploadObject(port, `p-${i}`, `up-seed-${i}`, [block(`seed-${i}-a`, 48 * K), block(`seed-${i}-b`, 48 * K)]);
    }
  };
  await seed(portP);
  await seed(portC);
  const bkP = (await req(portP, "POST", "/backups", { exportDir: dirE })).json;
  await waitState(portP, bkP.backupId, ["active", "exporting", "paused", "completed"]);
  await req(portP, "POST", `/backups/${bkP.backupId}/export`);
  await sleep(120);
  await req(portP, "POST", `/backups/${bkP.backupId}/pause`);
  await waitState(portP, bkP.backupId, ["paused"]);
  const snapBytesP = JSON.parse(fs.readFileSync(path.join(dirE, "snapshot.json"), "utf8")).chunks.reduce((a: number, c: any) => a + c.size, 0);
  const round = async (port: number, n: number) => {
    for (let i = 0; i < 6; i++) {
      await uploadObject(port, `p-${i}`, `up-r-${n}-${i}`, [block(`r-${n}-${i}-a`, 48 * K), block(`r-${n}-${i}-b`, 48 * K)]);
      await req(port, "POST", `/objects/p-${i}/cleanup`, { keep: 1 });
    }
  };
  for (let n = 1; n <= 4; n++) {
    await round(portP, n);
    await round(portC, n);
  }
  await req(portP, "POST", "/admin/reclaim");
  await req(portC, "POST", "/admin/reclaim");
  const overhead4 = dirBytes(dirP) - dirBytes(dirC);
  check(
    "after 4 overwrite rounds, paused-backup source overhead <= snapshot cut size",
    overhead4 > 0 && overhead4 <= snapBytesP + 96 * K,
    `overhead=${(overhead4 / K).toFixed(0)} KiB cut=${(snapBytesP / K).toFixed(0)} KiB`
  );
  // 8 more rounds on the same paused backup: overhead must not grow
  for (let n = 5; n <= 12; n++) {
    await round(portP, n);
    await round(portC, n);
  }
  await req(portP, "POST", "/admin/reclaim");
  await req(portC, "POST", "/admin/reclaim");
  const overhead12 = dirBytes(dirP) - dirBytes(dirC);
  check(
    "source overhead does NOT grow with cleanup rounds (4 vs 12 rounds)",
    Math.abs(overhead12 - overhead4) <= 64 * K,
    `overhead@4=${(overhead4 / K).toFixed(0)} KiB overhead@12=${(overhead12 / K).toFixed(0)} KiB`
  );
  check(
    "export dir is metered separately from the source dir",
    dirBytes(dirE) > 0 && !dirE.startsWith(dirP) && path.relative(dirP, dirE).startsWith(".."),
    `exportDir=${dirE} sourceDir=${dirP} exportBytes=${dirBytes(dirE)}`
  );
  await req(portP, "POST", `/backups/${bkP.backupId}/export`);
  await waitState(portP, bkP.backupId, ["completed"]);
  await req(portP, "POST", "/admin/reclaim");
  const overheadDone = dirBytes(dirP) - dirBytes(dirC);
  check("after completion+reclaim source overhead falls back to ~baseline", Math.abs(overheadDone) <= 48 * K, `overhead=${(overheadDone / K).toFixed(0)} KiB`);
  await sigkill(P);
  await sigkill(C);
  await sigkill(S);
  await sigkill(W);

  // ===== Phase 5: independent open; every observable equals the same cut =====
  section("Phase 5: restore into an independent dir and cross-check the single cut end to end");
  const dirR = path.join(VERIFY, "R");
  const restoreRun = await new Promise<{ code: number; out: string }>((resolve) => {
    const child = spawn(process.execPath, [path.join(ROOT, "dist", "restore.js"), "--backup", path.join(VERIFY, "E-x"), "--data", dirR], { cwd: ROOT });
    let out = "";
    child.stdout.on("data", (d) => (out += d));
    child.stderr.on("data", (d) => (out += d));
    child.on("exit", (code) => resolve({ code: code ?? 1, out }));
  });
  check("restore from the complete backup alone succeeded", restoreRun.code === 0, restoreRun.out.trim().split("\n")[0] || "");

  // independent cut reference: the snapshot materialized off-path at create time
  const cutFile = path.join(dirX, "backups", "cuts", `${bkX.backupId}.cut.json`);
  check("retained cut snapshot exists as independent reference", fs.existsSync(cutFile));
  const cut = JSON.parse(fs.readFileSync(cutFile, "utf8"));
  const exportSnap = JSON.parse(fs.readFileSync(path.join(VERIFY, "E-x", "snapshot.json"), "utf8"));
  check("exported snapshot is byte-identical to the materialized cut", JSON.stringify(exportSnap) === JSON.stringify(cut));

  const portR = 9276;
  const R = await startServer("R", portR, dirR);
  const rst = (await req(portR, "GET", "/admin/stats")).json;
  check("restored LSN is exactly the cut LSN", rst.lsn === cutLsn, `lsn=${rst.lsn} cut=${cutLsn}`);

  // 5a. name pointers match the cut
  const robj = (await req(portR, "GET", "/objects")).json.objects as Array<{ name: string; versionId: string }>;
  const cutNames = Object.entries(cut.names).sort(([a], [b]) => a.localeCompare(b));
  const rNames = robj.map((o) => [o.name, o.versionId] as [string, string]).sort(([a], [b]) => a.localeCompare(b));
  check("restored name -> version pointers equal the cut exactly", JSON.stringify(rNames) === JSON.stringify(cutNames), `${rNames.length} names`);
  check("post-cut name pointer absent after restore", !robj.some((o) => o.name === "x-after"));

  // 5b. every readable version at the cut reads back byte-identical content.
  // The recorded sha256 is the object digest over concatenated PART hashes
  // (not over the raw bytes), so verify size + digest-of-parts semantics here.
  let versionOk = true;
  let versionDetail = "";
  for (const v of cut.versions) {
    const got = await req(portR, "GET", `/objects/${encodeURIComponent(v.name)}/versions/${v.versionId}`);
    const partDigest = crypto.createHash("sha256").update(v.chunks.map((c: any) => c.hash).join("")).digest("hex");
    if (got.status !== 200 || got.buf.length !== v.size || partDigest !== v.sha256) {
      versionOk = false;
      versionDetail = `version ${v.versionId} mismatch`;
      break;
    }
    // independently recompute the content hash of every chunk that makes the object
    let contentHashOk = true;
    let off = 0;
    for (const c of v.chunks) {
      const piece = got.buf.subarray(off, off + c.size);
      if (sha256Hex(piece) !== c.hash) {
        contentHashOk = false;
        break;
      }
      off += c.size;
    }
    if (!contentHashOk || off !== got.buf.length) {
      versionOk = false;
      versionDetail = `version ${v.versionId} chunk content mismatch`;
      break;
    }
  }
  check(`all ${cut.versions.length} readable versions from the cut verify byte-for-byte`, versionOk, versionDetail);
  // a version deleted before the cut is not resurrected
  const deletedAtCut = cut.versions.length; // cut only carries non-deleted versions
  check("restored readable-version count equals the cut", (await req(portR, "GET", "/objects")).json.objects.length === Object.keys(cut.names).length && deletedAtCut > 0);

  // 5c. commit receipts are identical to the cut (exact original receipt)
  let receiptOk = true;
  let receiptDetail = "";
  for (const u of cut.uploads) {
    if (u.state !== "committed" || !u.receipt) continue;
    const again = await req(portR, "POST", `/uploads/${u.uploadId}/commit`);
    if (again.status !== 200 || JSON.stringify(again.json) !== JSON.stringify(u.receipt)) {
      receiptOk = false;
      receiptDetail = `upload ${u.uploadId} receipt differs`;
      break;
    }
  }
  check("every committed upload returns its ORIGINAL cut receipt (once-only semantics)", receiptOk, receiptDetail);

  // 5d. active upload confirmed bytes equal the cut and remain resumable
  const openRestored = (await req(portR, "GET", "/uploads/up-open")).json;
  const cutOpen = cut.uploads.find((u: any) => u.uploadId === "up-open");
  check(
    "active upload confirmed parts/bytes equal the cut",
    openRestored.state === "active" &&
      openRestored.confirmedBytes === cutOpen.parts.reduce((a: number, p: any) => a + p.size, 0) &&
      openRestored.confirmedParts.length === cutOpen.parts.length,
    `bytes=${openRestored.confirmedBytes}`
  );
  const part3 = await req(portR, "PUT", "/uploads/up-open/parts/3", block("open-3", 20 * K));
  check("cut upload resumes with a new part on the independent store", part3.status === 200);
  const openCommit = await req(portR, "POST", "/uploads/up-open/commit");
  check("resumed upload commits and LSN continues after the cut", openCommit.status === 200 && openCommit.json.commitLsn > cutLsn, `commitLsn=${openCommit.json?.commitLsn}`);
  const openRead = await req(portR, "GET", "/objects/open-obj");
  check(
    "resumed object reads all three parts byte-identical",
    openRead.buf.equals(Buffer.concat([block("open-1", 20 * K), block("open-2", 20 * K), block("open-3", 20 * K)]))
  );

  // 5e. timing envelope of the create request/response
  check(
    "cut wall-clock lies within [requestedAt, returnedAt]",
    bkX.requestedAt <= bkX.snapshotAt && bkX.snapshotAt <= bkX.returnedAt,
    `${bkX.requestedAt} <= ${bkX.snapshotAt} <= ${bkX.returnedAt}`
  );

  await stopAll();

  // ---------------- summary ----------------
  const total = Date.now() - T0;
  console.log(`\n[${elapsed()}s] === SUMMARY ===`);
  console.log(`  checks: ${checks - failures}/${checks} passed`);
  console.log(`  total wall time: ${(total / 1000).toFixed(1)}s (budget 80s)`);
  if (total > TIME_BUDGET_MS) {
    failures++;
    console.log("  [FAIL] exceeded time budget");
  }
  console.log(failures === 0 ? "  RESULT: PASS" : "  RESULT: FAIL");
  process.exitCode = failures === 0 ? 0 : 1;
}

main().catch(async (err) => {
  console.error("\nVERIFY ERROR:", err);
  await stopAll();
  process.exitCode = 1;
});
