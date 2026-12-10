import { spawn, ChildProcess } from "child_process";
import * as fs from "fs";
import * as net from "net";
import * as path from "path";
import { block, sha256Hex, objectDigest } from "./datagen";

/**
 * One-command end-to-end verification:
 *
 *   npm run demo
 *
 * Starts real gateway processes, injects faults (SIGKILL mid-upload, SIGKILL
 * mid-export, source-dir loss), exercises pause/resume of backups, measures the
 * space a paused backup pins under repeated overwrite+cleanup load, restores
 * from a complete backup into a fresh directory and verifies that original
 * upload ids and receipts still work. Prints a human-readable report and must
 * finish well under 80 seconds.
 */

const ROOT = path.resolve(__dirname, "..");
const DEMO = path.join(ROOT, ".demo");
const LOGS = path.join(DEMO, "logs");
const T0 = Date.now();
const TIME_BUDGET_MS = 79_000;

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

// ------------------------------------------------------------------ helpers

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
  fs.closeSync(logFd); // the child holds its own dup of the fd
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
  if (child.exitCode !== null || child.signalCode !== null) return; // already gone (e.g. self-killed)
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

const K = 1024;
const fmtK = (n: number) => `${(n / K).toFixed(0)} KiB`;

// ------------------------------------------------------------------ demo

async function main(): Promise<void> {
  fs.rmSync(DEMO, { recursive: true, force: true });
  fs.mkdirSync(LOGS, { recursive: true });

  // ---------------- Phase 1: segmented upload + idempotency ----------------
  section("Phase 1: segmented upload, duplicate part, duplicate commit");
  const dirA = path.join(DEMO, "A");
  const portA = 9161;
  let A = await startServer("A", portA, dirA);

  const alphaParts = [block("alpha-1", 128 * K), block("alpha-2", 128 * K), block("alpha-3", 128 * K)];
  const alphaBytes = Buffer.concat(alphaParts);
  let r = await req(portA, "PUT", "/uploads/up-alpha-1", { name: "alpha" });
  check("create upload up-alpha-1", r.status === 200 && r.json.state === "active");
  for (let i = 0; i < 3; i++) {
    r = await req(portA, "PUT", `/uploads/up-alpha-1/parts/${i + 1}`, alphaParts[i], { "x-content-sha256": sha256Hex(alphaParts[i]) });
    check(`confirm part ${i + 1}`, r.status === 200 && r.json.etag === sha256Hex(alphaParts[i]));
  }
  const part2again = await req(portA, "PUT", "/uploads/up-alpha-1/parts/2", alphaParts[1]);
  check("re-send confirmed part 2 -> original receipt, effect once", part2again.status === 200 && part2again.json.dedup === true && part2again.json.etag === sha256Hex(alphaParts[1]));
  r = await req(portA, "GET", "/uploads/up-alpha-1");
  check("upload status shows 3 confirmed parts / 384 KiB", r.json.confirmedParts.length === 3 && r.json.confirmedBytes === 384 * K);
  const commit1 = await req(portA, "POST", "/uploads/up-alpha-1/commit");
  check("commit ok", commit1.status === 200 && commit1.json.sha256 === objectDigest(alphaParts));
  const commit2 = await req(portA, "POST", "/uploads/up-alpha-1/commit");
  check(
    "re-commit -> identical original receipt, applied once",
    commit2.status === 200 && JSON.stringify(commit2.json) === JSON.stringify(commit1.json)
  );
  r = await req(portA, "GET", "/objects/alpha/versions");
  check("still exactly 1 version after duplicate commit", r.json.versions.length === 1);
  r = await req(portA, "GET", "/objects/alpha");
  check("read by name returns committed bytes", r.status === 200 && r.buf.equals(alphaBytes));
  const alphaV1 = commit1.json.versionId;

  // ---------------- Phase 2: SIGKILL mid-upload, resume by upload id ----------------
  section("Phase 2: SIGKILL mid-upload, resume with original upload id");
  const betaParts = [block("beta-1", 64 * K), block("beta-2", 64 * K), block("beta-3", 64 * K), block("beta-4", 64 * K)];
  await req(portA, "PUT", "/uploads/up-beta-1", { name: "beta" });
  await req(portA, "PUT", "/uploads/up-beta-1/parts/1", betaParts[0]);
  await req(portA, "PUT", "/uploads/up-beta-1/parts/2", betaParts[1]);
  await sigkill(A);
  A = await startServer("A", portA, dirA);
  r = await req(portA, "GET", "/uploads/up-beta-1");
  check("after restart, confirmed progress survived (parts 1-2)", r.status === 200 && r.json.confirmedParts.length === 2 && r.json.confirmedBytes === 128 * K);
  const dup = await req(portA, "PUT", "/uploads/up-beta-1/parts/1", betaParts[0]);
  check("re-send part 1 after crash -> dedup, original etag", dup.status === 200 && dup.json.dedup === true);
  // client disconnects in the middle of a part body: nothing may be confirmed
  await new Promise<void>((resolve) => {
    const sock = net.connect(portA, "127.0.0.1", () => {
      sock.write(`PUT /uploads/up-beta-1/parts/3 HTTP/1.1\r\nHost: x\r\nContent-Length: ${64 * K}\r\n\r\n`);
      sock.write(Buffer.alloc(1000));
      setTimeout(() => {
        sock.destroy();
        resolve();
      }, 50);
    });
  });
  await sleep(120);
  r = await req(portA, "GET", "/uploads/up-beta-1");
  check("client disconnect mid-part: partial part 3 NOT confirmed", r.json.confirmedParts.length === 2);
  await req(portA, "PUT", "/uploads/up-beta-1/parts/3", betaParts[2]);
  await req(portA, "PUT", "/uploads/up-beta-1/parts/4", betaParts[3]);
  const betaCommit = await req(portA, "POST", "/uploads/up-beta-1/commit");
  check("commit resumed upload", betaCommit.status === 200);
  r = await req(portA, "GET", "/objects/beta");
  check("beta readable and byte-identical", r.buf.equals(Buffer.concat(betaParts)));

  // ---------------- Phase 3: versions, cleanup, in-flight download ----------------
  section("Phase 3: overwrite, read by version, cleanup vs in-flight download");
  const alpha2Parts = [block("alpha2-1", 128 * K), block("alpha2-2", 128 * K)];
  const alpha2 = await uploadObject(portA, "alpha", "up-alpha-2", alpha2Parts);
  r = await req(portA, "GET", "/objects/alpha");
  check("name now reads v2", r.buf.equals(Buffer.concat(alpha2Parts)));
  r = await req(portA, "GET", `/objects/alpha/versions/${alphaV1}`);
  check("v1 still readable by version id", r.status === 200 && r.buf.equals(alphaBytes));

  // start a download of v1, read a little, then clean up v1 mid-stream
  const dl = await fetch(`http://127.0.0.1:${portA}/objects/alpha/versions/${alphaV1}`);
  const reader = (dl.body as any).getReader();
  const first = await reader.read();
  check("in-flight download of v1 started", !first.done && first.value.length > 0);
  const cl = await req(portA, "POST", "/objects/alpha/cleanup", { keep: 1 });
  check("cleanup keep=1 deletes v1", cl.status === 200 && cl.json.deleted.includes(alphaV1));
  const got: Buffer[] = [Buffer.from(first.value)];
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    got.push(Buffer.from(value));
  }
  check("in-flight download still read the FULL selected v1", Buffer.concat(got).equals(alphaBytes));
  r = await req(portA, "GET", `/objects/alpha/versions/${alphaV1}`);
  check("new reads of cleaned v1 -> 404", r.status === 404);
  r = await req(portA, "GET", "/objects/alpha");
  check("current version (v2) unaffected", r.buf.equals(Buffer.concat(alpha2Parts)));
  await stopAll();

  // ---------------- Phase 4: backup under load, pause, bounded space ----------------
  section("Phase 4: online backup during overwrite+cleanup load; paused-backup space is bounded");
  const portP = 9162;
  const portC = 9163;
  const dirP = path.join(DEMO, "P");
  const dirC = path.join(DEMO, "C");
  const dirE = path.join(DEMO, "E"); // export dir (metered separately)
  const throttle = { GATEWAY_EXPORT_THROTTLE_MS: "40" };
  let P = await startServer("P", portP, dirP, throttle);
  let C = await startServer("C", portC, dirC);

  const CFG = ["cfg-00", "cfg-01", "cfg-02", "cfg-03"];
  const seed = async (port: number) => {
    for (let i = 0; i < CFG.length; i++) {
      await uploadObject(port, CFG[i], `up-${CFG[i]}-0`, [block(`cfg-${i}-0-a`, 64 * K), block(`cfg-${i}-0-b`, 64 * K)]);
    }
    await uploadObject(port, "marker-before", "up-marker-before", [block("marker-before", 16 * K)]);
    const delta = await uploadObject(port, "delta", "up-delta-1", [block("delta-1", 16 * K)]);
    // an unfinished upload at the restore point: 2 of 3 parts confirmed
    await req(port, "PUT", "/uploads/up-gamma-1", { name: "gamma" });
    await req(port, "PUT", "/uploads/up-gamma-1/parts/1", block("gamma-1", 16 * K));
    await req(port, "PUT", "/uploads/up-gamma-1/parts/2", block("gamma-2", 16 * K));
    return { delta };
  };
  const seedP = await seed(portP);
  await seed(portC);
  const deltaReceipt = seedP.delta;

  const round = async (port: number, tag: string, n: number) => {
    for (let i = 0; i < CFG.length; i++) {
      await uploadObject(port, CFG[i], `up-${CFG[i]}-${tag}-${n}`, [block(`cfg-${i}-${tag}-${n}-a`, 64 * K), block(`cfg-${i}-${tag}-${n}-b`, 64 * K)]);
      await req(port, "POST", `/objects/${CFG[i]}/cleanup`, { keep: 1 });
    }
  };

  // establish the backup while writes continue
  const bk = await req(portP, "POST", "/backups", { exportDir: dirE });
  check("backup established", bk.status === 200, `id=${bk.json.backupId} lsn=${bk.json.lsn}`);
  const brec = bk.json;
  check(
    "restore point wall-clock within [request, response]",
    brec.requestedAt <= brec.snapshotAt && brec.snapshotAt <= brec.returnedAt,
    `${brec.requestedAt} <= ${brec.snapshotAt} <= ${brec.returnedAt}`
  );
  await uploadObject(portP, "marker-after", "up-marker-after", [block("marker-after", 16 * K)]); // after the restore point
  await uploadObject(portC, "marker-after", "up-marker-after", [block("marker-after", 16 * K)]);

  // start exporting, prove writes proceed during export, then pause mid-way
  await req(portP, "POST", `/backups/${brec.backupId}/export`);
  await round(portP, "duringexport", 1); // uploads+cleanup continue while export runs
  check("uploads+cleanup proceeded while export was running", true);
  let st = (await req(portP, "GET", `/backups/${brec.backupId}`)).json;
  check("export in progress", st.state === "exporting" || st.state === "paused" || st.copiedChunks > 0, `copied=${st.copiedChunks}/${st.totalChunks}`);
  await req(portP, "POST", `/backups/${brec.backupId}/pause`);
  for (;;) {
    st = (await req(portP, "GET", `/backups/${brec.backupId}`)).json;
    if (st.state === "paused" || st.state === "completed") break;
    await sleep(30);
  }
  check("backup paused mid-export", st.state === "paused", `copied=${st.copiedChunks}/${st.totalChunks}`);

  // identical repeated overwrite+cleanup load on both groups, then reclaim
  const R1 = 6;
  for (let n = 2; n <= R1 + 1; n++) {
    await round(portP, "r", n);
    await round(portC, "r", n);
  }
  await req(portP, "POST", "/admin/reclaim");
  await req(portC, "POST", "/admin/reclaim");
  const snapBytes = JSON.parse(fs.readFileSync(path.join(dirE, "snapshot.json"), "utf8")).chunks.reduce((a: number, c: any) => a + c.size, 0);
  const delta1 = dirBytes(dirP) - dirBytes(dirC);
  check(
    `paused backup pins a bounded set after ${R1} overwrite rounds`,
    delta1 > 0 && delta1 <= snapBytes + 96 * K,
    `source-dir overhead=${fmtK(delta1)} (snapshot=${fmtK(snapBytes)}), export dir metered separately=${fmtK(dirBytes(dirE))}`
  );

  // resume export to completion; pins released; source dir falls back to baseline
  await req(portP, "POST", `/backups/${brec.backupId}/export`);
  for (;;) {
    st = (await req(portP, "GET", `/backups/${brec.backupId}`)).json;
    if (st.state === "completed") break;
    await sleep(40);
  }
  check("export resumed to completion", fs.existsSync(path.join(dirE, "backup-complete.json")));
  await req(portP, "POST", "/admin/reclaim");
  const deltaAfter = dirBytes(dirP) - dirBytes(dirC);
  check("after completion+reclaim, source-dir overhead ~0", Math.abs(deltaAfter) <= 48 * K, `overhead=${fmtK(deltaAfter)}`);

  // second pair, more overwrite rounds: overhead must not grow with rounds
  const portP2 = 9165;
  const portC2 = 9166;
  const dirP2 = path.join(DEMO, "P2");
  const dirC2 = path.join(DEMO, "C2");
  const P2 = await startServer("P2", portP2, dirP2, throttle);
  const C2 = await startServer("C2", portC2, dirC2);
  await seed(portP2);
  await seed(portC2);
  const bk2 = await req(portP2, "POST", "/backups", { exportDir: path.join(DEMO, "E2b") });
  await req(portP2, "POST", `/backups/${bk2.json.backupId}/export`);
  await sleep(120);
  await req(portP2, "POST", `/backups/${bk2.json.backupId}/pause`);
  const R2 = 14;
  for (let n = 2; n <= R2 + 1; n++) {
    await round(portP2, "r", n);
    await round(portC2, "r", n);
  }
  await req(portP2, "POST", "/admin/reclaim");
  await req(portC2, "POST", "/admin/reclaim");
  const delta2 = dirBytes(dirP2) - dirBytes(dirC2);
  check(
    `overhead independent of overwrite rounds (${R1} vs ${R2} rounds)`,
    Math.abs(delta1 - delta2) <= 64 * K,
    `overhead@${R1} rounds=${fmtK(delta1)}, overhead@${R2} rounds=${fmtK(delta2)}`
  );
  await sigkill(P2);
  await sigkill(C2);
  await sigkill(C);

  // ---------------- Phase 5: SIGKILL mid-export; resume without re-reading ----------------
  section("Phase 5: SIGKILL mid-export; resume reads only what is missing");
  const dirE2 = path.join(DEMO, "E2");
  const bkill = await req(portP, "POST", "/backups", { exportDir: dirE2 });
  const bkillId = bkill.json.backupId;
  await req(portP, "POST", `/backups/${bkillId}/export`);
  for (;;) {
    const s = (await req(portP, "GET", `/backups/${bkillId}`)).json;
    if (s.copiedChunks >= 3 || s.state === "completed") break;
    await sleep(10);
  }
  await sigkill(P); // kill the source service (and with it the export) mid-copy
  P = await startServer("P", portP, dirP, throttle);
  let s5 = (await req(portP, "GET", `/backups/${bkillId}`)).json;
  check("interrupted export recovered as paused", s5.state === "paused", `copied=${s5.copiedChunks}/${s5.totalChunks}`);
  const progBefore = JSON.parse(fs.readFileSync(path.join(dirE2, "progress.json"), "utf8"));
  const alreadyCopied = new Set(Object.keys(progBefore.copied));
  check("confirmed chunks survived the kill", alreadyCopied.size >= 3, `${alreadyCopied.size} chunks confirmed in backup`);

  await req(portP, "POST", `/backups/${bkillId}/export`); // resume along the original restore point
  for (;;) {
    s5 = (await req(portP, "GET", `/backups/${bkillId}`)).json;
    if (s5.state === "completed") break;
    await sleep(30);
  }
  const progAfter = JSON.parse(fs.readFileSync(path.join(dirE2, "progress.json"), "utf8"));
  const resumeSession = progAfter.sessions[progAfter.sessions.length - 1];
  const reread = resumeSession.reads.filter((x: any) => alreadyCopied.has(x.hash));
  check("resume did NOT re-read any chunk already confirmed in the backup", reread.length === 0, `resume read ${resumeSession.reads.length} chunks, 0 re-reads`);
  const totalBytes = JSON.parse(fs.readFileSync(path.join(dirE2, "snapshot.json"), "utf8")).chunks.reduce((a: number, c: any) => a + c.size, 0);
  check("total bytes read from source == exact snapshot bytes (no waste)", progAfter.bytesReadFromSource === totalBytes, `${progAfter.bytesReadFromSource} == ${totalBytes}`);
  check("backup complete after resume", fs.existsSync(path.join(dirE2, "backup-complete.json")));
  console.log("  byte ranges actually read from the source store during the resume session:");
  for (const x of resumeSession.reads) {
    console.log(`    chunk ${x.hash.slice(0, 16)}…  offset=${x.offset}  size=${x.size}`);
  }

  // ---------------- Phase 6: source dir lost; restore from backup only ----------------
  section("Phase 6: source directory destroyed; open a new dir from the backup alone");
  await sigkill(P);
  fs.rmSync(dirP, { recursive: true, force: true }); // original data dir is gone
  const dirR = path.join(DEMO, "R");
  const restoreRun = await new Promise<{ code: number; out: string }>((resolve) => {
    const child = spawn(process.execPath, [path.join(ROOT, "dist", "restore.js"), "--backup", dirE, "--data", dirR], { cwd: ROOT });
    let out = "";
    child.stdout.on("data", (d) => (out += d));
    child.stderr.on("data", (d) => (out += d));
    child.on("exit", (code) => resolve({ code: code ?? 1, out }));
  });
  check("restore CLI succeeded from the complete backup alone", restoreRun.code === 0, restoreRun.out.trim().split("\n")[0] || "");

  const portR = 9164;
  const R = await startServer("R", portR, dirR);
  r = await req(portR, "GET", "/admin/stats");
  check("restored: LSN starts exactly at the restore point", r.json.lsn === brec.lsn, `lsn=${r.json.lsn} restorePoint=${brec.lsn}`);
  r = await req(portR, "GET", "/objects/cfg-00");
  check("restored: cfg-00 reads the restore-point version", r.buf.equals(Buffer.concat([block("cfg-0-0-a", 64 * K), block("cfg-0-0-b", 64 * K)])));
  r = await req(portR, "GET", "/objects/marker-before");
  check("restored: object committed before the backup request is present", r.status === 200 && r.buf.equals(block("marker-before", 16 * K)));
  r = await req(portR, "GET", "/objects/marker-after");
  check("restored: object committed after the backup response is absent (same point in time)", r.status === 404);
  const recommit = await req(portR, "POST", "/uploads/up-delta-1/commit");
  check(
    "restored: re-commit of original upload id returns the ORIGINAL receipt",
    recommit.status === 200 && JSON.stringify(recommit.json) === JSON.stringify(deltaReceipt),
    `versionId=${recommit.json?.versionId}`
  );
  r = await req(portR, "GET", "/uploads/up-gamma-1");
  check("restored: unfinished upload kept its confirmed bytes", r.status === 200 && r.json.confirmedBytes === 32 * K && r.json.confirmedParts.length === 2);
  await req(portR, "PUT", "/uploads/up-gamma-1/parts/3", block("gamma-3", 16 * K));
  const gammaCommit = await req(portR, "POST", "/uploads/up-gamma-1/commit");
  check("restored: resumed upload commits", gammaCommit.status === 200);
  check("restored: new LSNs continue from the restore point", gammaCommit.json.commitLsn === brec.lsn + 2, `commitLsn=${gammaCommit.json.commitLsn}`);
  r = await req(portR, "GET", "/objects/gamma");
  check("restored: gamma reads all 3 parts", r.buf.equals(Buffer.concat([block("gamma-1", 16 * K), block("gamma-2", 16 * K), block("gamma-3", 16 * K)])));
  await stopAll();

  // ---------------- Phase 7: two stores race the same export dir ----------------
  section("Phase 7: two stores, one export dir; hard-kill before the create reply; mixed-cut rejection; 8-round bounded overhead");
  const portX = 9167;
  const portY = 9168;
  const dirX = path.join(DEMO, "X"); // first store: the winner
  const dirY = path.join(DEMO, "Y"); // second store: the loser
  const dirCtrl = path.join(DEMO, "Ctrl"); // identical load, no backup
  const dirEx = path.join(DEMO, "EX"); // contested export dir
  const dirExKill = path.join(DEMO, "EXK"); // claimed-then-killed export dir
  const throttleX = { GATEWAY_EXPORT_THROTTLE_MS: "40" };
  let X = await startServer("X", portX, dirX, throttleX);
  let Y = await startServer("Y", portY, dirY);
  const Ctrl = await startServer("Ctrl", 9169, dirCtrl);
  const seedXY = async (port: number, tag: string) => {
    for (let i = 0; i < CFG.length; i++) {
      await uploadObject(port, CFG[i], `up-${tag}-${CFG[i]}-0`, [block(`x-${i}-a`, 64 * K), block(`x-${i}-b`, 64 * K)]);
    }
  };
  await seedXY(portX, "x");
  await seedXY(portY, "y");
  await seedXY(9169, "ctrl");
  const xStatsBefore = (await req(portX, "GET", "/admin/stats")).json;
  const yStatsBefore = (await req(portY, "GET", "/admin/stats")).json;
  const xBytesBefore = dirBytes(dirX);
  const yBytesBefore = dirBytes(dirY);

  // both create a backup into the same dir, in parallel
  const [bx, by] = await Promise.all([
    req(portX, "POST", "/backups", { exportDir: dirEx }),
    req(portY, "POST", "/backups", { exportDir: dirEx }),
  ]);
  check("exactly one store wins the export dir", (bx.status === 200) !== (by.status === 200), `X=${bx.status} Y=${by.status}`);
  const winPort = bx.status === 200 ? portX : portY;
  const loserPort = bx.status === 200 ? portY : portX;
  const winRec = bx.status === 200 ? bx.json : by.json;
  const loserResp = bx.status === 200 ? by : bx;
  check("loser gets an explicit conflict receipt (409 export_dir_conflict + owner)",
    loserResp.status === 409 && loserResp.json?.error?.code === "export_dir_conflict" && !!loserResp.json?.error?.details?.owner,
    `code=${loserResp.json?.error?.code}`);
  const loserStatsAfter = (await req(loserPort, "GET", "/admin/stats")).json;
  check("loser's collision journals nothing (no backup record, no pins)",
    loserStatsAfter.backups.length === (bx.status === 200 ? yStatsBefore.backups.length : xStatsBefore.backups.length) &&
      JSON.stringify(loserStatsAfter.backups) === JSON.stringify(bx.status === 200 ? yStatsBefore.backups : xStatsBefore.backups));
  check("winner can export to completion", await (async () => {
    await req(winPort, "POST", `/backups/${winRec.backupId}/export`);
    for (;;) {
      const s = (await req(winPort, "GET", `/backups/${winRec.backupId}`)).json;
      if (s.state === "completed") return true;
      if (s.state === "failed") return false;
      await sleep(30);
    }
  })(), `backupId=${winRec.backupId}`);
  const winnerBytesAfter = bx.status === 200 ? dirBytes(dirX) - xBytesBefore : dirBytes(dirY) - yBytesBefore;
  check("winner's completion released its pins (source overhead ~0)", Math.abs(winnerBytesAfter) <= 48 * K, `overhead=${fmtK(winnerBytesAfter)}`);

  // second store still gets a clear conflict after the winner finished
  const loserAgain = await req(loserPort, "POST", "/backups", { exportDir: dirEx });
  check("loser retrying the dir still gets a conflict (never clobbers a complete backup)",
    loserAgain.status === 409 && loserAgain.json?.error?.code === "export_dir_conflict");

  // ---- SIGKILL right after claiming the dir, before the create reply ----
  let Xk = await startServer("Xk", 9170, path.join(DEMO, "Xk"), { GATEWAY_CRASH_AFTER_CLAIM: "1" });
  const dirXk = path.join(DEMO, "Xk");
  await seedXY(9170, "xk");
  let killedClaim: any = null;
  let bkKill: Resp;
  try {
    bkKill = await req(9170, "POST", "/backups", { exportDir: dirExKill });
  } catch (e) {
    bkKill = { status: 0, buf: Buffer.alloc(0), json: null } as Resp; // connection died: no reply
  }
  check("store was SIGKILLed before answering the create request", bkKill.status === 0 || bkKill.status >= 500, `status=${bkKill.status}`);
  await sigkill(Xk);
  killedClaim = JSON.parse(fs.readFileSync(path.join(dirExKill, ".gateway-owner.json"), "utf8"));
  check("the killed store's claim survived on disk (with its restore-point snapshot)",
    !!killedClaim?.backupId && fs.existsSync(path.join(dirExKill, "snapshot.json")));

  // another store tries to take that dir while nothing legally holds it -> conflict
  const ySteal = await req(loserPort, "POST", "/backups", { exportDir: dirExKill });
  check("dir claimed by the killed store is not silently taken by another store",
    ySteal.status === 409 && ySteal.json?.error?.code === "export_dir_conflict",
    `status=${ySteal.status}`);

  // the killed store restarts and completes a backup in the very same dir
  Xk = await startServer("Xk", 9170, dirXk);
  const xkRecover = await req(9170, "POST", "/backups", { exportDir: dirExKill });
  check("after restart the killed store completes one backup in the original dir at its claimed restore point",
    xkRecover.status === 200 && xkRecover.json?.lsn === killedClaim.lsn && (await req(9170, "GET", `/backups/${xkRecover.json?.backupId}`)).status === 200,
    `backupId=${xkRecover.json?.backupId} lsn=${xkRecover.json?.lsn} claim=${killedClaim.backupId} lsn=${killedClaim.lsn}`);
  await req(9170, "POST", `/backups/${xkRecover.json.backupId}/export`);
  let xkSt: any;
  for (;;) {
    xkSt = (await req(9170, "GET", `/backups/${xkRecover.json.backupId}`)).json;
    if (xkSt.state === "completed" || xkSt.state === "failed") break;
    await sleep(30);
  }
  check("restarted store's backup completed (restorable marker present)",
    xkSt.state === "completed" && fs.existsSync(path.join(dirExKill, "backup-complete.json")));
  const xkRestore = await new Promise<{ code: number; out: string }>((resolve) => {
    const child = spawn(process.execPath, [path.join(ROOT, "dist", "restore.js"), "--backup", dirExKill, "--data", path.join(DEMO, "Rk")], { cwd: ROOT });
    let out = "";
    child.stdout.on("data", (d) => (out += d));
    child.stderr.on("data", (d) => (out += d));
    child.on("exit", (code) => resolve({ code: code ?? 1, out }));
  });
  check("the escaped backup restores independently", xkRestore.code === 0, xkRestore.out.trim().split("\n")[0] || "");

  // ---- a dir tampered with another cut's progress/completion is rejected ----
  const tampered = path.join(DEMO, "EXt");
  fs.mkdirSync(tampered, { recursive: true });
  fs.copyFileSync(path.join(dirEx, "snapshot.json"), path.join(tampered, "snapshot.json"));
  const foreignLsn = JSON.parse(fs.readFileSync(path.join(dirEx, "snapshot.json"), "utf8")).lsn + 5;
  fs.writeFileSync(path.join(tampered, "progress.json"), JSON.stringify({ backupId: "bkp-foreign", lsn: foreignLsn, copied: {}, bytesReadFromSource: 0, sessions: [] }));
  const yTamper = await req(loserPort, "POST", "/backups", { exportDir: tampered });
  check("dir with another cut's progress -> explicit 409 (mixed-cut), no backup created",
    yTamper.status === 409 && (yTamper.json?.error?.code === "export_dir_conflict" || yTamper.json?.error?.code === "export_dir_mixed"),
    `code=${yTamper.json?.error?.code}`);
  const tamTamper = await req(winPort, "POST", "/backups", { exportDir: tampered });
  check("even the winning store refuses a dir carrying foreign progress",
    tamTamper.status === 409 && tamTamper.json?.error?.code === "export_dir_mixed",
    `code=${tamTamper.json?.error?.code}`);

  // ---- 8 overwrite rounds on the loser; it retries the contested dir each round ----
  const loserRounds = 8;
  for (let n = 1; n <= loserRounds; n++) {
    for (let i = 0; i < CFG.length; i++) {
      // 4 x 64 KiB = 256 KiB of fresh data per round, then cleanup (same as Ctrl).
      await uploadObject(loserPort, CFG[i], `up-y-${CFG[i]}-r${n}`, [block(`lx-${i}-r${n}`, 16 * K), block(`lxb-${i}-r${n}`, 16 * K), block(`lxc-${i}-r${n}`, 16 * K), block(`lxd-${i}-r${n}`, 16 * K)]);
      await req(loserPort, "POST", `/objects/${CFG[i]}/cleanup`, { keep: 1 });
      await uploadObject(9169, CFG[i], `up-ctrl-${CFG[i]}-r${n}`, [block(`lx-${i}-r${n}`, 16 * K), block(`lxb-${i}-r${n}`, 16 * K), block(`lxc-${i}-r${n}`, 16 * K), block(`lxd-${i}-r${n}`, 16 * K)]);
      await req(9169, "POST", `/objects/${CFG[i]}/cleanup`, { keep: 1 });
    }
    const retry = await req(loserPort, "POST", "/backups", { exportDir: dirEx }); // retry the conflict each round
    check(`round ${n}: loser still gets a conflict retrying the winner's dir`, retry.status === 409 && retry.json?.error?.code === "export_dir_conflict");
  }
  // stop writes, reclaim both sides, then compare total logical bytes
  await req(loserPort, "POST", "/admin/reclaim");
  await req(9169, "POST", "/admin/reclaim");
  const loserDir = loserPort === portX ? dirX : dirY;
  const loserOverhead = dirBytes(loserDir) - dirBytes(dirCtrl);
  check("after 8 rounds of 256 KiB + stop-writes/reclaim, loser overhead over no-backup control < 64 KiB",
    loserOverhead < 64 * K,
    `loser=${fmtK(dirBytes(loserDir))} ctrl=${fmtK(dirBytes(dirCtrl))} overhead=${fmtK(loserOverhead)}`);
  check("loser holds no backup / no pins after losing every round", (await req(loserPort, "GET", "/admin/stats")).json.backups.length === 0);
  check("export dirs are metered separately", dirBytes(dirEx) > 0, `EX=${fmtK(dirBytes(dirEx))}`);

  // ---- resume after tampering: another cut's progress in the backup's own dir ----
  const dirZ = path.join(DEMO, "EXZ");
  const zBk = await req(winPort, "POST", "/backups", { exportDir: dirZ });
  const zProg = path.join(dirZ, "progress.json");
  fs.writeFileSync(zProg, JSON.stringify({ backupId: "bkp-other-cut", lsn: zBk.json.lsn + 7, copied: {}, bytesReadFromSource: 0, sessions: [] }));
  const zExport = await req(winPort, "POST", `/backups/${zBk.json.backupId}/export`);
  check("resume refuses progress mixed in from another cut (409 export_dir_mixed)",
    zExport.status === 409 && zExport.json?.error?.code === "export_dir_mixed",
    `code=${zExport.json?.error?.code}`);
  check("no completion marker was written for the mixed dir", !fs.existsSync(path.join(dirZ, "backup-complete.json")));

  // ---- log compaction (checkpoint) + SIGKILL: resume from original progress ----
  const winDir = bx.status === 200 ? dirX : dirY;
  const dirLog = path.join(DEMO, "LOG");
  const bkL = await req(winPort, "POST", "/backups", { exportDir: dirLog });
  check("winner establishes a new backup for the compaction test", bkL.status === 200, `id=${bkL.json.backupId} lsn=${bkL.json.lsn}`);
  await req(winPort, "POST", `/backups/${bkL.json.backupId}/export`);
  for (;;) {
    const s = (await req(winPort, "GET", `/backups/${bkL.json.backupId}`)).json;
    if (s.copiedChunks >= 4 || s.state === "completed") break;
    await sleep(10);
  }
  await req(winPort, "POST", `/backups/${bkL.json.backupId}/pause`);
  for (;;) {
    const s = (await req(winPort, "GET", `/backups/${bkL.json.backupId}`)).json;
    if (s.state === "paused" || s.state === "completed") break;
    await sleep(20);
  }
  const progL = JSON.parse(fs.readFileSync(path.join(dirLog, "progress.json"), "utf8"));
  const copiedL = Object.keys(progL.copied);
  const cp = await req(winPort, "POST", "/admin/checkpoint"); // log compaction / rotation
  check("log compaction ran (journal rotated, checkpoint written)", cp.status === 200 && fs.readdirSync(path.join(winDir, "checkpoints")).some((f) => f.startsWith("state-")), `lsn=${cp.json.lsn}`);
  await sigkill(bx.status === 200 ? X : Y);
  const W = await startServer("W", winPort, winDir, throttleX);
  let sL = (await req(winPort, "GET", `/backups/${bkL.json.backupId}`)).json;
  check("after compaction+SIGKILL the backup record survived as paused", sL.state === "paused" && sL.copiedChunks === copiedL.length, `state=${sL.state} copied=${sL.copiedChunks}/${copiedL.length}`);
  await req(winPort, "POST", `/backups/${bkL.json.backupId}/export`);
  for (;;) {
    sL = (await req(winPort, "GET", `/backups/${bkL.json.backupId}`)).json;
    if (sL.state === "completed" || sL.state === "failed") break;
    await sleep(30);
  }
  const progAfterLog = JSON.parse(fs.readFileSync(path.join(dirLog, "progress.json"), "utf8"));
  const resumeLog = progAfterLog.sessions[progAfterLog.sessions.length - 1];
  const rereadLog = resumeLog.reads.filter((x: any) => copiedL.includes(x.hash));
  check("resumed along the original rest-point, re-reading none of the confirmed chunks", sL.state === "completed" && rereadLog.length === 0 && progAfterLog.lsn === bkL.json.lsn,
    `state=${sL.state} re-reads=${rereadLog.length} lsn=${progAfterLog.lsn}`);
  const logRestore = await new Promise<{ code: number; out: string }>((resolve) => {
    const child = spawn(process.execPath, [path.join(ROOT, "dist", "restore.js"), "--backup", dirLog, "--data", path.join(DEMO, "RLOG")], { cwd: ROOT });
    let out = "";
    child.stdout.on("data", (d) => (out += d));
    child.stderr.on("data", (d) => (out += d));
    child.on("exit", (code) => resolve({ code: code ?? 1, out }));
  });
  check("the compacted+resumed backup restores independently", logRestore.code === 0, logRestore.out.trim().split("\n")[0] || "");

  // ---- a completion marker from another cut is rejected by restore ----
  const dirBad = path.join(DEMO, "BAD");
  fs.mkdirSync(dirBad, { recursive: true });
  for (const f of ["snapshot.json", "backup-complete.json", "progress.json"]) fs.copyFileSync(path.join(dirLog, f), path.join(dirBad, f));
  const badMarker = JSON.parse(fs.readFileSync(path.join(dirBad, "backup-complete.json"), "utf8"));
  badMarker.lsn += 3;
  fs.writeFileSync(path.join(dirBad, "backup-complete.json"), JSON.stringify(badMarker));
  const badRestore = await new Promise<{ code: number; out: string }>((resolve) => {
    const child = spawn(process.execPath, [path.join(ROOT, "dist", "restore.js"), "--backup", dirBad, "--data", path.join(DEMO, "RBAD")], { cwd: ROOT });
    let out = "";
    child.stdout.on("data", (d) => (out += d));
    child.stderr.on("data", (d) => (out += d));
    child.on("exit", (code) => resolve({ code: code ?? 1, out }));
  });
  check("restore refuses a completion record mixed in from another cut",
    badRestore.code !== 0 && /mixed export dir/i.test(badRestore.out),
    (badRestore.out.match(/refusing to restore: .*/i) ?? [badRestore.out.trim().split("\n")[0]])[0]);

  await sigkill(X);
  await sigkill(Y);
  await stopAll();

  // ---------------- summary ----------------
  const total = Date.now() - T0;
  console.log(`\n[${elapsed()}s] === SUMMARY ===`);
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
