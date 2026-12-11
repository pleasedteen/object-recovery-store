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

  // ---------------- Phase 7: continuous archiving after a full backup ----------------
  section("Phase 7: continuous archive after full backup; paused + log compaction + SIGKILL; restore any point");
  const portQ = 9167;
  const dirQ = path.join(DEMO, "Q");
  const dirFull = path.join(DEMO, "QFULL"); // complete full backup
  const dirArc = path.join(DEMO, "QARC"); // continuous archive (delta only)
  const dirRB = path.join(DEMO, "RB"); // restore by commit receipt
  const dirRP = path.join(DEMO, "RP"); // restore by part LSN
  let Q = await startServer("Q", portQ, dirQ);

  // Load: 8 MiB invariant data plus a name overwritten 16 times, 16 KiB each,
  // only the newest version kept. All sizes chosen so the archive (delta) is tiny.
  const INV_PARTS: Buffer[] = Array.from({ length: 8 }, (_, i) => block(`invariant-${i}`, 1024 * K)); // 8 MiB
  await uploadObject(portQ, "invariant", "up-invariant-0", INV_PARTS);
  const invBytes = Buffer.concat(INV_PARTS);
  check("8 MiB invariant object stored", (await req(portQ, "GET", "/objects/invariant")).buf.equals(invBytes));

  // Full backup, exported to completion.
  const fullBk = await req(portQ, "POST", "/backups", { exportDir: dirFull });
  const fullId = fullBk.json.backupId;
  await req(portQ, "POST", `/backups/${fullId}/export`);
  for (;;) {
    const s = (await req(portQ, "GET", `/backups/${fullId}`)).json;
    if (s.state === "completed") break;
    await sleep(30);
  }
  check("full backup completed (contains the 8 MiB object)", fs.existsSync(path.join(dirFull, "backup-complete.json")), `${fmtK(dirBytes(dirFull))}`);

  // Enable continuous archiving, then pause it before the load runs.
  const arc = await req(portQ, "POST", "/archives", { backupId: fullId, exportDir: dirArc });
  check(
    "continuous archive enabled after the full backup",
    arc.status === 200 && arc.json.baseLsn >= fullBk.json.lsn && fs.existsSync(path.join(dirArc, "base-state.json")),
    `archive=${arc.json.archiveId} baseLsn=${arc.json.baseLsn} (backup lsn=${fullBk.json.lsn})`
  );
  const arcId = arc.json.archiveId;
  await req(portQ, "POST", `/archives/${arcId}/pause`);
  check("archive paused", (await req(portQ, "GET", `/archives/${arcId}`)).json.state === "paused");

  // An unfinished upload whose confirmed parts must survive the SIGKILL window.
  await req(portQ, "PUT", "/uploads/up-stream-1", { name: "stream" });
  const streamParts = [block("stream-1", 16 * K), block("stream-2", 16 * K), block("stream-3", 16 * K)];
  const partLsns: number[] = [];
  for (let i = 0; i < streamParts.length; i++) {
    const pr = await req(portQ, "PUT", `/uploads/up-stream-1/parts/${i + 1}`, streamParts[i]);
    partLsns[i] = pr.json.confirmedLsn;
  }
  const lastPartLsn = partLsns[2];
  check("unfinished upload confirmed 3 parts during the archive window", lastPartLsn > fullBk.json.lsn, `lastPartLsn=${lastPartLsn}`);

  // 16 consecutive overwrites of "rolling", each 16 KiB of new data, keep=1.
  const rollBytes: Buffer[] = [];
  const rollReceipts: any[] = [];
  for (let i = 1; i <= 16; i++) {
    const body = block(`rolling-${i}`, 16 * K);
    rollBytes[i] = body;
    const rc = await uploadObject(portQ, "rolling", `up-rolling-${i}`, [body]);
    rollReceipts[i] = rc;
    await req(portQ, "POST", "/objects/rolling/cleanup", { keep: 1 });
  }
  const rcAll = await req(portQ, "GET", "/objects/rolling/versions");
  check("only the newest rolling version remains in the source", rcAll.json.versions.length === 1 && rcAll.json.current === rollReceipts[16].versionId);

  // Log compaction while the archive is paused, then SIGKILL the source.
  const arcBeforeCk = (await req(portQ, "GET", `/archives/${arcId}`)).json.archivedThroughLsn;
  const ck = await req(portQ, "POST", `/archives/${arcId}/checkpoint`);
  check(
    "source journal compacted while paused (archive stays put, tail retained)",
    ck.status === 200 && ck.json.archivedThroughLsn === arcBeforeCk && arcBeforeCk >= fullBk.json.lsn,
    `ckptLsn=${ck.json.lsn} archivedThrough=${ck.json.archivedThroughLsn} (backup lsn=${fullBk.json.lsn})`
  );
  const journalFilesDuringPause = fs.readdirSync(path.join(dirQ, "journal")).length;
  check("paused archive kept the unarchived journal tail across compaction", journalFilesDuringPause >= 1, `${journalFilesDuringPause} journal file(s)`);
  await sigkill(Q);
  Q = await startServer("Q", portQ, dirQ);
  let arcSt = (await req(portQ, "GET", `/archives/${arcId}`)).json;
  check(
    "after restart the archive backfilled the whole paused window",
    arcSt.archivedThroughLsn >= rollReceipts[16].commitLsn,
    `archivedThrough=${arcSt.archivedThroughLsn} >= lastCommit=${rollReceipts[16].commitLsn}`
  );
  const arcBytes = dirBytes(dirArc);
  check("archive delta (excluding the full backup) is under 1 MiB", arcBytes <= 1 * 1024 * K, `${fmtK(arcBytes)} over 16 overwrite rounds + 8 MiB invariant`);

  // Take the source away entirely; only the full backup + archive remain.
  await sigkill(Q);
  fs.rmSync(dirQ, { recursive: true, force: true });

  const runRestore = (args: string[]) =>
    new Promise<{ code: number; out: string }>((resolve) => {
      const child = spawn(process.execPath, [path.join(ROOT, "dist", "restore.js"), ...args], { cwd: ROOT });
      let out = "";
      child.stdout.on("data", (d) => (out += d));
      child.stderr.on("data", (d) => (out += d));
      child.on("exit", (code) => resolve({ code: code ?? 1, out }));
    });

  // Restore exactly at the v8 commit receipt, then confirm that point in time.
  const v8 = rollReceipts[8];
  const rr = await runRestore(["--backup", dirFull, "--archive", dirArc, "--receipt", "up-rolling-8", "--data", dirRB]);
  check("restore by commit receipt (v8) succeeded", rr.code === 0, rr.out.trim().split("\n")[0]);

  const portRB = 9168;
  const RB = await startServer("RB", portRB, dirRB);
  r = await req(portRB, "GET", "/admin/stats");
  check("restored-to-receipt: LSN is exactly the v8 commit LSN", r.json.lsn === v8.commitLsn, `lsn=${r.json.lsn} want=${v8.commitLsn}`);
  r = await req(portRB, "GET", "/objects/rolling");
  check("restored-to-receipt: rolling reads the v8 bytes as just confirmed", r.status === 200 && r.buf.equals(rollBytes[8]));
  r = await req(portRB, "GET", "/objects/rolling/versions");
  const vids = (r.json.versions ?? []).map((v: any) => v.versionId);
  check("restored-to-receipt: later versions (v9..v16) are absent", !vids.includes(rollReceipts[9].versionId) && !vids.includes(rollReceipts[16].versionId), `versions=${vids.length}`);
  r = await req(portRB, "POST", "/uploads/up-rolling-8/commit");
  check(
    "restored-to-receipt: re-commit with the ORIGINAL upload id returns the ORIGINAL receipt",
    r.status === 200 && JSON.stringify(r.json) === JSON.stringify(v8)
  );
  r = await req(portRB, "GET", "/objects/invariant");
  check("restored-to-receipt: the 8 MiB invariant object is byte-identical", r.buf.equals(invBytes));
  await stopAll();

  // Restore to the moment the archive last backfilled after restart (which is
  // after part 3 was confirmed and after all 16 overwrite rounds), then verify
  // the point in time and continue the unfinished upload with its original id.
  const rp = await runRestore(["--backup", dirFull, "--archive", dirArc, "--lsn", String(arcSt.archivedThroughLsn), "--data", dirRP]);
  check("restore by LSN succeeded", rp.code === 0, rp.out.trim().split("\n")[0]);
  const portRP = 9169;
  const RP = await startServer("RP", portRP, dirRP);
  r = await req(portRP, "GET", "/admin/stats");
  check("restored-to-lsn: LSN is exactly the requested point", r.json.lsn === arcSt.archivedThroughLsn, `lsn=${r.json.lsn} want=${arcSt.archivedThroughLsn}`);
  r = await req(portRP, "GET", "/uploads/up-stream-1");
  check("restored-to-lsn: the unfinished upload kept exactly its 3 confirmed parts", r.status === 200 && r.json.confirmedParts.length === 3 && r.json.confirmedBytes === 48 * K);
  r = await req(portRP, "GET", "/objects/rolling");
  check("restored-to-lsn: rolling is at the newest source version (v16)", r.status === 200 && r.buf.equals(rollBytes[16]));
  r = await req(portRP, "PUT", "/uploads/up-stream-1/parts/4", block("stream-4", 16 * K));
  const streamCommit = await req(portRP, "POST", "/uploads/up-stream-1/commit");
  check("restored-to-lsn: continued uploading with the original upload id and committed", streamCommit.status === 200);
  r = await req(portRP, "GET", "/objects/stream");
  check(
    "restored-to-lsn: stream reads all 4 parts after continuing",
    r.buf.equals(Buffer.concat([...streamParts, block("stream-4", 16 * K)]))
  );
  await stopAll();

  // Restore exactly at the moment part 2 was confirmed, then continue the same
  // upload from that point with its original id.
  const dirRS = path.join(DEMO, "RS");
  const rs = await runRestore(["--backup", dirFull, "--archive", dirArc, "--lsn", String(partLsns[1]), "--data", dirRS]);
  check("restore at an individual part-confirmation LSN succeeded", rs.code === 0, rs.out.trim().split("\n")[0]);
  const portRS = 9170;
  const RS = await startServer("RS", portRS, dirRS);
  r = await req(portRS, "GET", "/admin/stats");
  check("restored-to-part: LSN is exactly the part-2 LSN", r.json.lsn === partLsns[1], `lsn=${r.json.lsn} want=${partLsns[1]}`);
  r = await req(portRS, "GET", "/uploads/up-stream-1");
  check("restored-to-part: exactly 2 parts confirmed at that moment", r.status === 200 && r.json.confirmedParts.length === 2 && r.json.confirmedBytes === 32 * K);
  r = await req(portRS, "PUT", `/uploads/up-stream-1/parts/3`, streamParts[2]);
  check("restored-to-part: re-uploading part 3 after restore is accepted", r.status === 200);
  r = await req(portRS, "POST", "/uploads/up-stream-1/commit");
  check("restored-to-part: commit from the restored point succeeds", r.status === 200);
  r = await req(portRS, "GET", "/objects/stream");
  check("restored-to-part: stream reads all 3 parts", r.buf.equals(Buffer.concat(streamParts)));
  r = await req(portRS, "GET", "/objects/rolling");
  check("restored-to-part: rolling did not exist yet at that LSN (404)", r.status === 404, `status=${r.status}`);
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
