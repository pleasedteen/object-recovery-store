import * as http from "http";
import * as fs from "fs";
import { Store, HttpError } from "./store";
import { BackupManager } from "./backup";
import { ArchiveManager } from "./archive";

function sendJson(res: http.ServerResponse, status: number, body: unknown): void {
  const data = JSON.stringify(body, null, 0);
  res.writeHead(status, { "content-type": "application/json", "content-length": Buffer.byteLength(data) });
  res.end(data);
}

function sendError(res: http.ServerResponse, err: unknown): void {
  if (res.destroyed) return; // client already gone (e.g. disconnected mid-upload)
  if (err instanceof HttpError) {
    sendJson(res, err.status, { error: { code: err.code, message: err.message } });
  } else {
    sendJson(res, 500, { error: { code: "internal", message: String(err) } });
  }
}

async function readJsonBody(req: http.IncomingMessage): Promise<any> {
  const chunks: Buffer[] = [];
  for await (const c of req) chunks.push(c as Buffer);
  if (chunks.length === 0) return {};
  try {
    return JSON.parse(Buffer.concat(chunks).toString("utf8"));
  } catch {
    throw new HttpError(400, "bad_json", "request body is not valid JSON");
  }
}

export function createServer(store: Store, backups: BackupManager, archives: ArchiveManager): http.Server {
  const server = http.createServer(async (req, res) => {
    try {
      await route(req, res);
    } catch (err) {
      if (!res.headersSent) sendError(res, err);
      else res.end();
    }
  });

  async function route(req: http.IncomingMessage, res: http.ServerResponse): Promise<void> {
    const url = new URL(req.url ?? "/", "http://localhost");
    const segs = url.pathname.split("/").filter(Boolean).map(decodeURIComponent);
    const method = req.method ?? "GET";

    if (method === "GET" && url.pathname === "/health") {
      return sendJson(res, 200, { ok: true, lsn: store.lsn });
    }

    // ---- uploads ----
    if (segs[0] === "uploads" && segs.length >= 2) {
      const uploadId = segs[1];
      if (method === "PUT" && segs.length === 2) {
        const body = await readJsonBody(req);
        const u = store.initUpload(uploadId, String(body.name ?? ""));
        return sendJson(res, 200, uploadView(u.uploadId));
      }
      if (method === "GET" && segs.length === 2) {
        return sendJson(res, 200, uploadView(uploadId));
      }
      if (method === "PUT" && segs.length === 4 && segs[2] === "parts") {
        const partNumber = Number(segs[3]);
        const expected = req.headers["x-content-sha256"] as string | undefined;
        const part = await store.confirmPart(uploadId, partNumber, req, expected);
        return sendJson(res, 200, { uploadId, partNumber: part.partNumber, etag: part.hash, size: part.size, confirmedLsn: part.confirmedLsn, dedup: part.dedup });
      }
      if (method === "POST" && segs.length === 3 && segs[2] === "commit") {
        const receipt = store.commit(uploadId);
        return sendJson(res, 200, receipt);
      }
      if (method === "POST" && segs.length === 3 && segs[2] === "abort") {
        store.abort(uploadId);
        return sendJson(res, 200, { uploadId, state: "aborted" });
      }
    }

    // ---- objects ----
    if (segs[0] === "objects") {
      if (method === "GET" && segs.length === 1) {
        return sendJson(res, 200, { objects: store.listObjects() });
      }
      const name = segs[1];
      if (method === "GET" && segs.length === 2) {
        return streamVersion(res, name, undefined);
      }
      if (method === "DELETE" && segs.length === 2) {
        store.deleteObject(name);
        return sendJson(res, 200, { name, deleted: true });
      }
      if (segs[2] === "versions") {
        if (method === "GET" && segs.length === 3) {
          return sendJson(res, 200, {
            name,
            current: store.listObjects().find((o) => o.name === name)?.versionId ?? null,
            versions: store.listVersions(name).map((v) => ({ versionId: v.versionId, size: v.size, sha256: v.sha256, createdLsn: v.createdLsn })),
          });
        }
        if (method === "GET" && segs.length === 4) {
          return streamVersion(res, name, segs[3]);
        }
        if (method === "DELETE" && segs.length === 4) {
          store.deleteVersion(name, segs[3]);
          return sendJson(res, 200, { name, versionId: segs[3], deleted: true });
        }
      }
      if (method === "POST" && segs.length === 3 && segs[2] === "cleanup") {
        const body = await readJsonBody(req);
        const keep = Number(body.keep ?? 1);
        const deleted = store.cleanup(name, keep);
        return sendJson(res, 200, { name, keep, deleted });
      }
    }

    // ---- backups ----
    if (segs[0] === "backups") {
      if (method === "POST" && segs.length === 1) {
        const body = await readJsonBody(req);
        const rec = store.createBackup(String(body.exportDir ?? ""));
        return sendJson(res, 200, rec);
      }
      if (method === "GET" && segs.length === 1) {
        return sendJson(res, 200, { backups: [...store.backups.values()].map((b) => backups.status(b.backupId)) });
      }
      if (segs.length >= 2) {
        const id = segs[1];
        if (method === "GET" && segs.length === 2) {
          return sendJson(res, 200, backups.status(id));
        }
        if (method === "POST" && segs.length === 3 && segs[2] === "export") {
          backups.startExport(id);
          return sendJson(res, 200, backups.status(id));
        }
        if (method === "POST" && segs.length === 3 && segs[2] === "pause") {
          backups.pauseExport(id);
          return sendJson(res, 200, backups.status(id));
        }
        if (method === "GET" && segs.length === 3 && segs[2] === "progress") {
          return sendJson(res, 200, backups.progressOf(id) ?? { note: "export not started" });
        }
      }
    }

    // ---- archives ----
    if (segs[0] === "archives") {
      if (method === "POST" && segs.length === 1) {
        const body = await readJsonBody(req);
        const rec = archives.create(String(body.backupId ?? ""), String(body.exportDir ?? ""));
        return sendJson(res, 200, archives.status(rec.archiveId));
      }
      if (method === "GET" && segs.length === 1) {
        return sendJson(res, 200, { archives: archives.list().map((a) => archives.status(a.archiveId)) });
      }
      if (segs.length >= 2) {
        const id = segs[1];
        if (method === "GET" && segs.length === 2) return sendJson(res, 200, archives.status(id));
        if (method === "POST" && segs.length === 3 && segs[2] === "pause") {
          archives.pause(id);
          return sendJson(res, 200, archives.status(id));
        }
        if (method === "POST" && segs.length === 3 && segs[2] === "resume") {
          archives.resume(id);
          return sendJson(res, 200, archives.status(id));
        }
        if (method === "POST" && segs.length === 3 && segs[2] === "flush") {
          archives.flushNow(id);
          return sendJson(res, 200, archives.status(id));
        }
        if (method === "POST" && segs.length === 3 && segs[2] === "checkpoint") {
          // force a journal compaction while writing continues; retention keeps
          // the unarchived tail, so archiving can still backfill it
          store.checkpoint();
          return sendJson(res, 200, { lsn: store.lsn, archivedThroughLsn: archives.status(id).archivedThroughLsn });
        }
      }
    }

    // ---- admin ----
    if (segs[0] === "admin") {
      if (method === "POST" && segs[1] === "reclaim") {
        return sendJson(res, 200, { freed: store.reclaim() });
      }
      if (method === "GET" && segs[1] === "stats") {
        return sendJson(res, 200, store.stats());
      }
      if (method === "POST" && segs[1] === "checkpoint") {
        store.checkpoint();
        return sendJson(res, 200, { lsn: store.lsn });
      }
    }

    throw new HttpError(404, "not_found", `${method} ${url.pathname}`);
  }

  function uploadView(uploadId: string) {
    const u = store.getUpload(uploadId);
    return {
      uploadId: u.uploadId,
      name: u.name,
      state: u.state,
      createdLsn: u.createdLsn,
      confirmedParts: [...u.parts.values()].sort((a, b) => a.partNumber - b.partNumber).map((p) => ({ partNumber: p.partNumber, etag: p.hash, size: p.size })),
      confirmedBytes: [...u.parts.values()].reduce((a, p) => a + p.size, 0),
      receipt: u.receipt ?? null,
    };
  }

  /** Stream a version. Chunks stay pinned until the stream finishes or the client disconnects. */
  function streamVersion(res: http.ServerResponse, name: string, versionId: string | undefined): void {
    const { version, release } = store.beginRead(name, versionId);
    res.writeHead(200, {
      "content-type": "application/octet-stream",
      "content-length": version.size,
      "x-version-id": version.versionId,
      "x-sha256": version.sha256,
    });
    let i = 0;
    let ended = false;
    let current: fs.ReadStream | null = null;
    const finish = () => {
      if (!ended) {
        ended = true;
        if (current) current.destroy();
        release();
      }
    };
    res.on("close", finish);
    const pump = () => {
      if (ended) return;
      if (i >= version.chunks.length) {
        res.end();
        finish();
        return;
      }
      const rs = store.createChunkReadStream(version.chunks[i].hash);
      current = rs;
      i++;
      rs.on("error", () => {
        res.destroy();
        finish();
      });
      rs.on("end", () => setImmediate(pump));
      rs.pipe(res, { end: false });
    };
    pump();
  }

  return server;
}

// ------------------------------------------------------------------ main

function arg(flag: string, dflt?: string): string | undefined {
  const i = process.argv.indexOf(flag);
  return i >= 0 ? process.argv[i + 1] : dflt;
}

if (require.main === module) {
  const port = Number(arg("--port", "8080"));
  const dataDir = arg("--data", "./data")!;
  const store = new Store(dataDir);
  store.open();
  const backups = new BackupManager(store);
  const archives = new ArchiveManager(store);
  archives.init();
  const server = createServer(store, backups, archives);
  server.listen(port, () => {
    console.log(`[gateway] listening on :${port}  data=${dataDir}  lsn=${store.lsn}`);
  });
  const shutdown = () => {
    server.close();
    store.close();
    process.exit(0);
  };
  process.on("SIGINT", shutdown);
  process.on("SIGTERM", shutdown);
}
