import { BackupRec, ChunkMeta, ChunkRef, JournalEntry, StateFile, UploadRec, VersionRec } from "./types";

/**
 * In-memory metadata state that journal entries are applied to. Both the live
 * store and the point-in-time restore path use this same apply function, so the
 * two can never drift apart.
 */
export interface ReplayState {
  names: Map<string, string>;
  versions: Map<string, VersionRec>;
  uploads: Map<string, UploadRec>;
  chunks: Map<string, ChunkMeta>;
  backups: Map<string, BackupRec>;
  nameSeq: Map<string, number>;
}

export function chunkOf(s: ReplayState, hash: string, size = 0): ChunkMeta {
  let c = s.chunks.get(hash);
  if (!c) {
    c = { hash, size, refs: 0, pins: 0, readers: 0 };
    s.chunks.set(hash, c);
  }
  if (size && !c.size) c.size = size;
  return c;
}

function noteVersionSeq(s: ReplayState, name: string, versionId: string): void {
  const m = /-v(\d+)-[0-9a-f]{6}$/.exec(versionId);
  if (m) s.nameSeq.set(name, Math.max(s.nameSeq.get(name) ?? 0, Number(m[1])));
}

export function applyEntry(s: ReplayState, e: JournalEntry): void {
  switch (e.type) {
    case "upload_init":
      if (!s.uploads.has(e.uploadId)) {
        s.uploads.set(e.uploadId, { uploadId: e.uploadId, name: e.name, state: "active", createdLsn: e.lsn, parts: new Map() });
      }
      break;
    case "part_confirmed": {
      const u = s.uploads.get(e.uploadId);
      if (u && u.state === "active" && !u.parts.has(e.part.partNumber)) {
        u.parts.set(e.part.partNumber, e.part);
        chunkOf(s, e.part.hash, e.part.size).refs++;
      }
      break;
    }
    case "upload_committed": {
      const u = s.uploads.get(e.uploadId);
      if (u && u.state === "active") {
        u.state = "committed";
        u.receipt = e.receipt;
        for (const p of u.parts.values()) chunkOf(s, p.hash).refs--; // upload releases
        u.parts.clear();
      }
      const v: VersionRec = { ...e.version, deleted: false };
      if (!s.versions.has(v.versionId)) {
        s.versions.set(v.versionId, v);
        for (const c of v.chunks) chunkOf(s, c.hash, c.size).refs++;
      }
      s.names.set(e.name, v.versionId);
      noteVersionSeq(s, e.name, v.versionId);
      break;
    }
    case "upload_aborted": {
      const u = s.uploads.get(e.uploadId);
      if (u && u.state === "active") {
        u.state = "aborted";
        for (const p of u.parts.values()) chunkOf(s, p.hash).refs--;
        u.parts.clear();
      }
      break;
    }
    case "version_deleted": {
      const v = s.versions.get(e.versionId);
      if (v && !v.deleted) {
        v.deleted = true;
        for (const c of v.chunks) chunkOf(s, c.hash).refs--;
      }
      if (s.names.get(e.name) === e.versionId) s.names.delete(e.name);
      break;
    }
    case "object_deleted": {
      for (const v of s.versions.values()) {
        if (v.name === e.name && !v.deleted) {
          v.deleted = true;
          for (const c of v.chunks) chunkOf(s, c.hash).refs--;
        }
      }
      s.names.delete(e.name);
      break;
    }
    case "chunk_freed":
      s.chunks.delete(e.hash);
      break;
    case "backup_created":
      s.backups.set(e.backup.backupId, { ...e.backup });
      for (const h of e.backup.pinnedChunks) chunkOf(s, h).pins++;
      break;
    case "backup_state": {
      const b = s.backups.get(e.backupId);
      if (b) {
        b.state = e.state;
        // Terminal states release the snapshot pins (journaled, so the release
        // itself survives restarts and cannot leak pins).
        if ((e.state === "completed" || e.state === "deleted") && b.pinnedChunks.length > 0) {
          for (const h of b.pinnedChunks) {
            const m = s.chunks.get(h);
            if (m) m.pins = Math.max(0, m.pins - 1);
          }
          b.pinnedChunks = [];
        }
      }
      break;
    }
  }
}

/**
 * Build a ReplayState from a serialized point-in-time state (checkpoint or
 * backup snapshot). Refs are recomputed from versions and active uploads.
 * Backups are restored only when `withBackups` is true (checkpoints carry the
 * live job records; a restore must start with none).
 */
export function stateFromFile(sf: StateFile, withBackups = true): ReplayState {
  const s: ReplayState = {
    names: new Map(Object.entries(sf.names)),
    versions: new Map(),
    uploads: new Map(),
    chunks: new Map(),
    backups: new Map(),
    nameSeq: new Map(),
  };
  for (const v of sf.versions) s.versions.set(v.versionId, { ...v, deleted: false });
  for (const u of sf.uploads) {
    s.uploads.set(u.uploadId, {
      uploadId: u.uploadId,
      name: u.name,
      state: u.state,
      createdLsn: u.createdLsn,
      parts: new Map(u.parts.map((p) => [p.partNumber, p])),
      receipt: u.receipt,
    });
  }
  for (const c of sf.chunks) s.chunks.set(c.hash, { hash: c.hash, size: c.size, refs: 0, pins: 0, readers: 0 });
  for (const v of s.versions.values()) for (const c of v.chunks) chunkOf(s, c.hash, c.size).refs++;
  for (const u of s.uploads.values()) if (u.state === "active") for (const p of u.parts.values()) chunkOf(s, p.hash, p.size).refs++;
  if (withBackups) {
    for (const b of sf.backups ?? []) {
      s.backups.set(b.backupId, { ...b, stopRequested: false });
      if (b.state !== "completed" && b.state !== "deleted") for (const h of b.pinnedChunks) chunkOf(s, h).pins++;
    }
  }
  for (const v of s.versions.values()) noteVersionSeq(s, v.name, v.versionId);
  return s;
}

/**
 * Serialize the full metadata state. `extraChunks` lets the live store keep
 * archive-retained chunks in its checkpoint even when nothing references them.
 */
export function serializeState(s: ReplayState, lsn: number, extraChunks?: Set<string>): StateFile {
  const chunkSet = new Map<string, ChunkRef>();
  for (const c of s.chunks.values()) {
    if (c.refs > 0 || c.pins > 0 || (extraChunks && extraChunks.has(c.hash))) chunkSet.set(c.hash, { hash: c.hash, size: c.size });
  }
  const names: Record<string, string> = {};
  for (const [n, v] of s.names) names[n] = v;
  return {
    format: 1,
    lsn,
    names,
    versions: [...s.versions.values()].filter((v) => !v.deleted).map((v) => ({
      versionId: v.versionId,
      name: v.name,
      size: v.size,
      sha256: v.sha256,
      chunks: v.chunks,
      createdLsn: v.createdLsn,
    })),
    uploads: [...s.uploads.values()].map((u) => ({
      uploadId: u.uploadId,
      name: u.name,
      state: u.state,
      createdLsn: u.createdLsn,
      parts: [...u.parts.values()].sort((a, b) => a.partNumber - b.partNumber),
      receipt: u.receipt,
    })),
    chunks: [...chunkSet.values()],
    backups: [...s.backups.values()].map((b) => ({ ...b })),
  };
}

/** Chunk references introduced by a journal entry (payload needed for replay). */
export function entryChunks(e: JournalEntry): ChunkRef[] {
  if (e.type === "part_confirmed") return [{ hash: e.part.hash, size: e.part.size }];
  if (e.type === "upload_committed") return e.version.chunks.map((c) => ({ hash: c.hash, size: c.size }));
  return [];
}
