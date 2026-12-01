/**
 * Shared types for the lab ingest gateway.
 *
 * Persistence model (local files only, no external DB):
 *   <dataDir>/
 *     chunks/<aa>/<sha256>     immutable content-addressed data chunks
 *     chunks/tmp/<uuid>        in-flight chunk writes (never trusted on boot)
 *     journal/<n>.journal      append-only JSONL mutation log, fsynced before ack
 *     checkpoints/state-<lsn>.json  full metadata snapshot used to truncate the journal
 *     backups/<id>.snapshot.json   pinned point-in-time metadata for a backup
 *
 * Every state mutation is assigned a monotonic LSN and appended to the journal
 * (and fsynced) BEFORE the client is acknowledged. On boot the latest checkpoint
 * is loaded and journal entries with higher LSNs are replayed.
 */

export interface ChunkRef {
  hash: string; // sha256 hex of the chunk content
  size: number; // bytes
}

export interface PartRec {
  partNumber: number;
  hash: string; // sha256 of part content (== chunk hash, 1 part == 1 chunk)
  size: number;
  confirmedLsn: number;
}

export type UploadState = "active" | "committed" | "aborted";

export interface CommitReceipt {
  uploadId: string;
  name: string;
  versionId: string;
  size: number; // total object bytes
  sha256: string; // object digest: sha256 over the concatenation of part hashes
  commitLsn: number;
  committedAt: string; // ISO time
}

export interface UploadRec {
  uploadId: string;
  name: string;
  state: UploadState;
  createdLsn: number;
  parts: Map<number, PartRec>; // confirmed parts only
  receipt?: CommitReceipt; // set iff state === "committed"
}

export interface VersionRec {
  versionId: string;
  name: string;
  size: number;
  sha256: string;
  chunks: ChunkRef[]; // ordered; object bytes = concatenation
  createdLsn: number;
  deleted: boolean; // cleaned up: no longer readable/listable, chunks freed when unpinned
}

export interface ChunkMeta {
  hash: string;
  size: number;
  refs: number; // references from live versions + active uploads
  pins: number; // backup snapshot pins
  readers: number; // in-flight downloads (transient, not journaled)
}

// "pinning": the create request already installed + journaled the cut's pin set
// (so reclaim can never remove a chunk the cut needs); only the metadata
// snapshot serialization + file write is still finishing off the request path.
// "active": snapshot file materialized, export may start.
export type BackupState = "pinning" | "active" | "exporting" | "paused" | "completed" | "deleted";

export interface BackupRec {
  backupId: string;
  lsn: number; // restore point: all state <= lsn
  exportDir: string;
  state: BackupState;
  createdAt: string;
  requestedAt: string; // wall clock when the create request arrived
  snapshotAt: string; // wall clock of the consistent cut (requestedAt <= snapshotAt <= returnedAt)
  returnedAt: string; // wall clock when the create response was sent
  pinnedChunks: string[]; // chunk hashes pinned by this backup's snapshot
  stopRequested: boolean;
  lastError?: string;
}

/** Serializable point-in-time state. Used for checkpoints, backup snapshots and restore. */
export interface StateFile {
  format: 1;
  lsn: number;
  names: Record<string, string>; // name -> current versionId
  versions: Array<{
    versionId: string;
    name: string;
    size: number;
    sha256: string;
    chunks: ChunkRef[];
    createdLsn: number;
  }>;
  uploads: Array<{
    uploadId: string;
    name: string;
    state: UploadState;
    createdLsn: number;
    parts: PartRec[];
    receipt?: CommitReceipt;
  }>;
  chunks: ChunkRef[]; // every chunk with refs>0 or pins>0 at cut time
  backups: BackupRec[]; // backup jobs (with pin sets) — carried by checkpoints, zeroed on restore
}

export type JournalEntry =
  | { lsn: number; type: "upload_init"; uploadId: string; name: string }
  | { lsn: number; type: "part_confirmed"; uploadId: string; part: PartRec }
  | { lsn: number; type: "upload_committed"; uploadId: string; name: string; version: VersionRec; receipt: CommitReceipt }
  | { lsn: number; type: "upload_aborted"; uploadId: string }
  | { lsn: number; type: "version_deleted"; versionId: string; name: string }
  | { lsn: number; type: "object_deleted"; name: string }
  | { lsn: number; type: "chunk_freed"; hash: string }
  | { lsn: number; type: "backup_created"; backup: BackupRec }
  | { lsn: number; type: "backup_snapshot_ready"; backupId: string }
  | { lsn: number; type: "backup_state"; backupId: string; state: BackupState };

/** Counters proving request-path work does not grow with library size. */
export interface StoreMetrics {
  // version/upload metadata entries traversed synchronously by POST /backups
  // (the full metadata serialization is deferred, so this stays at zero)
  createBackupVersionScans: number;
  // chunk entries examined by foreground reclaim calls (candidate set, not the map)
  reclaimCandidateScans: number;
}
