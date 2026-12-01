import * as crypto from "crypto";

/**
 * Deterministic test-data generator. A block is fully described by (seed, size),
 * so the demo can regenerate expected content anywhere (e.g. after restore) and
 * verify byte-for-byte equality without shipping fixtures around.
 */
export function block(seed: string, size: number): Buffer {
  const out = Buffer.alloc(size);
  let offset = 0;
  let counter = 0;
  while (offset < size) {
    const h = crypto.createHash("sha256").update(`${seed}:${counter}`).digest();
    const n = Math.min(h.length, size - offset);
    h.copy(out, offset, 0, n);
    offset += n;
    counter++;
  }
  return out;
}

export function sha256Hex(buf: Buffer): string {
  return crypto.createHash("sha256").update(buf).digest("hex");
}

/** Object-level digest as defined by the gateway: sha256 over concatenated part hashes. */
export function objectDigest(parts: Buffer[]): string {
  return crypto
    .createHash("sha256")
    .update(parts.map((p) => sha256Hex(p)).join(""))
    .digest("hex");
}
