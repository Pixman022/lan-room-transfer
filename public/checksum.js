// Small files use native WebCrypto. Large Blob/File inputs are hashed in
// bounded slices with the vendored, pinned js-sha256 implementation.
// The receiver still retains the complete verified Blob for manual Save.
export const WEBCRYPTO_BLOB_LIMIT = 8 * 1024 * 1024;
const DIGEST_SLICE_BYTES = 1024 * 1024;

export async function createIncrementalSha256() {
  const { sha256 } = await import('./vendor/js-sha256/core.mjs');
  return sha256.create();
}

// Cancellation is cooperative: a pending read/native digest may finish,
// but never begin another read or publish a result for an obsolete job.
export async function sha256Hex(blobOrBuffer, isCurrent = () => true) {
  const check = () => { if (!isCurrent()) throw new Error('SHA-256 cancelled'); };
  check();
  if (!(blobOrBuffer instanceof ArrayBuffer) && blobOrBuffer.size > WEBCRYPTO_BLOB_LIMIT) {
    const hash = await createIncrementalSha256();
    check();
    for (let offset = 0; offset < blobOrBuffer.size; offset += DIGEST_SLICE_BYTES) {
      const end = Math.min(offset + DIGEST_SLICE_BYTES, blobOrBuffer.size);
      check();
      const buffer = await blobOrBuffer.slice(offset, end).arrayBuffer();
      check();
      if (buffer.byteLength !== end - offset) throw new Error('SHA-256 slice length mismatch');
      hash.update(new Uint8Array(buffer));
    }
    check();
    return hash.hex();
  }
  const buffer = blobOrBuffer instanceof ArrayBuffer ? blobOrBuffer : await blobOrBuffer.arrayBuffer();
  check();
  const bytes = new Uint8Array(await crypto.subtle.digest('SHA-256', buffer));
  check();
  return Array.from(bytes, byte => byte.toString(16).padStart(2, '0')).join('');
}

export function isSha256Hex(value) {
  return typeof value === 'string' && /^[a-f0-9]{64}$/.test(value);
}

export async function verifySha256(blobOrBuffer, expected, isCurrent) {
  return isSha256Hex(expected) && (await sha256Hex(blobOrBuffer, isCurrent)) === expected;
}
