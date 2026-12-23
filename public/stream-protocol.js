// Experimental v1 wire helpers. File bytes and credit travel only on the
// already verified P2P DataChannel. No server-side file state.
export const STREAM_VERSION = 1;
export const STREAM_RESUME_VERSION = 1;
export const STREAM_CHUNK_BYTES = 16 * 1024;
export const STREAM_WINDOW_BYTES = 512 * 1024;
export const STREAM_HEADER_BYTES = 12;
const STREAM_MAGIC = 0x4c525331; // "LRS1"

export function validStreamAttempt(value) {
  return Number.isSafeInteger(value) && value > 0;
}
export function sameStreamAttempt(message, scope) {
  return message.version === STREAM_VERSION && message.attempt === scope.attempt &&
    message.offerId === scope.offerId && message.fileId === scope.fileId;
}

// Every framed binary packet has a connection-scoped monotonic attempt ID.
// Never interpret a normal file's raw bytes as stream frames: decode only
// within the corresponding negotiated receive attempt.
export function encodeStreamFrame(attempt, payload) {
  if (!validStreamAttempt(attempt) || !(payload instanceof ArrayBuffer) ||
      payload.byteLength < 1 || payload.byteLength > STREAM_CHUNK_BYTES) throw Error('invalid stream frame');
  const frame = new ArrayBuffer(STREAM_HEADER_BYTES + payload.byteLength);
  const header = new DataView(frame);
  header.setUint32(0, STREAM_MAGIC);
  header.setBigUint64(4, BigInt(attempt));
  new Uint8Array(frame, STREAM_HEADER_BYTES).set(new Uint8Array(payload));
  return frame;
}
export function decodeStreamFrame(frame, attempt) {
  if (!validStreamAttempt(attempt) || !(frame instanceof ArrayBuffer) ||
      frame.byteLength <= STREAM_HEADER_BYTES ||
      frame.byteLength > STREAM_HEADER_BYTES + STREAM_CHUNK_BYTES) return null;
  const header = new DataView(frame);
  if (header.getUint32(0) !== STREAM_MAGIC || header.getBigUint64(4) !== BigInt(attempt)) return null;
  // Borrow only until push() takes its own snapshot for hashing and writing.
  return new Uint8Array(frame, STREAM_HEADER_BYTES);
}

export function createStreamSendWindow(size, offset = 0) {
  if (!Number.isSafeInteger(size) || size < 0) throw Error('invalid stream size');
  if (!Number.isSafeInteger(offset) || offset < 0 || offset > size ||
      (offset !== size && offset % STREAM_CHUNK_BYTES !== 0)) throw Error('invalid stream offset');
  let sent = offset, written = offset;
  const credit = () => Math.min(STREAM_WINDOW_BYTES - (sent - written), size - sent);
  return {
    get sent() { return sent; },
    get written() { return written; },
    get credit() { return credit(); },
    recordSent(bytes) {
      const expected = Math.min(STREAM_CHUNK_BYTES, size - sent);
      if (expected <= 0 || bytes !== expected || bytes > credit()) throw Error('stream credit exceeded');
      sent += bytes;
    },
    acknowledge(value) {
      // Absolute completed-write count. Duplicates/stale, out-of-range,
      // fractional and non-frame-boundary counts never create credit.
      if (!Number.isSafeInteger(value) || value <= written || value > sent ||
          (value !== size && value % STREAM_CHUNK_BYTES !== 0)) return false;
      written = value;
      return true;
    },
  };
}
