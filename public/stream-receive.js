// EXPERIMENTAL: used only by explicitly negotiated QA-mode receives.
// Caller must supply a newly opened, uncommitted FileSystemWritableFileStream
// (keepExistingData:false) and negotiate receiver credit before accepting bytes.
import { createIncrementalSha256, snapshotSha256Hex, isSha256Hex } from './checksum.js';

import { STREAM_CHUNK_BYTES, STREAM_WINDOW_BYTES } from './stream-protocol.js';
export { STREAM_CHUNK_BYTES, STREAM_WINDOW_BYTES };
// Local write optimization only: unchanged wire frame and credit window.
export const STREAM_WRITE_BATCH_BYTES = 128 * 1024;

// Browser storage exceptions are not consistent across platforms. Classify
// only known DOMException names; never infer disk-full from localized text
// or export filenames, paths, or native exception messages.
export function streamStorageErrorCode(error) {
  switch (error?.name) {
    case 'QuotaExceededError': return 'storage-quota';
    case 'NotAllowedError': case 'SecurityError': return 'storage-permission';
    case 'NotFoundError': return 'storage-missing';
    case 'NoModificationAllowedError': return 'storage-locked';
    case 'AbortError': return 'storage-aborted';
    default: return 'storage-io';
  }
}

// One sequential writer, bounded application-level pending data, independent
// checksum. No file picker, wire protocol, automatic disk fallback or handoff.
export function createStreamReceiver({size, writable, onWritten = () => {}, onFailure = () => {}}) {
  if (!Number.isSafeInteger(size) || size < 0) throw Error('invalid stream size');
  if (!writable || ['write','close','abort'].some(key => typeof writable[key] !== 'function')) {
    throw Error('transactional writable required');
  }
  let phase = 'receiving', accepted = 0, written = 0, peakPending = 0;
  let hash = createIncrementalSha256(), running = false;
  const stagingCapacityBytes = Math.min(size, STREAM_WINDOW_BYTES);
  let ring = null, writeCalls = 0, maxWriteBytes = 0;
  const writeMetrics = () => ({writeCalls, maxWriteBytes, stagingCapacityBytes,
    stagingOwnedBytes:ring?.byteLength ?? 0});
  let resolveResult;
  const result = new Promise(resolve => { resolveResult = resolve; });
  let pausePromise = null, resolvePause = null, checkpoint = null;
  let failure = null, cleanupState = 'not-started', cleanupFailureCode = null;
  const active = () => ['receiving','draining','pausing','paused'].includes(phase);
  const pending = () => accepted - written;
  const credit = () => phase === 'receiving'
    ? Math.min(STREAM_WINDOW_BYTES - pending(), size - accepted) : 0;
  function settle(status, reason = null) {
    phase = status;
    ring = null;
    hash = null;
    if (status === 'saved') cleanupState = 'not-required';
    // Compatibility with existing native fixture consumers: the old
    // cleanupError field is retained, but never contains exception text.
    resolveResult({status, reason, failure, cleanupState, cleanupFailureCode,
      cleanupError:cleanupFailureCode, accepted, written, peakPending, ...writeMetrics()});
  }
  async function stop(status, reason, cause = null) {
    if (!active() && phase !== 'committing') return result;
    phase = 'aborting';
    failure = cause;
    cleanupState = 'pending';
    resolvePause?.(null);
    resolvePause = null;
    checkpoint = null;
    // An in-flight writer may still own its view until that write settles.
    ring = null;
    hash = null;
    // Signal the transport immediately; a native abort can take much longer.
    // A failed observer must not prevent an abort or change its result.
    if (failure) { try { onFailure(failure); } catch { /* best effort */ } }
    // Native abort may wait for an outstanding write or fail on an errored
    // stream. Never claim rollback was confirmed when abort rejected.
    try { await writable.abort(); cleanupState = 'confirmed'; }
    catch (err) { cleanupState = 'unconfirmed'; cleanupFailureCode = streamStorageErrorCode(err); }
    settle(status, reason);
    return result;
  }
  async function drain() {
    if (running) return;
    running = true;
    let stage = 'write';
    try {
      while (active() && pending() > 0) {
        stage = 'write';
        // Never reuse any byte until the write promise resolves. Credit
        // includes this in-flight range, so push cannot overwrite its view.
        const start = written % stagingCapacityBytes;
        const length = Math.min(pending(), stagingCapacityBytes - start, STREAM_WRITE_BATCH_BYTES);
        const chunk = ring.subarray(start, start + length);
        writeCalls++;
        maxWriteBytes = Math.max(maxWriteBytes, length);
        await writable.write(chunk);
        if (!active()) return;
        written += length;
        // Absolute acknowledged bytes; never grant credit for queued bytes.
        stage = 'controller';
        onWritten(written);
      }
      if (phase === 'pausing') {
        stage = 'checkpoint';
        if (accepted !== written) throw Error('incomplete pause');
        checkpoint = Object.freeze({offset:written, prefixSha256:snapshotSha256Hex(hash)});
        phase = 'paused';
        resolvePause(checkpoint);
        resolvePause = null;
      } else if (phase === 'draining') {
        stage = 'integrity';
        if (written !== size) throw Error('incomplete write');
        // Commit is a one-way boundary. Once close has been invoked, a
        // concurrent cancel must wait for its true result, not claim rollback.
        phase = 'committing';
        stage = 'commit';
        await writable.close();
        settle('saved');
      }
    } catch (err) {
      if (active() || phase === 'committing') {
        const code = stage === 'write' || stage === 'commit' ? streamStorageErrorCode(err) : 'stream-internal';
        await stop('failed', code, {stage, code});
      }
    } finally { running = false; }
  }
  function push(buffer) {
    if (phase !== 'receiving') return false;
    // Exact frame sizes bound both bytes and protocol processing work.
    // No zero-byte frames, no unnegotiated over-window traffic.
    const expected = Math.min(STREAM_CHUNK_BYTES, size - accepted);
    if (!(buffer instanceof ArrayBuffer || buffer instanceof Uint8Array) || expected <= 0 ||
        buffer.byteLength !== expected || buffer.byteLength > credit()) {
      void stop('failed', 'invalid frame or receiver credit exceeded', {stage:'frame',code:'invalid-frame'});
      return false;
    }
    try {
      // Allocate lazily so an empty receive allocates no ring. Copy once
      // into a reusable private staging buffer, independent of caller views.
      ring ??= new Uint8Array(stagingCapacityBytes);
      const bytes = buffer instanceof ArrayBuffer ? new Uint8Array(buffer) : buffer;
      const start = accepted % stagingCapacityBytes;
      const first = Math.min(bytes.byteLength, stagingCapacityBytes - start);
      ring.set(bytes.subarray(0, first), start);
      hash.update(ring.subarray(start, start + first));
      if (first < bytes.byteLength) {
        ring.set(bytes.subarray(first), 0);
        hash.update(ring.subarray(0, bytes.byteLength - first));
      }
      accepted += bytes.byteLength;
      peakPending = Math.max(peakPending, pending());
      void drain();
      return true;
    } catch (err) {
      void stop('failed', 'stream-internal', {stage:'frame',code:'stream-internal'});
      return false;
    }
  }
  // Freeze input immediately, finish only already accepted writes, then
  // attest the exact disk prefix. No write, credit or close while paused.
  function pause() {
    if (phase === 'paused') return Promise.resolve(checkpoint);
    if (phase === 'pausing') return pausePromise;
    if (phase !== 'receiving') return Promise.resolve(null);
    phase = 'pausing';
    pausePromise = new Promise(resolve => { resolvePause = resolve; });
    void drain();
    return pausePromise;
  }
  function resume() {
    if (phase !== 'paused' || accepted !== written) return false;
    phase = 'receiving';
    checkpoint = pausePromise = null;
    return true;
  }
  function finish(expectedHash) {
    if (phase !== 'receiving') return result;
    try {
      if (accepted !== size || !isSha256Hex(expectedHash) || hash.hex() !== expectedHash) {
        return stop('failed', 'file size or SHA-256 mismatch', {stage:'integrity',code:'checksum-or-size'});
      }
      hash = null;
      phase = 'draining';
      void drain();
    } catch (err) {
      return stop('failed', 'stream-internal', {stage:'integrity',code:'stream-internal'});
    }
    return result;
  }
  function cancel(reason = 'cancelled') {
    return active() ? stop('cancelled', reason) : result;
  }
  return {push, pause, resume, finish, cancel, result, get phase() {return phase;},
    get credit() {return credit();},
    get stats() {return {accepted, written, pendingBytes:active() ? pending() : 0, peakPending, failure, cleanupState, cleanupFailureCode, ...writeMetrics()};}};
}
