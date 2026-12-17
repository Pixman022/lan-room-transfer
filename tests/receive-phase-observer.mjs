// Test fixture only, in one receiver's monotonic clock. Never exports raw
// timestamps, identities, names, IPs, hashes or device information. The byte
// counts refer only to synthetic test fixtures, not user files.
export function createReceivePhaseObserver(now = () => performance.now()) {
  let join, room, ready, attempts, end, saved;
  const duration = (a, b) => a == null || b == null || b < a ? null : Math.round((b - a) * 100) / 100;
  function current() { return attempts?.at(-1); }
  return {
    join() { join = now(); room = ready = null; },
    admitted() { if (join != null && room == null) room = now(); },
    ready() { if (room != null && ready == null) ready = now(); },
    arm() { attempts = []; end = saved = null; },
    request() {
      if (!attempts || attempts.length >= 4) return;
      const at = now(), prior = current();
      if (prior?.suspendedAt != null) prior.nextRequest = at;
      attempts.push({request: at, received: 0, afterFirst: 0, maxFrameGapMs: null});
      end = saved = null;
    },
    bytes(length) {
      const a = current();
      if (!a || a.suspendedAt != null || length <= 0) return;
      a.received += length;
      if (a.first != null) a.afterFirst += length;
      const at = now();
      if (a.last != null) a.maxFrameGapMs = Math.max(a.maxFrameGapMs ?? 0, at - a.last);
      a.first ??= at;
      a.last = at;
    },
    suspend() { const a = current(); if (a && a.suspendedAt == null) a.suspendedAt = now(); },
    end() { end = now(); },
    saved() { saved = now(); },
    snapshot() {
      return {
        pairStartToRoomMs: duration(join, room),
        roomToVerifiedMs: duration(room, ready),
        fileEndToSaveReadyMs: duration(end, saved),
        attempts: (attempts ?? []).map((a, i, all) => {
          const payloadMs = duration(a.first, a.last);
          return {
            requestToFirstPayloadMs: duration(a.request, a.first),
            acceptedBytesThisAttempt: a.received,
            payloadMs,
            maxInterFrameGapMs: a.maxFrameGapMs == null ? null : Math.round(a.maxFrameGapMs * 100) / 100,
            // First-byte to last-byte interval represents only bytes after
            // the first frame. Zero/tiny/one-tick transfers have no valid rate.
            activePayloadMiBps: payloadMs > 0 && a.afterFirst > 0
              ? Math.round((a.afterFirst * 1000 / (1048576 * payloadMs)) * 1000) / 1000 : null,
            lastPayloadToPauseMs: duration(a.last, a.suspendedAt),
            pauseToNextRequestMs: duration(a.suspendedAt, a.nextRequest),
            lastPayloadToFileEndMs: i === all.length - 1 ? duration(a.last, end) : null,
          };
        }),
      };
    },
  };
}
