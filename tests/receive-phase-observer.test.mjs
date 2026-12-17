import assert from 'node:assert/strict';
import test from 'node:test';
import {createReceivePhaseObserver} from './receive-phase-observer.mjs';

test('phases exclude connection, stall, reconnect, and first frame from per-attempt payload rate', () => {
  let t = 0;
  const o = createReceivePhaseObserver(() => t);
  o.join(); t = 7; o.admitted(); t = 20; o.ready();
  o.arm(); t = 30; o.request(); t = 35; o.bytes(16384); t = 45; o.bytes(16384);
  t = 1045; o.suspend(); t = 1046; o.bytes(16384); // a stray frame may never extend an attempt
  t = 12045; o.admitted(); o.ready(); // reconnect must not overwrite initial pair timing
  t = 12055; o.request(); t = 12065; o.bytes(16384); t = 12085; o.bytes(16384);
  t = 12090; o.end(); t = 12100; o.saved();
  assert.deepEqual(o.snapshot(), {
    pairStartToRoomMs: 7, roomToVerifiedMs: 13, fileEndToSaveReadyMs: 10,
    attempts: [{
      requestToFirstPayloadMs: 5, acceptedBytesThisAttempt: 32768, payloadMs: 10, maxInterFrameGapMs: 10,
      activePayloadMiBps: 1.563, lastPayloadToPauseMs: 1000, pauseToNextRequestMs: 11010,
      lastPayloadToFileEndMs: null,
    }, {
      requestToFirstPayloadMs: 10, acceptedBytesThisAttempt: 32768, payloadMs: 20, maxInterFrameGapMs: 20,
      activePayloadMiBps: 0.781, lastPayloadToPauseMs: null, pauseToNextRequestMs: null,
      lastPayloadToFileEndMs: 5,
    }],
  });
});

test('empty, one frame and same-clock-tick completion do not invent throughput', () => {
  let t = 1;
  const o = createReceivePhaseObserver(() => t);
  o.arm(); o.request(); t = 2; o.end(); t = 3; o.saved();
  assert.equal(o.snapshot().attempts[0].requestToFirstPayloadMs, null);
  assert.equal(o.snapshot().attempts[0].activePayloadMiBps, null);
  o.arm(); o.request(); t = 4; o.bytes(16384);
  assert.equal(o.snapshot().attempts[0].activePayloadMiBps, null);
  o.bytes(16384); o.end(); o.saved();
  assert.equal(o.snapshot().attempts[0].payloadMs, 0);
  assert.equal(o.snapshot().attempts[0].activePayloadMiBps, null);
});
