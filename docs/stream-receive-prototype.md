# Optional streaming receive — prototype and integration gates

Status: receiver is test-only; QA-only sender protocol is wired into the existing verified DataChannel. The existing normal app still buffers the complete receive Blob.
`public/stream-receive.js` remains unserved and is not imported by app.js. No production UI or file picker is exposed.

## Transactional write contract

The future explicit "save as file" action must call showSaveFilePicker in
its own user gesture (HTTPS and feature detection), then open
createWritable({keepExistingData:false, mode:'exclusive'}) if supported.
Do not persist file handles or room data. The browser usually stages writes
until close; abort and cleanup errors must be surfaced, not assumed successful.
A newly selected filename may leave an empty placeholder even after abort.
Never delete an existing user's file to clean up a failed attempt.

The prototype accepts a pre-opened writable, declared byte size, and ordered
ArrayBuffer frames of exactly 16 KiB except the last. It copies each frame,
independently hashes it once, serializes writes, and retains at most 512 KiB
accepted-but-not-confirmed data (32 frames). Credits are based on *successful*
writes, not receipt. Reject malformed, oversized, excess-credit, or extra
frames; do not silently fall back to unbounded memory. This bound is on the
prototype's application queue, not browser/OS buffers or total RAM.

Only after exact size, valid matching SHA-256, and all write promises complete
does the module call close. Before this boundary cancel, mismatch, write
error, or room/peer invalidation must abort; abort failure is reported as
cleanup uncertainty. Once close has started, cancel must wait for its actual
result. Failure never means verified/saved. No unverified Save URL is created.

## Protocol integration progress

1. **Implemented, sender only:** explicit version-1 `stream-hello` / `stream-capability` handshake on a verified ordered DataChannel, sender must be in QA mode. No automatic capability broadcast or stream request. Ordinary clients unchanged. Receiver integration must open the writer before issuing `stream-request`; picker cancellation must not initiate transfer or fallback.
2. **Implemented, sender only:** positive monotonically increasing safe-integer attempt per peer/channel, scope all stream controls by version/attempt/offer/file. A 12-byte binary header (LRS1 magic and unsigned 64-bit attempt, limited to safe integers) scopes each frame; payload remains 16 KiB. Initial 512 KiB credit, cumulative completed-write acknowledgments, reject stale/decreasing/duplicate/out-of-range/unaligned credit. Enforce credit before reading, DataChannel buffer cap including header, and existing route checks (also after capacity waits). Do not overlap stream and raw outgoing transfers on the same channel. Reject additional DataChannels on the same peer connection; no channel may inherit another channel's ready or stream sequence. Receiver must decode only inside the negotiated attempt and enforce a terminal control barrier before switching to normal raw mode. No cloud relay.
3. **Implemented, sender only:** 30-second blocked-credit/buffer timeout and cancel via matching stream control; stale controls cannot cancel another stream. Existing withdrawal cancels the task; current channel/peer/path checks stop stale sends. Receiver-side write watchdog, UI/cancel/leave integration and native writer lifetime remain pending. No partial byte resume.
4. All same-device tabs remain equivalent. The file picker requires its
   originating tab's user gesture; either safely transfer a permission handle
   to the owner or arrange ownership first. Never claim all browsers support
   handle transfer. Closing the owner before commit aborts/restarts from zero
   only with valid permission; otherwise request explicit reselection. Other
   tabs must distinguish saved-on-disk status from Blob Save link; leave-all
   aborts active writes. Do not auto-delete preexisting user files. Commit
   race and browser crash semantics need real tests.
5. Treat native picker permissions, quota/disk full, existing file overwrite,
   browser shutdown, OS file and permission recovery as release gates.
   Receive All remains Blob mode unless separate multi-file destination UX
   is designed and approved.

## Tests and limits

Node tests simulate a slow/failing writer, fixed-size frames, over-credit,
wrong checksum, empty file, cancellation during drain and commit, abort/close
errors, 33/64/100 MiB independent sink hashes. Real Chromium test uses an
isolated OPFS file (origin-private filesystem) to verify that an existing
file's bytes survive cancel and bad digest, and that successful close commits
the exact expected file bytes. It removes its test fixture. It is not a
native picker or real physical P2P test. Production Save UX and CSP unchanged. The QA-only sending controller has automated tests linking its actual framed send/credit path to the unserved receiver prototype via an ordered fake DataChannel; tests cover slow writes, one source read per frame, valid independent sink hash, stale credit/cancel, replay, timeout and legacy fallback. This is not actual WebRTC payload delivery or native picker proof.

References:
- https://developer.mozilla.org/en-US/docs/Web/API/FileSystemFileHandle/createWritable
- https://developer.mozilla.org/en-US/docs/Web/API/Window/showSaveFilePicker
