# Optional streaming receive — prototype and integration gates

Status: experimental QA-mode sender and receiver controllers integrated. Default Receive and Receive All still buffer the verified Blob. In QA tabs with a supported native file picker and explicitly negotiated peer capability, single-file '接收并保存（测试）' is available. A QA mirror can delegate one selected file handle to a QA transport owner; never persist or republish it. No production-default switch or automatic fallback.

## Transactional write contract

The future explicit "save as file" action must call showSaveFilePicker in
its own user gesture (HTTPS and feature detection), then open
createWritable({keepExistingData:false, mode:'exclusive'}) if supported.
Do not persist file handles or room data. Same-origin handle delegation is one transient structured clone on an owner-specific BroadcastChannel, not the room snapshot/action channel. Browser origin is the existing trust boundary, not per-tab secrecy. The browser usually stages writes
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

1. **Implemented:** explicit version-1 `stream-hello` / `stream-capability` handshake on a verified ordered DataChannel, sender must be in QA mode. No automatic capability broadcast or stream request. Ordinary clients unchanged. The QA receiver checks capability via explicit button, calls picker in its own click, rechecks source/room/queue after permission and opens the writer before sending the request. Dismissal does not initiate transfer.
2. **Implemented:** positive monotonically increasing safe-integer attempt per peer/channel, scope all stream controls by version/attempt/offer/file. A 12-byte binary header (LRS1 magic and unsigned 64-bit attempt, limited to safe integers) scopes each frame; payload remains 16 KiB. Initial 512 KiB credit, cumulative completed-write acknowledgments, reject stale/decreasing/duplicate/out-of-range/unaligned credit. Enforce credit before reading, DataChannel buffer cap including header, and existing route checks (also after capacity waits). Do not overlap stream and raw outgoing transfers on the same channel. Reject additional DataChannels on the same peer connection; no channel may inherit another channel's ready or stream sequence. Receiver decodes only inside the negotiated attempt, ignores unrelated legacy controls, waits for the matching ordered terminal before releasing the receive queue, and drops the peer if terminal is not received by the watchdog. No cloud relay.
3. **Implemented:** 30-second blocked-credit/buffer timeout and cancel via matching stream control; stale controls cannot cancel another stream. Existing withdrawal cancels the task; current channel/peer/path checks stop stale sends. Receiver monitors request/data/write progress, cancels before commit and waits for actual writer outcome. Room exit, withdrawal, channel failure and signal recovery stop the stream; a missing terminal causes peer removal rather than mixing frames. No partial byte resume.
4. **Implemented in QA:** any supported QA mirror can initiate native selection if its owner is also QA-enabled. The selected handle is cloned once to the current owner-specific same-origin channel, scoped by owner tab, room exit revision, channel ID, exact file metadata and a one-use picker revision. The owner requires an already-granted readwrite permission (never prompts in the background), rechecks after awaits, opens an exclusive writer and uses the existing stream lifecycle. A closed selecting tab does not stop the owner after delegation. No handles/writables are stored or rebroadcast. Owner loss still requires explicit reselection and destination inspection; no automatic stream retry, permission reuse or Blob conversion. A pending native writer remains a gate until its actual outcome, even after disconnect/leave. Native external-file permission delegation and crash semantics remain field gates.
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
native picker or real physical P2P test. Normal Save UX and CSP unchanged. The actual QA sender and receiver controllers have ordered fake DataChannel tests with slow and cancelled writes, independent sink hash, ordinary queued receive, picker dismissal, room-exit race and signal recovery. The native Chromium OPFS fixture also exercises actual QA receive buttons/controller and real same-origin OPFS handle delegation from a second tab, with a mocked picker and synthetic ordered sender; existing bytes and independently verified output are checked. Pagehide is not a terminal barrier (BFCache is possible); missing terminal drops the old peer before another raw transfer. Native dialog and real WebRTC remain unverified. This is not actual WebRTC payload delivery or native picker proof.

References:
- https://developer.mozilla.org/en-US/docs/Web/API/FileSystemFileHandle/createWritable
- https://developer.mozilla.org/en-US/docs/Web/API/Window/showSaveFilePicker

Reference for same-origin handle serialization and permission checks: https://developer.chrome.com/docs/capabilities/web-apis/file-system-access and https://developer.mozilla.org/en-US/docs/Web/API/FileSystemHandle/queryPermission .
