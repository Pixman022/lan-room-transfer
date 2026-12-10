# Optional streaming receive — prototype and integration gates

Status: test-only. The existing app still buffers the complete receive Blob.
`public/stream-receive.js` is not imported by the application and the server
does not serve it. No production UI, file picker, permission request, or
transport-protocol change is introduced here.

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

## Future protocol integration (not implemented)

1. Negotiate a versioned stream-credit capability on a verified P2P channel;
   only send a stream request when both peers opt in and the writer is open.
   Existing/unsupported clients keep the existing Blob path. A canceled
   picker must not initiate transfer or automatically switch modes.
2. Use an attempt ID scoped to peer/offer/file, initial 512 KiB credit and
   cumulative written bytes. Sender must enforce remaining credit *and*
   existing DataChannel bufferedAmount limit and route checks. Reject stale,
   decreasing or beyond-sent acknowledgments; credit cannot exceed window.
   Keep one active transfer per receiver. Control/bytes remain P2P.
3. Add a bounded progress timeout for credit waits and write stalls; cancel,
   withdrawal, failure and disconnect must unwind sender and writer. No
   unbounded queue of write promises. No partial byte resume.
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
native picker or real physical P2P test. Production application assets,
CSP, protocol and Save UX unchanged.

References:
- https://developer.mozilla.org/en-US/docs/Web/API/FileSystemFileHandle/createWritable
- https://developer.mozilla.org/en-US/docs/Web/API/Window/showSaveFilePicker
