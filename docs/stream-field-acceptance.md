# QA stream receive — physical-device acceptance

**Current isolated QA status (2026-12-24):** Live `f65ff78566896e5926d9182c9f299d81121a5f75` at https://samewave-recovery-test.onrender.com/?qa=1. Use this separate test site on both endpoints, not the official or legacy site. Streaming is an opt-in experimental feature, not publicly released. Automated controller/OPFS evidence is not physical acceptance. Use two supported desktop browsers (start Chrome/Edge), real files with known sizes and SHA-256, a separate disposable destination directory, and a trusted local network. Do not overwrite valuable data. Never share private paths, room tokens, full debug traces or actual files in an issue. The normal Receive and Receive All remain memory/Blob mode.

## Required first pass

- S01: sender and receiver QA enabled; share a small nonempty file. Wait for file direct-ready. Receiver clicks 检测流式支持, then 接收并保存（测试）, picks a disposable destination. Require 校验通过，已保存到设备. Independently compare the saved file bytes/size and SHA-256 to source. No Save link.
- S02: repeat with empty file and non-aligned file (e.g. 8 MiB + 19 bytes). Verify actual local file exists, size and SHA match.
- S03: transfer 100 MiB, then 500 MiB and 1 GiB only if S01/S02 pass and disk capacity/device permit. Record elapsed wall time, platform/browser version, size, exact SHA, process memory if observable and ordinary redacted diagnostic stream. Do not equate pending window (512 KiB) with total memory.
- S04: dismiss picker. No stream request, no job, no fallback. Retry with explicit selection. For existing disposable sentinel file, cancel while receiving and independently compare sentinel hash; if a new destination was chosen, an empty placeholder may remain. Never delete an existing file automatically.
- S05: queue a normal file during stream transfer, cancel stream, verify ordered terminal/cleanup then ordinary file begins and saves correctly. Separately interrupt a live stream while the source and receiver pages stay open; restore the same trusted Wi-Fi without reloading. A compatible, eligible stream can resume from a nonzero verified checkpoint on a freshly verified channel; unsupported or exhausted recovery, lost writer/source or uncertain cleanup requires explicit action. Verify the same job and final saved-file SHA-256. Do not label a byte-zero restart as resume, or a deliberately induced disconnect as natural interruption. After a local write failure, ordinary fallback is manual, starts from byte zero, and is only offered when cleanup is confirmed and the same current source and verified route remain available. No silent fallback.
- S06: two same-profile QA tabs on receiver. Select target in second tab and authorize. Verify owner can open the delegated handle without a background prompt. Close selecting tab after transfer begins; other tab still receives and saved file hash matches. Repeat with owner closure: surviving tab does not silently restart or claim saved; inspect target, reselect if required. Explicit Leave exits all tabs and aborts unfinished writes.
- S07: denied/revoked permission, unsupported picker and legacy non-QA sender. No background prompt, no unverified file commit or silent Blob retry. Explicit ordinary Receive continues for supported normal flow.

## Evidence template

- Date/time, deployed commit, case ID, device OS/browser versions, result PASS/FAIL/BLOCKED.
- Source bytes and independently computed source SHA-256; saved bytes and SHA-256 (or sentinel before/after for cancel).
- Ordinary diagnostics before/after, particularly receive.recent[].stream fields: writtenBytes, peakPendingBytes, saved, cleanupUncertain.
- Elapsed wall time, observations and whether a real native permission dialog was used. Redact filenames/paths and other identifiers.

Windows PowerShell 5.1 (replace both paths locally):
```powershell
Get-Item -LiteralPath 'C:\test\source.bin','C:\test\received.bin' | Select-Object Name,Length
Get-FileHash -Algorithm SHA256 -LiteralPath 'C:\test\source.bin','C:\test\received.bin'
```
For macOS use shasum -a 256; Linux use sha256sum. Compare exact bytes and digests; a UI success label alone is not sufficient.

Do not close B02/B03/B04 or issue #21/#26 based solely on automated runs. Cross-browser physical, mobile, background/lock, network handover, actual 0-byte save and previously missing provenance remain open. ICE issue #6 remains deferred.

## Current automated evidence and remaining physical gates (2026-12-24)

- Current QA naming release `f65ff785`: [full exact-head CI 4/4](https://github.com/Pixman022/samewave/actions/runs/51494612025) and verified Live `dep-dcm8v3p42hec73do3tc0` with new console/download names. The only runtime changes from `b6c24769` are visible diagnostic naming; targeted tests verify both ordinary and approved full export, and real Chromium normal diagnostic download. The release does not expand physical test coverage or streaming availability.
- Prior QA candidate `b6c24769`: [standard suite 4/4](https://github.com/Pixman022/samewave/actions/runs/51484835724) and [destination-error regression 2/2](https://github.com/Pixman022/samewave/actions/runs/51484835879). These cover ordinary compatibility, guarded retry, bilingual destination status, and resource cleanup, not an actual OS picker.
- The prior QA candidate's integrated parent `b3d45863455028cfd7d2af36aa5d15993da1f95e`: [strict integration matrix 7/7](https://github.com/Pixman022/samewave/actions/runs/51481757535) verifies same-host native RTC, mixed versions, controlled interruption recovery and 100/500/1024 MiB browser-private OPFS readback/SHA-256. This matrix was run at the parent revision, not rerun as a separate strict matrix on `b6c24769` or `f65ff785`.
- Earlier [native 4 GiB OPFS run](https://github.com/Pixman022/samewave/actions/runs/51228095455) verified browser-private storage and independent readback. It did **not** test a real OS file chooser, a user-picked folder, permission handling, overwrite behavior or phone limits. A 512 KiB pending window is not total browser memory.

Still required before public streaming release: real selected-directory saves with actual file size/SHA-256 and cancellation checks; naturally occurring interruption on separate real LAN devices; iOS Safari ordinary Save (including zero-byte) and background/lock-screen behavior. Test deliberate Wi-Fi interruption separately from natural failures; do not claim that inability to establish a verified direct route is a pass. Record BLOCKED when hardware or picker support is unavailable, without changing the route policy. Ordinary public receive remains independent of experimental streaming; no public streaming controls until explicitly approved and field gates are addressed.

## Historical automated browser evidence boundaries

Native Chromium RTCDataChannel test transfers synthetic bytes over real same-host SCTP/DTLS with production framing, credit, checksum and OPFS writer helpers. It does not grant app path permission. A separate actual app signalling/path attempt uses unmodified policy and only tests payload if both endpoints report verified ready; APP_RTC_BLOCKED is not success. Firefox/WebKit CI tests real browser downloads through the actual receive controller with synthetic peer/frames and unavailable picker; this is neither Safari/iOS physical-device acceptance nor real Firefox/WebKit ICE verification. Retain S01-S07 as physical release gates.

PR #89 exact-head push/PR CI #48692581790/#48692587248 both recorded APP_RTC_RESULT passed with actual app signalling and masked-host-p2p, actual 8,388,627-byte stream write (independent SHA-256, pending peak 507,904/524,288 B) and subsequent normal download. Same-host and mocked native picker only. This improves automated evidence, not physical S01-S07 status.
