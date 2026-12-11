# QA stream receive — physical-device acceptance

Status: automated controller/OPFS evidence is not physical acceptance. Use the latest verified Live version at https://lan-room-transfer.onrender.com/?qa=1 on both endpoints. Use two supported desktop browsers (start Chrome/Edge), real files with known sizes and SHA-256, a separate disposable destination directory, and a trusted local network. Do not overwrite valuable data. Never share private paths, room tokens, full debug traces or actual files in an issue. The normal Receive and Receive All remain memory/Blob mode.

## Required first pass

- S01: sender and receiver QA enabled; share a small nonempty file. Wait for file direct-ready. Receiver clicks 检测流式支持, then 接收并保存（测试）, picks a disposable destination. Require 校验通过，已保存到设备. Independently compare the saved file bytes/size and SHA-256 to source. No Save link.
- S02: repeat with empty file and non-aligned file (e.g. 8 MiB + 19 bytes). Verify actual local file exists, size and SHA match.
- S03: transfer 100 MiB, then 500 MiB and 1 GiB only if S01/S02 pass and disk capacity/device permit. Record elapsed wall time, platform/browser version, size, exact SHA, process memory if observable and ordinary redacted diagnostic stream. Do not equate pending window (512 KiB) with total memory.
- S04: dismiss picker. No stream request, no job, no fallback. Retry with explicit selection. For existing disposable sentinel file, cancel while receiving and independently compare sentinel hash; if a new destination was chosen, an empty placeholder may remain. Never delete an existing file automatically.
- S05: queue a normal file during stream transfer, cancel stream, verify terminal/cleanup then ordinary file begins and saves correctly. Repeat with disconnect/reconnect: no automatic stream retry, choose again explicitly, hash final file.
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

## Automated browser evidence boundaries

Native Chromium RTCDataChannel test transfers synthetic bytes over real same-host SCTP/DTLS with production framing, credit, checksum and OPFS writer helpers. It does not grant app path permission. A separate actual app signalling/path attempt uses unmodified policy and only tests payload if both endpoints report verified ready; APP_RTC_BLOCKED is not success. Firefox/WebKit CI tests real browser downloads through the actual receive controller with synthetic peer/frames and unavailable picker; this is neither Safari/iOS physical-device acceptance nor real Firefox/WebKit ICE verification. Retain S01-S07 as physical release gates.

PR #89 exact-head push/PR CI #48692581790/#48692587248 both recorded APP_RTC_RESULT passed with actual app signalling and masked-host-p2p, actual 8,388,627-byte stream write (independent SHA-256, pending peak 507,904/524,288 B) and subsequent normal download. Same-host and mocked native picker only. This improves automated evidence, not physical S01-S07 status.
