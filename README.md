# Samewave — Browser-based local file sharing

Share files directly between devices on a local network, right from your browser. No app installation required.

轻松连接，自在分享。通过浏览器在同一局域网内互传文件，无需安装应用。

**[Open Samewave →](https://samewave-fxde.onrender.com/)**

## Quick start

1. Connect your devices to the same trusted local network, ensure they can access the internet, and open [Samewave](https://samewave-fxde.onrender.com/) on each device.
2. Enter the same pairing code on each device, select **Start pairing**, and wait until a direct connection is ready.
3. Share a file on one device. On the receiving device, select **Receive**, then **Save** after verification.

Samewave uses a public HTTPS signalling service to coordinate pairing. File contents travel directly between devices over an encrypted WebRTC connection, not through a server relay or cloud-file storage. Nothing needs to be installed or hosted by end users.

## Before sharing

- A pairing code is not a password. Anyone who knows or guesses it can join; use a trusted network, share codes only with intended participants, and avoid sensitive files until membership and network-safety field testing is complete.
- Pairing and verified direct connection are distinct. VPNs and unusual routing mean a physical LAN-only route is not guaranteed; if a path cannot be verified, the app does not send file bytes over it.
- Ordinary Receive retains file data in browser memory for Save until the receive cache is explicitly cleared or the page/session is lost. Available browser/device resources limit practical file sizes; no universal maximum, large-file reliability or mobile background completion is promised.
- Eligible interrupted transfers can resume from a verified byte offset while the original page and source remain available. Some interruptions require a manual retry or a new transfer. The free hosted service may take time to wake or restart, and rooms are not persistent.

## Hosted status and development (2026-12-25)

The official public entry is [samewave-fxde.onrender.com](https://samewave-fxde.onrender.com/) (ordinary Receive, not a guarantee of production-grade availability or security). Experimental streaming remains in a separate, opt-in QA candidate and is **not a publicly released feature**.

| Entry | Verified Live revision at this date | Scope |
| --- | --- | --- |
| Official public entry | [`41372c3`](https://github.com/Pixman022/samewave/commit/41372c3ed84e49ded1925164d20415f815ae429b) | Ordinary receive, bounded recovery and signalling resources, redacted close events, accessible device status and arrivals, local device blocking, six recent redacted receive outcomes |
| Isolated QA candidate | [`f65ff785`](https://github.com/Pixman022/samewave/commit/f65ff78566896e5926d9182c9f299d81121a5f75) | Experimental streaming, destination-error handling and Samewave diagnostic export names; see [QA acceptance instructions](docs/stream-field-acceptance.md) |
| Legacy entry | [`3595a57a`](https://github.com/Pixman022/samewave/commit/3595a57a1ffc1ab8313e4401cff889f70fcbee54) | [Previous URL](https://lan-room-transfer.onrender.com/) preserved for historical invitations; use the official entry for new sharing |

The earlier official shield revision `8e28970` passed [full CI 4/4](https://github.com/Pixman022/samewave/actions/runs/51730965424) and a [strict three-peer native Chromium shield gate](https://github.com/Pixman022/samewave/actions/runs/51730965462). The gate covered both transfer directions, preserving verified saves, unaffected peers, reconnection, mirrored-tab takeover and safe unblocking on the same host. Local blocking restricts this device's file exchange with the selected paired identity on updated tabs; it does not eject that identity or recover previously sent data. Refresh or close older tabs; a device joining with a new identity must be blocked again. The candidate was temporarily staged on the QA site: actual browser pairing, a synthetic signalling peer's arrival, block status in two same-profile tabs and refusal to unblock without a ready direct path were verified. This was not a real-device file-transfer test. The same revision then became Live on the official site on 2026-12-25 (HTTP 200 `/health`, six matching public assets), and the independent QA site was restored to its 2026-12-24 [experimental naming revision and CI 4/4](https://github.com/Pixman022/samewave/actions/runs/51494612025). The current official revision `41372c3` passed [full CI 4/4](https://github.com/Pixman022/samewave/actions/runs/51734872863) and became Live later on 2026-12-25. It retains the six most recent receive outcomes and an omitted-job count in ordinary redacted diagnostics; this is a diagnostic-only change, not a new recovery or file-transfer feature. The legacy entry remains compatibility-only and may display prior diagnostic names. The earlier [six-file ordinary recovery gate](https://github.com/Pixman022/samewave/actions/runs/51713809694) on `a86b32dd` verified six actual same-host browser downloads with fixture bytes and SHA-256, including a 9.25 MiB resume after three unanswered drain requests; it did not establish why an earlier real-device interruption occurred or guarantee every recovery. Health and asset checks alone do not demonstrate real-device pairing or file saves. Current hardware release gaps include real selected-directory streaming, naturally interrupted real LAN transfers, and iOS Safari ordinary Save/background behavior. The date-specific [field evidence matrix](docs/test-matrix.md) and [2026-12-10 release-hardening plan](docs/work-plan-2026-12-10.md) retain their historical evidence; #21/#26 saved-file provenance remains open and ICE #6 is deferred.

This independent repository is not part of Fresnica. GitHub hosts the source, not the running application. The developer reference, implementation details and historical test procedures below are for maintainers; the default branch need not match a pinned hosted revision. See [brand and interface](docs/orbit-pair-brand.md).

## Invite by pairing code or link

Use the same pairing code, or click the link icon next to the pairing code to copy an invitation. Opening the link only fills the input; each device still explicitly selects **Start pairing**. The URL fragment contains the room code only, not session credentials, QA/debug options or file information. A room link is not authentication, and the first entrant may create a room if it no longer exists. Share it only with intended participants.

## For developers: deploy your own service

[![Deploy to Render](https://render.com/images/deploy-to-render-button.svg)](https://render.com/deploy?repo=https://github.com/Pixman022/samewave)

This optional deployment is for maintainers hosting their own instance, not a step for using the public Samewave service. Deployment requires approval in your Render account.

This application **cannot run on GitHub Pages alone** because its Python WebSocket signalling server requires a running backend. For one public URL, keep the source on GitHub and host both the website and signalling server as one Render web service.

1. The separate repository is [Pixman022/samewave](https://github.com/Pixman022/samewave). Do not upload this project to any Fresnica repository.
2. The project source, tests, and deployment configuration are maintained in this repository.
3. Open [Deploy to Render](https://render.com/deploy?repo=https://github.com/Pixman022/samewave), authorize the repository if prompted, then review and deploy the service described in `render.yaml`.
4. Once deployed, open the exact HTTPS URL shown in **your Render dashboard**. Two devices on the same LAN should access the same URL. Do not assume any particular Render URL before it has been created.
5. Check `/health` on that HTTPS URL, then follow `docs/test-matrix.md` with two physical devices.

Render sets `RENDER_EXTERNAL_URL` automatically, which this app uses to enforce the WebSocket `Origin` check when `PUBLIC_ORIGIN` is not set. The server binds to `0.0.0.0` under Render; do not expose your local test server directly to the internet.

**Security limitation:** Publishing the signalling service exposes room lookup to the internet. Four-digit room codes are easy to guess; the current per-IP limits are not a production abuse defence. The public `/api/suggest-code` endpoint allows up to 60 requests per rolling minute per client-IP key (HTTP 429 thereafter); expired keys are periodically reclaimed. On Render, the application reads Cloudflare's overwritten `CF-Connecting-IP` header, not the proxy socket IP or potentially spoofable `X-Forwarded-For` entries; direct/local servers ignore proxy headers. Shared NATs can still group visitors under one IP; to limit idle socket and handshake abuse, successful WebSocket upgrades are also limited to 60 per visitor IP per rolling minute, and unjoined sockets are closed after 20 seconds. WebSocket application frames have a 120/minute per-connection budget and a 1,200/minute aggregate observed-IP ceiling, including invalid binary frames. This replaces the former shared 120/minute IP-only budget, which was insufficient for a ten-device signalling mesh. The 15/minute per-IP room-entry limit and other admission limits are unchanged. The in-memory limits do not prevent distributed guessing of room codes or coordinated socket floods. Also, the WebRTC route heuristic can be wrong about VPNs and complex networks. Use nonsensitive test files only until real-device security testing has passed.

The Render Free web-service plan may sleep during inactivity and wake with a delay. The GitHub repository hosts **source code**, while the public running app lives on Render. See [deployment notes](docs/deploy.md).

## Implementation reference

- Python `aiohttp` signalling server; a single **Enter Room** action for random 4-digit codes or user-defined 4–16 alphanumeric codes (case-insensitive)
- On first entry the code creates a room; subsequent users entering the same code join automatically with no approval. No separate create/join UI or administrator; provisional cap of 10 online members
- Initial 4-digit suggestion comes from currently unoccupied codes; **suggestions are not reserved** until entry. Room membership remains open while the room is live; custom codes are reusable but not permanently reserved
- **Immediate empty-room closure:** once the final online WebSocket member disconnects, the server releases that room and its code. If others remain online, a returning device can rejoin the existing room and, with a valid retained session token, resume its identity; authenticated refresh replaces the old socket instead of creating a duplicate. Each live room retains at most 100 actually disconnected member identities (oldest disconnections evicted first); a pruned identity rejoins as a new member. The 10-online-device limit and immediate empty-room deletion are unchanged. If everyone has disconnected, re-entering the same code creates a **new room and new member identity**, even if the browser still has an old token. Browser tabs that remain open can retain their own File objects across automatic reconnect. A surviving receive page can resume an eligible interrupted ordinary transfer from a verified byte offset; a new room, changed source or lost page memory does not guarantee that recovery. Each connection has a generation ID to reject stale ICE/SDP and old disconnect events.
- WebSocket offer/answer/ICE signalling only. File metadata and bytes never intentionally pass through the signal server. On unexpected socket loss, the browser now retries the same room with an exponential delay (1/2/4/8/15 seconds, capped at 15 seconds), keeps staged local files, and rebuilds peer connections when room entry succeeds. Manual exit disables retries. Active/queued ordinary downloads interrupted by unexpected signalling or RTC loss retain their receiving intent when eligible. Recovery requires the exact original offer/file metadata and a newly verified route with a fresh channel or safe ordered drain. The surviving receiver can resume from a retained, SHA-256-verified byte offset when both peers support the versioned resume protocol; older peers or unavailable prefixes can require a restart from byte zero. A mismatched prefix or invalid resume confirmation fails closed; canceled, withdrawn, missing or unverifiable jobs must not be silently restarted. Same-page interrupted receives wait at most 90 seconds for the matching verified source on each recovery episode. Repeated unsuccessful signaling reconnects do not extend that wait. An active job interrupted before receiving any resumable bytes also counts toward the existing three automatic connection-recovery attempts; untouched queued jobs do not spend an attempt solely because the signal socket was lost. Expired/exhausted jobs require explicit retry rather than being silently revived by a late catalog. Already verified downloads stay available. The aiohttp server continues to send native WebSocket ping frames (`heartbeat=25`). Because browser JavaScript cannot observe native pong frames, joined browsers also send a small **signal-only** `keepalive` every 20 seconds. One missing ACK triggers a new probe on the same open socket rather than tearing down verified P2P connections. Either matching response can settle that confirmation round; a second full missed response window or actual socket failure enters the existing safe rebuild path even if the browser never emits a native `close` event. Response windows use a monotonic clock. Ordinary diagnostics include initial misses, confirmation probes and recoveries, ACK round-trip time, watchdog callback delay, confirmed timeouts, disconnect/reconnect counters and the room-entry type, even with no other peers. A successful confirmation preserves the active receive and its bytes. This does not authorize an old peer after a real socket closure: authenticated room resume still creates a fresh server generation and re-verifies the RTC path. They also include a bounded **12-event `signalHistory`** with chronological `entry:created|joined|resumed` and `disconnect:socket-close|keepalive-timeout|keepalive-send-failed|other` values. Consecutive repeated disconnects of the same fixed type are grouped into one entry with an optional numeric `count` (for example, `{ "event": "disconnect", "value": "socket-close", "count": 16 }`), retaining the room-entry transitions that would otherwise be evicted during a prolonged network outage; the existing cumulative disconnect/reconnect counters remain unchanged. It records no room codes, names, member/session IDs, tokens, IP addresses or raw signaling data, stays in the current tab's memory, and cannot reconstruct a prior session after refresh. This does **not** guarantee instant network-loss detection: background-tab timer throttling and server-side stale-socket detection can delay it. No file metadata, room credentials or bytes are carried in the keepalive messages.
- Browser WebRTC DataChannel (`iceServers: []`); restricted P2P checks normally require a selected `host/host` ICE pair. A user-approved `local host / remote prflx` exception requires a succeeded/nominated selected pair, fully connected transport and channel, and remote `ready`. If **both** addresses are masked, remote `ready` must explicitly attest to a verified selected `host/host` pair; legacy `ready` is insufficient. All relay/srflx, public/unsupported, or mismatched visible subnet paths still fail. When signalling stays connected but ICE stalls, a bounded retry protocol re-creates the peer connection (maximum four attempts: two initial offerer-direction attempts and two reversed-direction attempts) and isolates stale SDP/ICE by attempt number. **No absolute LAN-only guarantee.**
- Friendly default **English Color + Space** name (for example `Blue Moon` or `Coral Nova`) on first visit, saved in the browser; editable on the home page or inside a room. The 144 combinations map to deterministic planet gradients, consistently displayed on local and remote devices. Old automatically generated Chinese `label-1234` defaults retain their existing migration; valid saved names, including old Color Animal names, are preserved. Name updates propagate without changing device identity. A browser refresh can restore the room using the existing single entry action. Duplicate display names across genuinely distinct members are allowed, but the room's peer list, file owner and QA labels append a short session discriminator when necessary; names are **not** identity or authentication.
- **Samewave visual design** with warm neutral gradients, CSS-rendered planet avatars, orbital animation, a breathing center sphere, bilingual home copy and a usage guide; the connected workspace has matching translucent device/file panels and shared light/dark theme
- Room-wide ephemeral file shelf: **drop or choose files immediately after entering**—no recipient selection. All verified connected peers see shared file names and sizes, and later joiners receive the uploader's current catalog. Peers decide independently whether to **Receive** or **Receive All**. File bytes transfer only on explicit receipt over accepted direct P2P WebRTC channels. The uploader can withdraw a shared file. No file bytes or metadata are intentionally stored by the public signalling server. An explicit device-wide Leave withdraws the shared files; during an unexpected temporary disconnect, remote peers cannot fetch files until the uploader has rejoined and reannounced its still-open-tab File handles. Closing one same-profile browser tab does **not** withdraw the logical device's already-replicated offers.
- Global one-file-at-a-time receiver queue, cancellation/retry controls and progress. Sender computes a SHA-256 digest; receiver independently verifies it before showing the **Save** link. A mismatch discards received content and enables retry. Waiting for a sender times out after 20 seconds; active transfer stalls after 30 seconds without progress (rather than 20 seconds total).
- Browser download link after receiving and SHA-256 verifying a file. **The application-side 32 MiB per-file cap has been removed for experimental testing**; there is no fixed application limit, but the receiver still buffers the whole file and both sides use native WebCrypto for files up to 8 MiB. For larger files both endpoints independently hash each outgoing/accepted chunk in one pass, and the receiver rejects incorrect digests before constructing the completed Blob. Cancelled and obsolete receive attempts discard their hash state. Large transfers can exceed browser/device memory, stall or fail, particularly on mobile. Ordinary same-page byte resume retains in-memory chunks and does not eliminate receiver memory pressure. Streaming-to-disk is an opt-in QA feature, not the default Receive path; closing/reloading the receiver or losing the transport-owning tab can lose the partial prefix. Do **not** interpret the removal as guaranteed 100 MiB–1 GiB support.
- Responsive desktop/mobile UI with Chinese/English and light/dark modes
- **2026-11-25 acceptance snapshot:** original T01–T05 multi-tab tests and revised device-owned file shelf T04 both user-confirmed PASS; the synchronized three-device app-level test passed, and five fixture SHA-256 comparisons also matched, but provenance as downloaded receipts from the **same** run remains to be established. R05 functional reconnect passed 6/6 with an unresolved joined/resumed timing note; **R06's physical single-device outage/automatic room return and file retention were user-confirmed PASS** ([#19](https://github.com/Pixman022/samewave/issues/19) completed). The paired R06 diagnostics included both `created` and `resumed`, but their labels did not establish an exact single-outage chronology. Repeated offline `socket-close` events now coalesce in ordinary diagnostics ([#73](https://github.com/Pixman022/samewave/issues/73) completed), without changing reconnect behavior. See [current field acceptance matrix](docs/test-matrix.md#current-evidence-summary--2026-11-25). ICE Issue #6 remains deferred.

## Ordinary receive recovery — historical evidence (2026-12-15)

- Foreground receive requests Screen Wake Lock where supported; it is best-effort and is released when reception stops or the document becomes ineligible. Manual lock, browser suspension and operating-system denial remain possible.
- [PR #115](https://github.com/Pixman022/samewave/pull/115) and [PR #116](https://github.com/Pixman022/samewave/pull/116) implement bounded ordinary receive recovery and verified in-page byte resume. The sender verifies the retained prefix against its original file before sending the suffix; final full-file size and SHA-256 still gate explicit Save. No server file storage/relay or relaxed ICE authorization was introduced. In ordinary redacted diagnostics, `receive.recent[].resumedBytes` and `resumeCount` distinguish a successful nonzero-byte resume from a restart.
- Baseline `05083791`: [main CI #49453906126](https://github.com/Pixman022/samewave/actions/runs/49453906126) completed all four jobs; 249 Node and 46 Python tests passed. Render deploy `dep-dcgb30eq1p3s73cpnpeg` was Live. Physical phone lock/unlock and actual saved-file hash remain open in [#114](https://github.com/Pixman022/samewave/issues/114). There is no promise of transfer continuing while the operating system suspends the browser or of persistent disk resume after page termination.

## Run locally — Windows PowerShell

```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
python server.py
```

Open **http://127.0.0.1:8765** in a browser. The page suggests a random device name and 4-digit room code. To rename this device, click the pencil icon beside its current name and edit the text **in place** (Enter or tap elsewhere to save; Escape to cancel). The same icon appears next to **我的设备** inside a room, and changes are announced to peers. The room code remains in its own editor; then click **进入房间**. The first user with that code creates the live room; every later user with that code enters it automatically. This checks the interface and WebSocket signalling on one computer. For the **same room in multiple tabs of one browser profile**, all tabs offer equivalent room controls and display a live, synchronized room view. One tab at a time holds the browser's exclusive [Web Lock](https://developer.mozilla.org/en-US/docs/Web/API/Web_Locks_API) and maintains the room's actual WebSocket/WebRTC peer connections; the other tabs can act through an origin-local [BroadcastChannel](https://developer.mozilla.org/en-US/docs/Web/API/Broadcast_Channel_API), so opening another tab **does not create another online device**. When **any tab is closed** (browser tab/window close, not a page button), the remaining same-room tabs stay in the room; if the transport holder closes, one surviving tab automatically acquires the Web Lock and reconnects using the same room code and identity whenever available. Closing the **last** tab ends that device's room presence. **Clicking 退出房间 (Leave room) in ANY of those tabs deliberately exits this room in ALL tabs of the same browser profile**, withdraws all of that browser's shared files and disconnects its one device. Other browsers, profiles and physical devices remain in the room. The browser coordinates deliberate group Leave with BroadcastChannel and a per-room localStorage revision, so a delayed tab does not resurrect an exited room when a Web Lock becomes free. The controller shares current room UI data, ephemeral session credentials, local File references and completed verified Blob handles **only with same-origin tabs in the same browser storage partition**, not through the cloud signalling server. **Shared files belong to the browser-profile logical device, not the selecting tab.** The one active controller receives File/Blob handles from all tabs and mirrors them to other same-room tabs using origin-local BroadcastChannel. Closing any one tab does not withdraw files already staged in that device's shared shelf; after the controller tab closes, a surviving tab can continue serving replicated File handles without another selection. This is in-memory browser/tab handoff, **not persistent browser storage**: if the last tab closes or no surviving tab ever received a usable handle (e.g. immediately closing during selection), continued sharing cannot be guaranteed. Clicking **退出房间** intentionally leaves the entire browser-profile room, therefore all files shared by that browser are withdrawn. A surviving tab with replicated File handles may assume the same logical device's existing offers after the original selecting tab closes. Completed, already-verified download handles can remain locally savable in surviving tabs where supported. **An active/queued receive is interrupted by a transport-tab handoff; after the surviving tab re-establishes verified P2P and the original sender reannounces the same file, the browser automatically requests a fresh transfer from byte zero.** The UI shows a waiting state until a matching source returns. This cross-tab handoff is NOT same-page partial-byte resume or uninterrupted transport; canceled transfers are never auto-retried, and files explicitly removed by a user cannot be recovered without a new selection. Browser/file-handle limits still apply, particularly to very large files. If all remote peers were gone, the server may already have removed the empty room; the surviving tab automatically creates a fresh room with the **same code** but a new internal membership identity. If cross-tab coordination stalls, controls temporarily pause and the UI displays a recovery status rather than incorrectly claiming a live P2P link; a fresh snapshot or a successful takeover restores them. Both Web Locks and BroadcastChannel are required for same-profile automatic coordination; different browsers, profiles, private sessions, or older unsupported browsers cannot be identified as one physical device, and no IP/name fingerprinting is used. The restricted P2P route policy is unchanged. This test is not a substitute for two physical devices.

The **进入房间** button displays **正在连接房间…** with an in-button spinner until the room confirms entry, and re-enables after a failed attempt. In the room header, a **gray dot** means disconnected, **amber** means connecting or awaiting a verified direct file channel, and **green** means a direct file channel is ready; the text always remains visible. **房间文件** is now the single receiver list: multiple file share batches from **one actual connected device** appear under one device heading, with a single **接收全部 (N)** control across all its pending files; another device with the same editable name remains a separate heading. Select **接收** or **接收全部**, then see that same file row's queued/transfer progress, Cancel, Save or Retry controls, without a separate **传输** panel. Completed downloads remain available locally if their sender leaves or withdraws the share. These are UI changes only, not new cloud/file transport behavior.

For actual two-device testing, deploy the app + signalling server behind a **trusted HTTPS origin with WebSocket (`wss://`) support**, then open the same public URL on two different devices connected to a LAN. No local server is needed for those users. Ensure `PUBLIC_ORIGIN` exactly equals the public `https://...` origin. A static GitHub Pages site alone cannot host this WebSocket signalling server.

## Optional coordinated three-device QA test (hidden in normal mode)

To test **real concurrent file bytes with one human operating A/B/C**, open the explicitly opt-in URL
the isolated [QA entry described in the physical-device acceptance guide](docs/stream-field-acceptance.md) on all three browsers before pairing. Do not use the legacy or official public entry for this QA exercise. The **并发验收 · 同步接收** panel opens near the top of the transport-owning tab. The ordinary room has no QA enable button; ordinary join and invitation links do not enable it. QA never starts a transfer automatically: select a file and click **准备接收** first. This is a temporary QA aid, not the normal product transfer flow.

1. A, B and C enter the **same room**, and verify A↔B and A↔C have `canTransfer:true` in ordinary diagnostics. Keep all three tabs **foreground**: mobile/browser background throttling can delay timers.
2. **Before starting:** A shares `A_primary_64MiB.bin` or a smaller test file; B shares `B_reply_32MiB.bin` or a smaller test file. B and C must see A's file; A must see B's file.
3. On **C** select A's file in **并发验收 · 同步接收**, click **准备接收**. On **B**, select the *same* A file and click **准备接收**. On **A**, select B's file and click **准备接收**. These actions only stage local choices; no file bytes are requested yet.
4. Only on **A**, click **同步开始（只在 A 点击）** *once*. A sends a tiny `qa-start` command to B and C **only over already verified P2P DataChannels**, and all three armed browsers schedule their ordinary `acceptFile` flow after a **6-second** local countdown. Other tabs, ordinary mode, unarmed clients, stale selections or unsafe/not-ready peer links do not trigger automatic reception. There are no cloud signaling messages or file bytes in this helper.
5. Wait for all three received files to show **校验通过，点击保存**; click Save and independently compare the saved SHA-256 values to the original files. Each browser's **诊断 → 复制诊断** includes, **only in QA mode**, `qa.receiveWindows[].firstByteAfterTriggerMs` and `lastByteAfterTriggerMs`: offsets from that device's *received P2P start notification* to the first and last **accepted binary DataChannel chunks**. Compare the three intervals: `max(starts) < min(ends)` suggests actual overlap. P2P control arrival latency and OS scheduling make these offsets **approximate**, not a precise synchronized clock measurement. If file bytes finish before overlap is observable, use modestly larger files only when devices have enough memory.
6. If a device does not start, inspect whether it was armed and whether its peer was still file-ready; keep the room open and copy the **ordinary (not `?debug=1`) diagnostic** from the affected two endpoints. If results are missing or timing windows do not overlap, record **pending**, not passed.

**Safety:** The QA receiver must be locally armed; the coordinator cannot choose or read files from remote devices. The test trigger itself carries only `kind` and a fixed countdown, no filenames, file bytes, credentials, or addresses. The normal per-receiver queue, SHA-256 and current selected-path safety checks remain in force. The fixed 32 MiB cap is removed for experiments, but whole-file buffering can fail on mobile; 64/32/128 MiB must not be advertised as proven size support.

## Independently verify files saved in the browser (HASH-01)

For [three-device Issue #21](https://github.com/Pixman022/samewave/issues/21),
use the **actual saved downloads** from the *same* successful synchronized
A/B/C run. Do not substitute a sender's original file, an in-app "checksum
passed" message, or a saved file from an earlier retry. C's already-confirmed
Receive All and 0-byte Save need not be repeated if those downloads remain
available.

Copy mobile downloads to a Windows PC over USB if needed. Download the
repository's `tools/verify-field-hashes.ps1` locally, then run in PowerShell
with the correct paths to the five saved files (only include paths you have):

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\tools\verify-field-hashes.ps1 `
  -RunLabel "synchronized-round-2026-11-20" `
  -AFromB  "D:\LANRoom\Round1\A\B_reply_1MiB.bin" `
  -BFromA  "D:\LANRoom\Round1\B\A_main_5MiB(1).bin" `
  -C5MiB   "D:\LANRoom\Round1\C\A_main_5MiB.bin" `
  -C64KiB  "D:\LANRoom\Round1\C\A_extra_64KiB.bin" `
  -C0B     "D:\LANRoom\Round1\C\A_empty_0B.bin"
```

**Zero-byte compatibility:** A verified empty (0 B) file is valid transfer
content, but some browser/OS download flows may not create a saved empty
file. In that case record the **device, OS, browser/version, whether the app
displayed checksum success, and what happened when Save was tapped**. Omit
`-C0B` rather than inventing an empty local replacement: the verifier will
correctly print `PARTIAL`. Continue independent hashing of the nonempty
saved files and track the empty-file **save outcome separately**. A successful
in-app SHA-256 check alone does not prove that the file was saved. Do not
use a newly generated empty file as evidence of a download.

The user must manually confirm that the files belong to the **same run**;
the optional run label is not verified by the script. The checker uses
`Get-FileHash -Algorithm SHA256`, checks each fixture's exact byte count, and
does **not** connect to the internet. It accepts arbitrary saved filenames
(including `(1)` suffixes) because the file's role is supplied explicitly;
it **never** automatically picks a potentially older matching download.
Only the fixture role and checksum results are printed, not local file paths.
Exit codes: `0` = all five saved files supplied and matching, `1` = at
least one provided file failed or was unreadable, `2` = only a subset was
provided (so overall acceptance is **PARTIAL**, even when the provided C files
pass). Keep Issue #21 open until the actual-device same-run receipts have
been independently checked and recorded. Avoid uploading private downloads
or diagnostic reports to public hash sites.

## Run automated tests

```bash
python -m unittest discover -s tests -v
node --test tests/*.test.mjs
```

GitHub Actions now configures a separate **`browser-ui`** job with Playwright-managed Chromium. It runs `python tests/offline_room_ui.py` against a mock peer controller at **desktop and mobile** sizes, then starts the real local `server.py` and runs `python tests/browser_smoke.py` to check actual browser room entry, WebSocket presence, rename and file staging in two independent Chromium contexts on the **same CI machine**. Review that job's status and screenshot artifact. The native RTC regression (`tests/native_rtc_browser.py`) additionally attempts a production-authorized, real DataChannel file transfer, a missing application heartbeat ACK while an ordinary receive is active, and a genuine WebSocket close followed by verified prefix resume. The fault harness delays an application ACK and pauses a real source read without replacing the RTC channel, path checks, received bytes or SHA-256 digest. A path-policy-blocked same-host attempt is reported as BLOCKED rather than as an application-path pass. These tests do **not** prove transfer between separate physical devices, VPN isolation, actual mobile screen-lock behavior, or physical LAN-only routing.

For local browser checks, install `playwright` (for example, `pip install 'playwright>=1.55,<2'`), run `python -m playwright install chromium`, then `python tests/offline_room_ui.py`; run `python server.py` in another terminal before `python tests/browser_smoke.py`. Override `CHROMIUM_BINARY` only when intentionally using a system-installed browser. Mock screenshots (`docs/*-static.png`) and local-server smoke screenshots (`docs/*-ui.png`) are UI evidence only, not physical file-transfer acceptance.

## Validation boundaries and remaining release gates

1. **Restricted P2P mode (approved 2026-11-18; host/prflx option B approved 2026-11-19):** normally accept a selected `host/host` ICE pair; additionally accept a narrowly verified `local host / remote prflx` pair with connected transport, an open channel, reciprocal `ready`, and safe private/masked address evidence. If both endpoints' addresses are hidden, the remote ready must explicitly attest to a verified selected `host/host` path; it cannot prove the physical LAN. Reject `relay`/`srflx` and unsafe/unsupported or mismatched visible address paths. The app has no configured STUN/TURN and does not relay file bytes or file metadata through its cloud signalling service. **This does not prove that the network route remains on one physical LAN.** VPN or unusual routing may still carry P2P traffic outside it.
2. The user has successfully transferred files in both directions between real devices. One **independent real saved-file SHA-256** check has now passed: B received A's 5 MiB file on a fresh attempt after rejoining, saved it, and the user-uploaded 5,242,880-byte file independently matched the fixture digest `a742eacc473b469beb92b53518f78c236f72f22d428d1976a56bb5430da4f9f4` (2026-11-20; [field matrix](docs/test-matrix.md)). A later **real three-device synchronized run** completed A→B, A→C and B→A with three in-app SHA-256 successes and approximately 1.10 s of common trigger-relative binary receive overlap. This does **not** establish multi-run reliability, independent saved-file SHA-256 comparisons of all three files *from that latest run*, or independent saved-file hashes for the separate **C three-file queue**; C has since confirmed FIFO receipt and normal saving of the 5 MiB, 64 KiB and 0-byte batch on a real device. A preceding A→B synchronized run failed mid-transfer due to a disallowed/unverified selected host/prflx route and was correctly stopped; ICE reliability Issue #6 remains deferred.
3. Ordinary Receive retains the file in browser memory and provides a manual **Save** link after checksum verification; segmented receiving reduces peak allocations on the official entry, not the need to retain the file. Large transfers can still run out of memory or stall. Current experimental picker-based streaming is being evaluated on the isolated QA candidate, where the browser and peer must support it and the route must be verified. Native same-host OPFS readback, including an earlier 4 GiB test, does **not** verify an actual user-selected OS destination, filesystem permissions, mobile support, or unlimited file sizes. See [QA acceptance](docs/stream-field-acceptance.md).
4. The UI has no QR joining, peer blocklist, automatic content security scanning, or persisted transfer history yet.
5. Same-code rooms are global to a single signalling process; peer names may be disclosed to other users who know/guess a code. Room code is not a password.
6. Security hardening for production (trusted proxy headers, persistent rate limiting, deployments with sticky WebSockets, load tests, CSP audit, advanced abuse controls) remains to be done.
7. Automated tests include room/signalling/API logic, browser-controller/regression checks and native same-host RTC transfer with independent saved-file SHA-256. They do not establish separate-device real-LAN acceptance, naturally occurring interruption recovery, or mobile background/lock-screen behavior. These require field testing.

## Project structure

```text
server.py                  public signalling and static web host
public/index.html          desktop/mobile web interface
public/device-name.js      device name generation and storage
public/room-code.js        initial room-code suggestion and input validation
public/styles.css          responsive styles
public/app.js              WebRTC and file-list/queue prototype
public/route-policy.js     restricted P2P candidate-pair policy with verified host/prflx exception
public/checksum.js         native/sliced SHA-256 and verification helpers
public/vendor/js-sha256/   pinned upstream ESM modules and MIT license
requirements.txt
Dockerfile                 container packaging for HTTPS reverse-proxied deployment
package.json               JS unit test configuration (no npm install required)
tests/test_server.py        unit + WebSocket signalling tests
tests/route-policy.test.mjs JS path heuristic tests
tests/checksum.test.mjs    SHA-256, mismatch and malformed-digest tests
tests/reconnect.test.mjs   Node VM controller tests for reconnect/backoff/manual exit, local files and stalled ICE renegotiation
tests/device-name.test.mjs  random name and persistence unit tests
tests/room-code.test.mjs    random room code and custom code validation tests
tests/offline_room_ui.py   interactive mock-peer browser checks and screenshots
tests/screenshot_static.py  compatible wrapper for the offline screenshot harness
tests/browser_smoke.py     local HTTP/WebSocket Chromium smoke (same host, not physical LAN)
docs/limitations.md        risk register and next decisions
docs/test-matrix.md        manual field test plan
```

## Product decisions reflected in this code

- Web UI; no client app installation; no server deployment required **for end users**.
- Internet for HTTPS page/signalling; file contents transfer through accepted direct WebRTC peer connections, with no cloud relay or storage. A physical LAN-only route is not guaranteed.
- Everyone with the room code can join without approval; no owner/admin.
- One entry action automatically creates a missing room or enters an existing one. Room code suggestions are not reserved, so concurrent users could claim a suggested code before it is submitted.
- Custom code can be reused after room expires, with no permanent ownership.
- Creator departure does not close a room while other members remain connected. The last member's disconnect closes it immediately; the same code can then create a new room, but old server-side sessions and unfinished transfers are not restored.
- Verified room members see file names and sizes from online uploaders, including files shared before they joined. Each member can receive one file or all remaining files in an offer, independently of others. No checkboxes, no "receive selected".
- One active inbound file at a time per receiving browser, with progress, cancellation and retry.

See `docs/test-matrix.md` for the practical validation order before V1 development, and `docs/limitations.md` for the prioritized remaining-work backlog and the deferred Chrome–Firefox reliability issue.

### Explicit download cache cleanup

After a file is verified, its **清理缓存** action asks for confirmation and releases the browser-local download Blob/object URL and receipt row, including same-device mirror tabs. The saved file on disk is not touched; clicking Save alone never implies success and does not automatically clear the cache. If the sender still offers that file, it can be explicitly received again. Active/queued transfers and other downloads are unaffected. This is explicit resource cleanup, not a guarantee of immediate OS memory reclamation or support for arbitrarily large files.

### Receive progress

During an active receive, the file row shows a smoothed receiver-side rate and approximate time remaining after enough samples. Ordinary receives count accepted bytes; experimental streaming counts completed writes. A stalled transfer shows no stale estimate, and queueing, verification, cancellation, completion and recovery keep their distinct existing status. Estimates are not throughput benchmarks or a guarantee of final save time.

### File list and record cleanup

Shared-file counts exclude retained records from withdrawn/offline sources, which are counted separately. The share panel lists this device's files, not cloud uploads. The peer list distinguishes room presence from verified direct transfer readiness; presence is unconfirmed during signalling recovery. Finished streaming, failed, cancelled and withdrawn/offline receive records can be cleared explicitly; active, queued, recovering and unsettled writer jobs cannot. Ordinary verified Blob downloads retain the existing explicit cache-release confirmation. Cleanup never deletes the user's saved local file or withdraws a sender's share, and mirrors receive the authoritative removal before takeover.

Ordinary Diagnostics displays a compact localized connection summary; Copy still exports structured redacted ICE/transfer counters. QA mode adds detailed on-screen evidence and relative receive windows with fixed status/failure codes. Normal mirror diagnostics omit QA windows. Full debug mode retains raw evidence locally and requires confirmation before exporting because it can contain credentials, addresses and filenames; do not publish it. The prototype warning and physical release gates remain in force.
