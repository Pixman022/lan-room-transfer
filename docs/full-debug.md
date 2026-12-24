# Full browser connection debug

Samewave enables **verbose, unredacted console tracing** only when the current tab's URL contains `?debug=1`.

- Isolated QA debug URL: `https://samewave-recovery-test.onrender.com/?debug=1` (use with harmless test files and keep reports private).
- Official normal URL: `https://samewave-fxde.onrender.com/` (privacy-reduced ICE diagnostics; no full trace).
- Use the same service origin on both devices for an authorized diagnostic attempt; refresh both devices using its debug URL only when full debugging is needed. The previous service URL remains available for historical invitations at its compatible runtime; it may still use older diagnostic filenames and prefixes.
- In `?debug=1`, click the existing **诊断 → 复制诊断** button to copy complete JSON evidence from that device, without needing a mobile DevTools console. If clipboard permissions block copying, the updated page attempts to download `samewave-ice-debug.json` locally. Normal mode now includes a redacted `peers[].iceDiagnosis` with mDNS candidate counts, ICE candidate-pair counts, connectivity-check counters and an interpretation code, without SDP, IP addresses, room code or token. If the clipboard is blocked, both modes try to download a JSON file locally (`samewave-ice-diagnostics.json` for normal mode; `samewave-ice-debug.json` for full debug).
- PC: Chrome/Edge **F12 → Console**, enable **Preserve log**; optionally save the output.
- Android Chrome: use remote DevTools from a PC (`chrome://inspect/#devices`) to view the phone's console.
- iPhone Safari: use Safari Web Inspector from a Mac to inspect the phone.

On the official `af23f93d` and isolated QA `f65ff785` releases (Live 2026-12-24), trace entries have a `[Samewave debug +…ms]` prefix. The report JSON format and privacy boundaries are unchanged; older versions and previously saved reports may still use the previous prefix or filenames. The names do not indicate a different protocol or evidence format. Trace entries contain these full, **unredacted** values when the browser exposes them:

- Exact room code, device name/ID, session token, session generation and peer IDs.
- Raw incoming and outgoing WebSocket JSON messages, including complete SDP offers, answers, ICE candidates and retry attempts.
- ICE candidate and gathering events; connection/ICE/signaling states and error events.
- Full `RTCPeerConnection.getStats()` reports on transport changes, connection timeouts and DataChannel opening, including available candidate addresses/ports.
- The opt-in copied JSON contains `iceSummary` for each device: browser-exposed `localCandidates`, `remoteCandidates`, `candidatePairs` and `transports`, plus all available raw stats. Candidate-pair check counters (`requestsSent`, `requestsReceived`, `responsesReceived`) distinguish whether connectivity checks ran. It also tracks how many received candidates were accepted or rejected by `addIceCandidate()`.
- The copied `events` array retains at most the 300 latest detailed traces, including complete SDP, signaling messages and ICE candidate lines across retry attempts.
- DataChannel control messages and original shared file names and metadata.
- Once ICE and DataChannel are connected, the app still requires two-sided route verification. A verified selected `host/host` pair with connected ICE and an open DataChannel emits `{"kind":"ready","hostHostVerified":true}`; other allowed paths send legacy `{"kind":"ready"}`. An eligible `local host / remote prflx` pair validates **after receiving the other side's `ready`**; with **both addresses masked** it additionally requires `hostHostVerified:true`. In full diagnostics inspect `detailedPeers[].handshake` (`localPathVerified`, `localReadySent`, `remoteReadyReceived`, `transferReady`), `webrtc.route.verdict`, `datachannel.send.ready`, `datachannel.ready.received`, and `datachannel.ready.timeout`. If the PC has `localReadySent=true` and `remoteReadyReceived=false`, collect the **phone's** diagnostic report. A phone-side `localCandidateType=host`, `remoteCandidateType=prflx` takes the approved exception if ICE/DTLS/DataChannel are connected, the selected pair is nominated/succeeded, the PC already signaled `ready`, and either visible addresses satisfy the private-subnet rules or both are masked and the PC sent `hostHostVerified:true`. `route.code` will show `masked-host-prflx-reciprocal-p2p`, `masked-host-prflx-p2p` or `private-ipv4-host-prflx-pair` if allowed. This is not proof of physical LAN isolation.
- Timing of socket close/reconnect, peer replacement and ICE retry attempts.

**New ICE classification:** Each `detailedPeers[].iceDiagnosis` in full-debug JSON contains an interpretation code, observed `.local` host candidate counts, reported ICE candidate-pair counts and connectivity check counters. `mdns-resolution-or-candidate-pair-suspected` means that an mDNS candidate was accepted by the API but the browser did not expose a resolved remote candidate or a connection pair. It is a **suspicion**, not proof that mDNS resolution failed. `checks-without-response` only appears when the browser actually exposes response counters and recorded outgoing checks without replies. Normal (non-debug) diagnostics include the redacted `remoteHostPairVerified` flag for checking the compatibility handshake.

**Controlled compatibility test:** Keep PC Chrome and the same Wi-Fi/router; first try the phone with Chrome, then its previous Firefox browser. If only Firefox fails, capture full-debug JSON from *both* browser/device pairs. If both fail, prioritize mDNS/multicast client isolation, guest networks, VPN and PC firewall/network profile checks. Do not add STUN/TURN or disable browser privacy protections as a hidden fallback.

**Browser limitation:** WebRTC stats are browser-dependent. A missing `candidate-pair` or counter does not prove there was no connectivity check. mDNS address obfuscation or IP redaction can prevent JavaScript, even in full debug mode, from seeing the real LAN IP. The logs contain everything available through WebRTC APIs, but cannot bypass browser privacy enforcement.

**Security:** Full debug prints room credentials, WebRTC ICE credentials, IP addresses and filenames to the local browser console. It does not send debug logs to Samewave's signalling service. Do not post a raw console export to public issue trackers or share it with strangers. A debug URL does **not** include credentials in its query string, and reopening the ordinary URL disables tracing.

## Reproduce the asymmetry

1. On PC, enter an unused room and keep the Console open.
2. On mobile, open the same room with `?debug=1`, preserve its Console and check first connection.
3. Exit both; let mobile enter first, then PC. Repeat the second PC join.
4. Compare `websocket.receive`, `peer.created`, `webrtc.createOffer.done`, `webrtc.setRemoteDescription.*`, `webrtc.icecandidate`, `webrtc.iceconnectionstatechange`, `peer.connect.timeout.*`, and `datachannel.open` in both browser consoles.

The receiving/sending flow, room rules and restricted host-only P2P policy are unchanged. Full trace is diagnostic only and does not demonstrate that an IPv4 address is physically on the same LAN.
