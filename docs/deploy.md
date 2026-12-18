# Deploy and verify Samewave

## Architecture

- Repository: `Pixman022/lan-room-transfer` (independent of Fresnica)
- Hosting: one HTTPS Render web-service instance per entry point (`render.yaml`)
- Public URL: assigned by Render during deployment, **not** GitHub Pages
- `server.py`: serves `/`, `/static/*`, `/api/suggest-code`, `/health`, `/ws`
- File bytes: WebRTC DataChannel between browsers. The signalling process never intentionally relays file payloads.

GitHub Pages serves static assets only and cannot execute `server.py`; it is **not** a complete hosting option for this app.

## Steps after GitHub repository creation

1. Create `Pixman022/lan-room-transfer` as a **new repository** and initialize a `main` branch with a README.
2. Upload/commit the files from this source tree using the GitHub connector or `git push`. Do not include `.venv`, `__pycache__`, generated ZIPs or credentials.
3. Open https://render.com/deploy?repo=https://github.com/Pixman022/lan-room-transfer and connect GitHub to Render if prompted.
4. Review the service plan (the Blueprint proposes `free`), launch deployment, and copy the exact URL assigned by Render.
5. Check `https://<assigned-host>/health` returns `{"ok":true,"service":"signal-only"}`.
6. Open the public URL on two *different* devices on the same Wi-Fi. Verify same room code joins and device presence syncs. Then run the small-file transfer test and inspect ICE transport stats.

## Runtime settings

- `PORT`: injected by Render
- `HOST=0.0.0.0`: configured in `render.yaml`
- `RENDER_EXTERNAL_URL`: injected by Render; used for exact WebSocket Origin enforcement and to enable trusted Render ingress IP extraction for request rate limits. With this environment variable present, only `CF-Connecting-IP` (single validated IPv4/IPv6 address) is accepted as the visitor IP, otherwise the socket IP is used. Never enable this trust mode on an endpoint directly reachable without Render/Cloudflare ingress; `X-Forwarded-For` is deliberately not trusted. Validate actual production header provenance separately.
- `PUBLIC_ORIGIN` (optional): override only if using a verified custom domain; the value must be the `https://` origin

## Samewave entry points (verified 2026-12-18 UTC)

| Role | Public origin | Render branch | Live commit | Auto-deploy |
| --- | --- | --- | --- | --- |
| Current official sharing entry | [samewave-fxde.onrender.com](https://samewave-fxde.onrender.com/) | `release/samewave-free-entry` | `e5a9fc56b502dfb75711fe5a44f31faaa141dacf` | Off |
| Legacy entry, retained for existing invitations | [lan-room-transfer.onrender.com](https://lan-room-transfer.onrender.com/) | `main` | `3595a57a1ffc1ab8313e4401cff889f70fcbee54` | On |
| Isolated test entry | [samewave-recovery-test.onrender.com](https://samewave-recovery-test.onrender.com/) | `qa/receive-recovery-field-preview` | `b7db2ddf540d7d8675f6b044182d4b44068bcd2a` | Off |

All three service settings were verified to use `/health`. Use the current official origin for new invitations. Both devices must open the same origin: rooms are held in the corresponding service's memory, not shared between services. Existing legacy invitations still point to the legacy site; keeping that site does not restore an expired room. Do not merge to `main` to publish only to the new host; that can deploy to the legacy site.

**Current official release (shortened privacy copy):** Render deploy `dep-dcicnokipgvc738laasg` went Live at 06:00:47 UTC. Removed the file-name-and-size sentence in both languages; the trusted-network and trusted-recipient reminders remain. The official homepage matched Git blob `49de1f63ed1ddd8a3a917bdfebba4c393f074ae8`; CSS and JavaScript were unchanged, `/health` returned HTTP 200, and the fetched assets passed a Chinese → English → Chinese check at 320 and 390 px. The test and legacy services were not redeployed.

**Previous official release (initial privacy copy, `b7db2ddf`):** Render deploy `dep-dciclnugekts73ejb9c0` went Live at 05:56:15 UTC. One bilingual paragraph changed in `public/index.html`; the deployed HTML matched Git blob `3e01e1d8ff5bf4156f9e6bb9cf85a71783d86489`, and app JavaScript and CSS matched the previous release. Homepage and `/health` returned HTTP 200. A Chromium check using the fetched site assets confirmed Chinese → English → Chinese and no horizontal overflow at 320 and 390 px. No file transfer or phone save was repeated. The isolated test deploy reached Live at 05:50:53 UTC; the legacy service remained on its existing release.

**Previous official release (receive interface, `109631f6`):** Render deploy `dep-dcia4hm1egvs73b2hs90` went Live at 03:03:11 UTC. [Exact-commit CI #1056](https://github.com/Pixman022/lan-room-transfer/actions/runs/50207957834) passed 4/4. At rollout, homepage and health returned HTTP 200, served HTML/CSS/JS matched the target, and TLS WebSocket upgrade returned 101. App Git blob: `6e4541805adbd82f668ba89da3df84743b81ae49`. A phone saved one small file on this origin **before** the interface update; the post-update release check did not transfer or save a file. Render's Live SHA and health-check configuration were reconfirmed after rollout.

## WebSocket admission limits

The signalling server rejects more than 60 WebSocket upgrades per observed client IP in a rolling minute (HTTP 429 before WebSocket negotiation), and closes any upgraded connection that has not successfully entered a room within 20 seconds. Successful room entries cancel the deadline; ongoing transfers and normal room keepalives are unaffected. Each live room also retains at most 100 disconnected member identities, evicting oldest disconnections before retaining more; online members are never evicted by this rule. A pruned identity can rejoin as a new member. These are per-process resource limits, not distributed denial-of-service protection. Multiple devices behind a shared NAT may share the same admission quota. Application frames use both a 120/minute per-WebSocket rolling limit and a 1,200/minute aggregate observed-IP ceiling; invalid binary frames count too and are never relayed. This preserves an individual connection limit while allowing ordinary multi-device signalling without sharing a single 120-message budget. Room entry stays limited to 15/minute per IP. A local ten-device signalling-only regression exercises all 45 pairs with one offer/answer, two host candidates and end-of-candidates per direction plus keepalives. Real-device ICE retries, VPN routing and physical file transfer remain separate field tests.

## Release verification checklist

Run these checks on the **actual public origin**, not just localhost or an isolated preview. Record the UTC time, origin, target Git SHA, hosted deploy ID and each result. Don't report completion if the target revision, served bytes or a probe does not match.

1. **Exact revision and CI.** Pin the intended commit; verify its exact-head GitHub Actions result (unit and browser jobs) and the Render deploy for the existing production service. Confirm that deploy is **Live** at the same commit. A successful preview or a green check on another revision does not satisfy this step. If publication or rollback can interrupt active sessions, treat it as a separate operator decision.
2. **Actual HTTP responses and asset identity.** The homepage and `/static/app.js` must return HTTP 200 from the intended public host, not a stale cache, maintenance page or redirect to another service. Independently compare the decompressed response bytes for `/static/app.js` with the target commit's `public/app.js` (for example, compare SHA-256 digests of the two raw byte streams). Also record the expected Git blob ID for traceability; a Git blob SHA-1 is not the raw-file SHA-256. A passing app-asset check does not replace verifying the exact deployed commit.
3. **Health and signalling.** Require HTTP 200 from `/health` with `ok: true` and `service: "signal-only"`. Check the configured platform health path separately; a working endpoint is not evidence that the platform probes it. Confirm a normal TLS `wss://<public-host>/ws` upgrade returns **101** on the intended origin, then close the verification connection. Don't create a paired test room or transfer a file just to prove the handshake. Compare rooms and actual transfer separately when the acceptance scope requires it.
4. **Describe the evidence at the right level.** Public HTTP/WS and exact bytes are deployment evidence; fixture or controller tests, native same-host RTC, and physical Save/independently checked files are different results. Record what was not exercised. Never include pairing codes, tokens, IP addresses, raw signalling data or user file details in a release record. See the [test matrix](test-matrix.md#current-evidence-summary--2026-12-17) for current transfer evidence and outstanding field limits.

**2026-12-17 example (production):** Render deploy `dep-dcho65nlk1mc738q80ng` was Live at **06:37:39 UTC**, exact commit [`3595a57a1ffc1ab8313e4401cff889f70fcbee54`](https://github.com/Pixman022/lan-room-transfer/commit/3595a57a1ffc1ab8313e4401cff889f70fcbee54). [Exact-main CI #1050](https://github.com/Pixman022/lan-room-transfer/actions/runs/49993517576) passed **4/4**. Homepage, `/health` and app asset returned HTTP 200; `/health` returned the documented signalling-only JSON; served app matched Git blob `b9b9c6937e35ae2e261e99eb73752e119e7a15c2`; the WebSocket upgrade returned 101. This verification did not create a paired room or send an end-to-end file.

**Separate isolated preview smoke:** homepage and `/health` returned 200. Two throwaway sessions entered the same test room, received mutual roster updates, and received a keepalive acknowledgement. An optional peer-offline event after closing was not observed within an eight-second cloud-proxy window; this does not establish either close-notification success or a product failure. No file was sent. These probes did not change Render settings.

## Check whether a commit actually deployed (2026-11-23)

A green GitHub Actions result and a merged `main` commit do **not** prove
the hosted service is running that revision. Compare the latest `main` SHA
with the commit shown under the Render service's **Deploys** page.

On 2026-11-23, `main` reached `801875d` with passing CI while the
Render service still reported `124ec0a` as Live. The Render service API
reported `autoDeploy=yes`, `autoDeployTrigger=commit` and branch `main`;
however, recent deploys had API triggers and no deploy for `801875d`.
The cause of this missing automatic trigger is **not confirmed**.

For the service owner to inspect:

1. In Render service **Settings**, confirm linked GitHub repository,
   branch `main`, Auto-Deploy = **On Commit**, and any build filters.
2. Check the Render GitHub App installation allows
   `Pixman022/lan-room-transfer`; also inspect the service's Git
   credentials in Render Settings.
3. Reconcile the Render **Events** and **Deploys** pages with the GitHub
   `main` commit and CI run. If authorization is corrected, verify a later
   normal merge triggers a deploy before calling auto-deploy restored.
4. If an immediate rollout is necessary and the GitHub integration is
   still unavailable, the service owner can use Render's **Manual Deploy →
   Deploy latest commit**. Confirm the Live SHA and `/health` afterward.
   Do not deploy a specific historical commit as a workaround.

Render references:
[deploys](https://render.com/docs/deploys) ·
[Git provider authorization](https://render.com/docs/git-provider).

## Known blockers before calling this production

These are operating limits even when the public service is Live; passing the release checklist does not resolve them.

1. Route heuristic is **not** proof of LAN-only transport, especially VPN/public IPv6/hidden address cases; fail closed when unverifiable and run on-device network tests.
2. The old fixed 32 MiB application-side limit was removed; this is not a supported-size promise. Large ordinary files use incremental SHA-256 but the receiver retains the bytes needed to produce a verified Blob before Save. Browser memory can still run out. Eligible interruptions can resume on the same open page after fresh path checks; no durable partial-file storage, guaranteed lock/background operation or ordinary streaming-to-disk claim.
3. Four-digit codes are guessable; anonymous room membership exposes presence/metadata to anyone who obtains the code.
4. Render Free can sleep or restart; current rooms are in memory and disappear on process restart.
5. No complete production-grade abuse prevention or persistent multi-instance session coordination.

For browser compatibility and real-device validation, use `docs/test-matrix.md`.
