# Deploy and verify Samewave

## Architecture

- Repository: `Pixman022/samewave` (independent of Fresnica)
- Hosting: a single HTTPS Render web service (`render.yaml`)
- Public URL: assigned by Render during deployment, **not** GitHub Pages
- `server.py`: serves `/`, `/static/*`, `/api/suggest-code`, `/health`, `/ws`
- File bytes: WebRTC DataChannel between browsers. The signalling process never intentionally relays file payloads.

GitHub Pages serves static assets only and cannot execute `server.py`; it is **not** a complete hosting option for this app.

## Current hosted services (2026-12-25)

The repository default branch is the legacy release source, not a universal deployment target. Existing services are free single-instance deployments; all have `/health` configured. After the repository rename to `Pixman022/samewave`, all three services automatically report the new source repository URL with their prior Live revisions, branches, auto-deploy settings and public URLs unchanged.

| Service | URL | Verified Live revision | Auto-deploy |
| --- | --- | --- | --- |
| Official public | https://samewave-fxde.onrender.com/ | `41372c3ed84e49ded1925164d20415f815ae429b` | Off (tested revision; branch `release/samewave-free-entry` points to the same commit) |
| Independent QA | https://samewave-recovery-test.onrender.com/ | `f65ff78566896e5926d9182c9f299d81121a5f75` | Off (pinned tested commit; configured branch `qa/receive-recovery-field-preview`) |
| Legacy | https://lan-room-transfer.onrender.com/ | `3595a57a1ffc1ab8313e4401cff889f70fcbee54` | On (`main`) |

Earlier on 2026-12-25 the shield candidate `8e28970` passed [full CI 4/4](https://github.com/Pixman022/samewave/actions/runs/51730965424) and the [strict local-device shield native Chromium gate](https://github.com/Pixman022/samewave/actions/runs/51730965462). It was temporarily deployed only to the independent QA service (`dep-dcn01o6k1f9s73fan9dg`, Live at 05:37:01 UTC). Actual browser entry and pairing, a synthetic signalling peer's arrival, synchronized block status across two same-profile tabs, and refusal to unblock without a ready direct path passed online; the strict native test, not that online smoke, demonstrated actual transfer isolation and unaffected peer downloads. No real-device field test is claimed.

The same exact revision became Live on the official service (`dep-dcn03nei0phs73e8lsug`, 05:41:17 UTC) and the independent QA service was restored to the original experimental revision `f65ff78566896e5926d9182c9f299d81121a5f75` (`dep-dcn0516k1f9s73fb0h30`, 05:44:01 UTC). The original QA revision and service configuration, branch and auto-deploy policy remain the same; both services returned HTTP 200 `/health` and six matching public asset hashes. The legacy deployment `dep-dci91vc9v7es73bcc9bg` remains unchanged. The previous official revision `a86b32dd5e586e92210d39506f0e1a4f9dbaa338` and deployment `dep-dcmtts4ipgvc73aj7at0` are this rollout's rollback reference.

Later on 2026-12-25 the diagnostic-only revision `41372c3ed84e49ded1925164d20415f815ae429b` passed [full CI 4/4](https://github.com/Pixman022/samewave/actions/runs/51734872863) and became Live on the official service (`dep-dcn1bc7b9u1s73amhppg`, 07:05:57 UTC). Ordinary diagnostics retain six recent redacted receive outcomes and report the omitted-job count; no transport, file identity, user-visible interface or server behavior was changed. HTTP 200 `/health`, six matching public asset hashes and no error/fatal logs were verified; independent QA and legacy deployments and service settings were unchanged. Rollback reference for this diagnostic-only release: `8e28970a04a2c486c5bd422d5fff1b231da528af` / `dep-dcn03nei0phs73e8lsug`.

Earlier on 2026-12-25 `a86b32dd` passed the [six-file native recovery gate](https://github.com/Pixman022/samewave/actions/runs/51713809694); those synthetic downloads were same-host native-browser tests, not physical LAN or mobile field tests. A documentation-only merge is not a runtime release.

The official entry serves ordinary receive; the QA candidate is experimental and must not be promoted as a public streaming feature. Keep legacy invitations working. Do not switch branches, change auto-deploy or alter another service just to publish a candidate; `main` changes may trigger legacy deployment.

For each authorized rollout, verify the specific service and intended exact tested revision, then use Render's deployment details to confirm the Live commit and `/health` (HTTP 200, signal-only). This confirms release identity and signalling-service availability, not a verified RTC path, pairing reliability or real file saves. If the configured branch does not point to the desired tested revision, use the relevant specific-commit deployment for that service or an authorized non-force fast-forward of the official release branch after checking its exact previous head. Never move unrelated branches or force-push to publish a candidate. CI success alone is not live evidence.

## Self-hosting: steps for a separate instance

1. Use an authorized copy of the repository source for your separate instance. Do not create a new repository or change an existing service merely to use the hosted public application.
2. For development, keep `.venv`, `__pycache__`, generated ZIPs and credentials out of commits.
3. Open https://render.com/deploy?repo=https://github.com/Pixman022/samewave and connect GitHub to Render if prompted.
4. Review the service plan (the Blueprint proposes `free`), launch deployment, and copy the exact URL assigned by Render.
5. Check `https://<assigned-host>/health` returns `{"ok":true,"service":"signal-only"}`.
6. Open the public URL on two *different* devices on the same Wi-Fi. Verify same room code joins and device presence syncs. Then run the small-file transfer test and inspect ICE transport stats.

## Runtime settings

- `PORT`: injected by Render
- `HOST=0.0.0.0`: configured in `render.yaml`
- `RENDER_EXTERNAL_URL`: injected by Render; used for exact WebSocket Origin enforcement and to enable trusted Render ingress IP extraction for request rate limits. With this environment variable present, only `CF-Connecting-IP` (single validated IPv4/IPv6 address) is accepted as the visitor IP, otherwise the socket IP is used. Never enable this trust mode on an endpoint directly reachable without Render/Cloudflare ingress; `X-Forwarded-For` is deliberately not trusted. Validate actual production header provenance separately.
- `PUBLIC_ORIGIN` (optional): override only if using a verified custom domain; the value must be the `https://` origin

## Historical service configuration follow-up (2026-12-10)

The Render API reported the existing free single-instance `lan-room-transfer` service Live at `a53e39b7`, auto-deploy on `main`, but `serviceDetails.healthCheckPath` was empty while `render.yaml` declares `/health`. The repository already implements `/health`; set the existing service's Health Check Path to `/health` in its Render Settings when supported, and verify a successful response plus matching Live SHA. The available Render connector has no direct service-setting update action; do not create or replace the service or claim the setting was changed. Independent HTTP access from this audit was unavailable. The local automated endpoint test is not a production probe.

## WebSocket admission limits

The signalling server rejects more than 60 WebSocket upgrades per observed client IP in a rolling minute (HTTP 429 before WebSocket negotiation), and closes any upgraded connection that has not successfully entered a room within 20 seconds. Successful room entries cancel the deadline; ongoing transfers and normal room keepalives are unaffected. Each live room also retains at most 100 disconnected member identities, evicting oldest disconnections before retaining more; online members are never evicted by this rule. A pruned identity can rejoin as a new member. These are per-process resource limits, not distributed denial-of-service protection. Multiple devices behind a shared NAT may share the same admission quota. Application frames use both a 120/minute per-WebSocket rolling limit and a 1,200/minute aggregate observed-IP ceiling; invalid binary frames count too and are never relayed. This preserves an individual connection limit while allowing ordinary multi-device signalling without sharing a single 120-message budget. Room entry stays limited to 15/minute per IP. A local ten-device signalling-only regression exercises all 45 pairs with one offer/answer, two host candidates and end-of-candidates per direction plus keepalives. Real-device ICE retries, VPN routing and physical file transfer remain separate field tests.

## Historical automatic deploy investigation (2026-11-23)

A green GitHub Actions result and a merged `main` commit do **not** prove
the hosted service is running that revision. This historical investigation
concerned the old `main`-linked service, not today's pinned official and QA services.

On 2026-11-23, `main` reached `801875d` with passing CI while the
Render service still reported `124ec0a` as Live. The Render service API
reported `autoDeploy=yes`, `autoDeployTrigger=commit` and branch `main`;
however, recent deploys had API triggers and no deploy for `801875d`.
The cause of this missing automatic trigger is **not confirmed**.

Historical troubleshooting steps for that legacy service:

1. In Render service **Settings**, confirm linked GitHub repository,
   branch `main`, Auto-Deploy = **On Commit**, and any build filters.
2. Check the Render GitHub App installation allows
   `Pixman022/samewave`; also inspect the service's Git
   credentials in Render Settings.
3. Reconcile the Render **Events** and **Deploys** pages with the GitHub
   `main` commit and CI run. If authorization is corrected, verify a later
   normal merge triggers a deploy before calling auto-deploy restored.
4. If an immediate rollout is necessary and the GitHub integration is
   still unavailable, the service owner can use Render's **Manual Deploy →
   Deploy latest commit**. Confirm the Live SHA and `/health` afterward.
   Do not use an untested historical commit as a workaround. Today's pinned official and QA releases use an explicitly verified, intended commit instead (see the current service section).

Render references:
[deploys](https://render.com/docs/deploys) ·
[Git provider authorization](https://render.com/docs/git-provider).

## Operating boundaries and remaining release gates

1. Route heuristic is **not** proof of LAN-only transport, especially VPN/public IPv6/hidden address cases; fail closed when unverifiable and run on-device network tests.
2. The fixed 32 MiB application-side size cap was removed; this is not a support guarantee. Ordinary receive retains file data in memory, with bounded incremental SHA-256 for larger files and segmented buffering in the new official entry. Eligible same-page interrupted transfers can resume only after matching a verified source and route. Experimental streaming is restricted to the QA site; previous same-host OPFS tests (including 4 GiB) do not prove a real selected OS destination, natural LAN interruption, or mobile behavior.
3. Four-digit codes are guessable; anonymous room membership exposes presence/metadata to anyone who obtains the code.
4. Render Free can sleep or restart; current rooms are in memory and disappear on process restart.
5. No complete production-grade abuse prevention or persistent multi-instance session coordination.

For browser compatibility and real-device validation, use `docs/test-matrix.md`.
