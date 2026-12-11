# Samewave — proposed brand and interface

- Working display name: **Samewave**. The name expresses devices connecting on the same wavelength and matches the existing headline. Pairing supports multiple devices.
- Chinese headline: 轻松连接，自在分享
- Chinese supporting line: 仅适用于局域网文件互传，输入相同配对码即可分享，无需安装应用。
- English headline: Connect. Share. Effortlessly.
- English supporting line: For local network file sharing only. Use the same pairing code to share files. No app installation needed.
- Description: Browser-based multi-device peer-to-peer file sharing intended only for devices on the same local network. The server coordinates pairing and signalling; file bytes are not relayed through it.
- User-facing vocabulary: pairing code, device, connection, invitation link, shared files. Internal room protocol, #room invitation fragment, repository and existing service URL are intentionally unchanged.
- Preserve the research prototype warning: browser resources limit file size; direct P2P does not guarantee a physical LAN-only route. The brand is provisional; trademark and domain availability have not been cleared.
- Home appearance: compact secondary device row with planet avatar and no background or label, borderless translucent pairing-code surface, understated headline, pairing code and center entry button as the primary visual focus, five CSS orbit tracks, muted satellites, shaded center sphere, independently breathing halo, language/theme and native accessible help dialog. The five orbit diameters preserve the inner and outer rings; successive gaps account for 16%, 22%, 28% and 34% of their diameter span. The connected workspace uses the same edge-to-edge sky background, a compact pairing-code toolbar, planet device avatars, and translucent file panels. Devices and files use two columns on larger screens and stack on mobile. Light/dark theme persists across both screens. The existing transfer controller and functionality remain intact. Home and its guide support Chinese and English; the connected workspace remains Chinese.

## Device name and planet avatar rules

- New devices receive a random English `Color Space` name: 12 colors (Blue, Amber, Coral, Silver, Violet, Mint, Peach, Rose, Golden, Indigo, Sky, Teal) × 12 space elements (Moon, Star, Comet, Planet, Nova, Cloud, Nebula, Meteor, Halo, Dawn, Dusk, Ray), yielding 144 combinations without numeric suffixes.
- A deterministic three-layer radial gradient maps the color word to a palette and the space word to highlight and accent placement. Custom names use a stable hash fallback; names never become executable CSS or URLs. No avatar image files, new protocol fields or stored avatar state are needed.
- Keep existing valid saved names, including old Color Animal names, because old storage does not distinguish random defaults from user edits. Retain the pre-existing migration for the older Chinese label-number defaults. A rename recomputes the avatar and the existing name synchronization propagates it to other devices. Duplicate names still use the existing session discriminator, not a unique-avatar requirement.
- Use the same planet throughout the homepage, local device and remote device list: 34–42px desktop home (36px mobile), 48px local workspace, 40px remote workspace. No avatar orbit or emoji. Light/dark mode shares the palette; dark mode applies a consistent mild brightness/saturation adjustment.
