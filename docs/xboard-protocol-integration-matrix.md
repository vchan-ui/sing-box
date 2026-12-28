# Xboard Protocol Inbound Integration Matrix

Target reference: Heki's published protocol/transport matrix (VMess, VLESS, Trojan, SS, SSR, Hysteria2, TUIC, AnyTLS, Naive, Mieru).

This document distinguishes **implemented inbound protocol handlers** from **transport modes that are actually wired into this sing-box branch**. A protocol must not be marked supported merely because its name can be parsed from configuration.

## 1. Current inbound protocol entry points

| Protocol | Inbound package on this branch | Current status / notes |
|---|---|---|
| VMess | `protocol/vmess` | Present; multi-user authentication; V2Ray transport factory is wired |
| VLESS | `protocol/vless` | Present; multi-user authentication; TLS/Reality and Vision flow options; V2Ray transport factory is wired |
| Trojan | `protocol/trojan` | Present; multi-user authentication; TLS/Reality and V2Ray transport factory are wired |
| Shadowsocks | `protocol/shadowsocks` | Present; TCP/UDP and multi-user paths; not SSR |
| SOCKS5 | `protocol/socks` | Present as SOCKS inbound; not a V2Ray transport wrapper |
| Hysteria2 | `protocol/hysteria2` | Present; QUIC/TLS inbound |
| TUIC | `protocol/tuic` | Present; QUIC/TLS inbound |
| AnyTLS | `protocol/anytls` | Present; optional shared V2Ray transport wrapper added for TCP-based HTTP, H2, WS, HTTPUpgrade, gRPC and XHTTP modes. Transport mode requires TLS; H2C and UDP-only transports are excluded. Runtime interoperability remains to be tested |
| ShadowsocksR (SSR) | — | No SSR inbound implementation identified |
| Naive | — | No Naive inbound implementation identified |
| Mieru | — | No Mieru inbound implementation identified |

## 2. Transport wiring currently present

The shared V2Ray transport option and factory currently enumerate:

- `http`
- `h2` (TLS required)
- `h2c` (cleartext HTTP/2 prior-knowledge client/server)
- `xhttp` (stream-one, stream-up and packet-up modes over HTTP/2 + TLS; other modes fail fast)
- `ws`
- `grpc`
- `httpupgrade`
- `quic`

VMess, VLESS and Trojan call this factory from their inbound constructors. TLS is configured separately from the transport, so the intended representation is a protocol + transport + optional TLS combination, not a single opaque string such as `ws+tls`.

| Target mode from Heki matrix | Current branch assessment |
|---|---|
| TCP / TCP+TLS | Native protocol listener plus optional TLS for the relevant protocol |
| WS / WS+TLS | Shared V2Ray WebSocket transport is wired for VMess/VLESS/Trojan |
| HTTPUpgrade / HTTPUpgrade+TLS | Shared HTTPUpgrade transport is wired for VMess/VLESS/Trojan |
| gRPC / gRPC+TLS | Shared gRPC transport is wired for VMess/VLESS/Trojan |
| H2 / H2+TLS | Explicit `type: h2` mode added for VMess/VLESS/Trojan; requires TLS and reuses the existing HTTP/2-capable V2Ray HTTP transport. Client/server ALPN interoperability still needs runtime tests |
| H2C | Explicit `type: h2c` client/server transport added for VMess/VLESS/Trojan using HTTP/2 prior knowledge over cleartext TCP. Runtime interoperability and reverse-proxy behavior still require testing; XHTTP-over-H2C remains unsupported |
| XHTTP / SplitHTTP | Initial `type: xhttp` client/server transport supports `mode: stream-one`, paired `mode: stream-up`, and sequenced `mode: packet-up` over HTTP/2 + TLS. Stream-up pairs a POST request body with a GET response stream using a generated path session ID. Packet-up sends fixed 64 KiB POST payloads (server accepts up to 1 MiB per packet) with monotonically increasing sequence numbers and reorders up to 64 pending packets server-side. Xray's configurable session/sequence placement, adaptive chunk sizing, padding/obfuscation, H2C and HTTP/3 remain unimplemented; do not claim full Xray XHTTP parity yet |
| Hysteria2 / TUIC | Native QUIC protocol inbounds; do not route through the V2Ray transport factory |
| AnyTLS WS / HTTPUpgrade / H2 / gRPC / XHTTP | Shared V2Ray transport factory now wraps AnyTLS inbound/outbound; transport settings are accepted under AnyTLS `transport`. H2C and UDP-only QUIC are excluded. Runtime compatibility and cross-core tests remain outstanding |

## 3. Integration rules

1. Keep protocol authentication and transport framing separate. A VMess user, VLESS UUID/flow, or Trojan password is authenticated by its protocol service after the transport has delivered a byte stream.
2. Keep TLS as an independent layer/configuration. `ws+tls`, for example, means WebSocket transport with TLS enabled; it is not a new protocol.
3. Keep UDP-native protocols on their native paths. Hysteria2 and TUIC are QUIC-based; Shadowsocks and SOCKS also have packet paths that must not be lost when adding TCP wrappers.
4. Do not advertise full XHTTP/SplitHTTP parity or H2C until their complete modes and interoperability tests exist. SSR, Naive and Mieru remain out of the current implementation scope.
5. Xboard adapter mapping must preserve the panel's protocol-specific fields and user identity. Runtime policy (speed/device/IP limits and online-IP reporting) must be applied after protocol authentication, with both stream and packet paths accounted for.

## 4. Suggested implementation order

1. Establish a shared normalized transport model and compatibility mapping for TCP/TLS, WS, HTTPUpgrade, H2/H2C and gRPC. The explicit TLS-only `h2` alias is now wired to the existing HTTP/2-capable transport.
2. Complete XHTTP configurable session/sequence placement, adaptive chunk sizing and padding/obfuscation; then run cross-core interoperability tests for stream-one, stream-up and packet-up.
3. Run H2C client/server interoperability tests and verify reverse-proxy behavior; keep it separate from TLS-only H2.
4. Validate AnyTLS transport interoperability across WS, HTTPUpgrade, H2, gRPC and XHTTP; verify UoT remains intact and confirm transport-layer TLS is not handshaken twice.
5. Add remaining protocol families only when the selected core has genuine inbound implementations (SSR, Naive, Mieru are not supplied by the current modules).
6. Run protocol-by-protocol client interoperability tests before updating README support badges or release claims.

## 5. Upstream reference

Heki documentation supplied for this integration target: https://hekicore.github.io/heki-docs/
