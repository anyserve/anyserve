# Security policy

## Supported versions

Security fixes target the latest minor release on `main`.

| Version | Supported |
| --- | --- |
| `0.8.x` | Yes |
| `< 0.8.0` | No |

## Reporting a vulnerability

Report security issues privately through [GitHub Security Advisories](https://github.com/anyserve/anyserve/security/advisories/new). Do not open a public GitHub issue for an undisclosed vulnerability.

Include the affected crate, binary, or deployment configuration, steps to reproduce the issue, and the impact you observed. We acknowledge reports within 72 hours and coordinate a fix before public disclosure.

## Trust model and security boundaries

AnyServe separates control-plane routing from worker execution. Understanding these boundaries helps you deploy safely.

- **Control plane trust boundary.** Clients and workers send job payloads and results through the control plane unless you configure an external object URI (`uri`) or an optional direct transfer path. Treat the control plane host as trusted for payload confidentiality. Built-in `[server.tls]` secures the gRPC listener; put the HTTP, WebSocket, and Console listener behind a TLS reverse proxy such as Caddy.
- **Outbound-only workers.** Workers open outbound HTTP/2 gRPC or `wss://` connections and expose zero inbound ports. A compromised control plane can still dispatch arbitrary payloads to any interface that a connected worker registers. Keep worker handlers narrow, validate inputs inside each handler, and run untrusted workloads in an OS or container sandbox.
- **Role and namespace isolation.** Client tokens authorize job submission, invocation, and Console access. Worker tokens authorize worker sessions and attempt execution only. Scoped and HMAC-signed tokens (`ANYSERVE_SCOPED_TOKENS` and `ANYSERVE_TOKEN_SIGNING_KEY`) restrict callers and workers to a single `namespace` and never grant operator access to `/metrics` or `/api/settings`.
- **Token revocation.** Signed tokens remain valid until expiration unless you configure `ANYSERVE_AUTH_REVOCATION_URL` (used with `plugins/anyserve-auth-github`). Static operator tokens (`ANYSERVE_CLIENT_TOKENS` and `ANYSERVE_WORKER_TOKENS`) load at startup and rotate on server restart.
- **Public demo and guest sandboxes.** `ANYSERVE_CONSOLE_PUBLIC_DEMO_NAMESPACE` exposes read-only unauthenticated access to one designated namespace and rejects all mutating or cross-namespace calls. Ephemeral `guest-*` sandboxes in `plugins/anyserve-auth-github` are disabled by default (`ANYSERVE_AUTH_GUEST_ENABLED=false`) and should always run with `runtime.tenant_quotas.prefix_overrides` as configured in [deploy/vps/server.toml](deploy/vps/server.toml).
- **Reverse proxy hardening.** Block `/metrics` and `/internal/*` at your edge proxy when running `deploy/vps` ([deploy/vps/Caddyfile.auth-github](deploy/vps/Caddyfile.auth-github)).

## Dependency security posture

AnyServe compiles `sqlx` with `default-features = false` and only the `sqlite` and `postgres` drivers enabled. `Cargo.lock` still records `sqlx-mysql` and its transitive `rsa 0.9.x` entry (`RUSTSEC-2023-0071`) because Cargo locks optional dependencies of resolved crates. Neither `sqlx-mysql` nor `rsa` compiles into any AnyServe crate or binary. You can verify this with `cargo tree --workspace --all-features --target all -i rsa`.
