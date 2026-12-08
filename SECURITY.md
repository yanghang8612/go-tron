# Security Policy

## Supported Versions

| Version | Supported |
| :--- | :---: |
| `v0.9.x` (Release Candidates) | Yes |
| `< v0.9.0` (`-dev` snapshots) | No |

## Reporting a Vulnerability

Please **do not** open public GitHub issues or pull requests for exploitable security vulnerabilities (consensus divergence, P2P denial-of-service, TVM soundness bugs, cryptographic flaws, or privilege/key-leakage issues).

Instead, report vulnerabilities privately to the repository maintainers via GitHub Private Vulnerability Reporting (Security Advisories) or direct maintainer contact, including:

1. Affected version (`gtron version`) and network (Mainnet / Nile / Private).
2. Clear reproduction steps, minimal proof-of-concept, or affected block/transaction reference.
3. Estimated impact (consensus split, node crash/OOM, resource exhaustion, RPC exposure, etc.).

## Operational Security Baseline

When running `gtron` in production:

- **Keep diagnostic endpoints loopback-only**: `--pprof.addr` and `--metrics.addr` default to `127.0.0.1` and carry no authentication. Never reverse-proxy `/debug/pprof/` or `/debug/log` to untrusted networks.
- **Protect witness & snapshot signing keys**: Supply SR keys via `GTRON_WITNESS_KEY` or a `0600`-permission `--witness.keys-file`, and snapshot Ed25519 keys via a `0640` root-owned file. Never embed keys in shell history or checked-in service files.
- **Authenticate SR backup failover**: Set `--backup.auth-key` and bind `--backup.listen-addr` to a private/VPN interface when operating active/standby Super Representative pairs.
- **Rate-limit public RPCs**: Place a reverse proxy (Nginx, Envoy, or cloud WAF) with request/connection limits in front of HTTP (`:8090`), JSON-RPC/WS (`:8545`), and gRPC (`:50051`) listeners.
