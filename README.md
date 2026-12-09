# mkq-relay

[![CI](https://github.com/Elythia-Network/mkq-relay/actions/workflows/ci.yml/badge.svg)](https://github.com/Elythia-Network/mkq-relay/actions/workflows/ci.yml)

A high-throughput ActivityPub relay built on [mkq](https://github.com/Elythia-Network/mkq),
a BullMQ-compatible job queue for Go.

- Mastodon-style relays (`Follow` of `as:Public`; Mastodon, Misskey, Firefish, ...)
- LitePub-style relays (`Follow` of the relay actor; Pleroma, Akkoma, ...), with follow-back
- Automatic or manual approval of subscriptions, domain block list, optional allowlist mode
- Admin CLI; queues visible in [bull-board](https://github.com/felixmosh/bull-board)

## How it works

```
POST /inbox ─▶ cheap checks (Host / Date / Digest, policy) ─▶ relay-inbox ─▶ 202
relay-inbox worker     : fetch key (cached) ─▶ verify signature ─▶ Follow/Undo or fan-out
relay-broadcast worker : store body once in Redis ─▶ one job per subscriber
relay-deliver worker   : sign and POST; retry with backoff; per-host circuit breaker
```

- The inbox answers without network I/O. Key fetching and signature verification run in workers.
- A relayed body is stored once in Redis (24h TTL) and shared by every delivery job;
  workers keep recently used bodies in memory.
- A host that keeps failing (transport errors / 5xx) opens a circuit breaker shared through
  Redis. Its jobs wait without spending retry attempts. `429 Retry-After` is honoured.
- Duplicate activities (same `id`) are fanned out once.
- State (subscribers, domain rules) lives in SQLite; every process reloads it on change
  via Redis Pub/Sub.

## Requirements

- Go 1.27.4+ (`GOTOOLCHAIN=auto` downloads it)
- Redis 7 with persistence and `maxmemory-policy noeviction`
- A TLS-terminating reverse proxy (ActivityPub requires https)

## Install

```sh
go install github.com/elythia-network/mkq-relay/cmd/relay@latest
```

## Quick start (Docker)

```sh
RELAY_DOMAIN=relay.example.com docker compose up -d
```

Point your reverse proxy at `127.0.0.1:8080`. Prometheus metrics are on `127.0.0.1:9090/metrics`.

Instances subscribe with:

| Software | URL to add |
|---|---|
| Mastodon, Misskey, Firefish, ... | `https://relay.example.com/inbox` |
| Pleroma, Akkoma | `https://relay.example.com/actor` |

## Configuration

All settings are environment variables.

| Variable | Default | Description |
|---|---|---|
| `RELAY_DOMAIN` | (required) | Public host name of the relay |
| `RELAY_LISTEN` | `:8080` | HTTP listen address |
| `RELAY_METRICS_LISTEN` | `127.0.0.1:9090` | Prometheus listen address (`off` to disable) |
| `RELAY_REDIS_URL` | `redis://localhost:6379/0` | Redis URL |
| `RELAY_DB_PATH` | `./data/relay.db` | SQLite database |
| `RELAY_KEY_PATH` | `./data/actor.pem` | Actor RSA key (generated if missing) |
| `RELAY_APPROVAL_MODE` | `auto` | `auto` accepts follows; `manual` keeps them pending |
| `RELAY_ALLOWLIST_MODE` | `false` | Only domains with an allow rule may subscribe |
| `RELAY_INBOX_CONCURRENCY` | `32` | Inbox verification workers |
| `RELAY_BROADCAST_CONCURRENCY` | `8` | Fan-out workers |
| `RELAY_DELIVER_CONCURRENCY` | `256` | Delivery workers |
| `RELAY_DELIVER_TIMEOUT` | `15s` | Timeout per outgoing request |
| `RELAY_DELIVER_ATTEMPTS` | `8` | Attempts per delivery (exponential backoff from 30s) |
| `RELAY_MAX_BODY_BYTES` | `1048576` | Maximum inbox body size |
| `RELAY_ALLOW_PRIVATE_ADDRESS` | `false` | Allow private/loopback targets and http URLs (testing only) |
| `RELAY_LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error` |

### Outbound HTTP (forward proxies)

Every outbound request (key fetches and deliveries) goes through an SSRF-safe transport:
destinations are resolved and refused if they are private, loopback or link-local, on every
new connection.

| Variable | Default | Description |
|---|---|---|
| `RELAY_PROXIES` | (direct) | Comma-separated forward proxies (`http`, `https`, `socks5`, `socks5h`), tried in order. When a proxy cannot be reached, the request is resent through the next one. `workers` places the [Workers relay](tools/workers-relay/README.md) at that position |
| `RELAY_PROXY_BYPASS_HOSTS` | | Comma-separated hosts sent directly (still SSRF-checked) |
| `RELAY_OUTGOING_ADDRESS` | | Local IP address to send from |
| `RELAY_OUTGOING_ADDRESS_FAMILY` | (both) | `ipv4` or `ipv6` |
| `RELAY_ALLOWED_PRIVATE_NETWORKS` | | Comma-separated CIDRs exempt from the private-address check |
| `RELAY_WORKERS_RELAY_ENDPOINT` | | Workers relay URL (https, no path); required when `RELAY_PROXIES` lists `workers` |
| `RELAY_WORKERS_RELAY_SECRETS` | | One or two shared secrets (two while rotating) |
| `RELAY_WORKERS_RELAY_PURPOSES` | `deliver` | `deliver` and/or `fetch` |
| `RELAY_WORKERS_RELAY_DAILY_LIMIT` | `90000` | Requests per UTC day before the Workers relay is skipped |
| `RELAY_WORKERS_RELAY_VIA_PROXY` | `false` | Reach the Worker through the forward proxies too |

There is no direct fallback: when proxies are configured and all of them are down, requests
fail and are retried later. Invalid proxy settings stop the relay at startup instead of silently
going direct. Error messages never include proxy URLs or secrets.

Example: two proxies with the Workers relay as the last resort.

```sh
RELAY_PROXIES=http://proxy-a.internal:3128,http://proxy-b.internal:3128,workers
RELAY_WORKERS_RELAY_ENDPOINT=https://mkq-relay-workers.example.workers.dev
RELAY_WORKERS_RELAY_SECRETS=...
```

Metrics: `relay_outbound_requests_total{purpose,result}`, `relay_outbound_route_up{route}`
(`route` is `proxy:<host:port>` or `workers`) and `relay_outbound_route_quota_reached{route}`.

## Admin CLI

```sh
relay subscriber list [--status pending|accepted]
relay subscriber accept <domain>   # approve a pending follow (manual mode)
relay subscriber reject <domain>   # reject a pending follow
relay subscriber remove <domain>   # drop a subscriber (sends Reject)

relay domain list [--rule block|allow]
relay domain block <domain> [--reason text]   # also removes matching subscribers
relay domain unblock <domain>
relay domain allow <domain>                    # for allowlist mode
relay domain disallow <domain>
```

With Docker: `docker compose exec relay relay subscriber list`.

A rule without a port (`example.com`) covers every port and all subdomains;
a rule with a port (`example.com:8443`) covers only that host and port.

`serve` also takes `--web=false` or `--workers=false` to split HTTP and worker processes
(they must share the SQLite file, i.e. run on the same host).

## Development

```sh
go test ./...                 # end-to-end tests use redis://127.0.0.1:6379/15
RELAY_TEST_REDIS_URL=redis://127.0.0.1:6379/14 go test ./internal/e2e
```

The end-to-end tests skip themselves if Redis is unreachable or the database holds keys they did
not create. Set `RELAY_TEST_REQUIRE_REDIS=1` to make them fail instead (CI does).

CI (`.github/workflows/ci.yml`) runs gofmt, `go mod tidy -diff`, `go vet` and `go test -race`
against a Redis service, the Workers relay tests, and a Docker build.
`vulncheck` (`.github/workflows/vulncheck.yml`) runs `govulncheck` on every push and pull request
and daily, and checks that the `golang` image in the Dockerfile matches the `go` version in
`go.mod` and is pinned by digest. When bumping Go, update `go.mod` and the Dockerfile together.

## License

AGPL-3.0. Parts of `internal/` are derived from
[elythia](https://github.com/Elythia-Network/elythia); see
[`internal/ELYTHIA_PROVENANCE.md`](internal/ELYTHIA_PROVENANCE.md).
