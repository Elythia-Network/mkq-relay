# Workers relay

A Cloudflare Worker that forwards one outbound request at a time. Listing `workers` in
`RELAY_PROXIES` makes it one of the outbound routes next to the forward proxies: when a
forward proxy is down, deliveries can still go out through the Worker.

The Worker and its tests are copied from
[elythia `tools/workers-relay`](https://github.com/Elythia-Network/elythia/tree/develop/tools/workers-relay)
(AGPL-3.0); see [`internal/ELYTHIA_PROVENANCE.md`](../../internal/ELYTHIA_PROVENANCE.md).
The wire protocol (the `X-Elythia-Relay-*` headers) is unchanged, so the same Worker serves
both elythia and this relay.

It has no dependencies. `src/index.ts` is the Worker; the tests run with `node --test`
(Node 22.18 or later):

```sh
cd tools/workers-relay && node --test test/index.test.ts
```

## Deploy

1. Change `name` in `wrangler.toml`.
2. Log in to Cloudflare. On a server without a browser, `npx wrangler login` cannot open one;
   create an API token from the "Edit Cloudflare Workers" template instead and pass it in the
   environment (also `CLOUDFLARE_ACCOUNT_ID` if you have several accounts):

   ```sh
   printf 'token: '; read -rs CLOUDFLARE_API_TOKEN && export CLOUDFLARE_API_TOKEN; echo
   ```

3. Deploy first, then set the secret. Until the secret is set, the Worker answers every
   request with 401, so the gap is safe.

   ```sh
   cd tools/workers-relay
   mkdir -p node_modules   # wrangler writes its cache into the nearest node_modules
   npx wrangler deploy
   S=$(openssl rand -hex 32)
   printf %s "$S" | npx wrangler secret put RELAY_SECRET
   ```

   Pipe the generated value instead of typing it. Keep `$S` in the shell until it is in the
   relay's configuration: Cloudflare cannot show it again.

4. Check the Worker. `{"version":"1"} 200` means the secret matches; `401` means it does not
   (or `secret put` has not propagated yet). The secret goes through stdin, not the command line.

   ```sh
   URL='https://<name>.<your-subdomain>.workers.dev'   # the URL wrangler deploy printed
   [ -n "$S" ] && printf 'X-Elythia-Relay-Auth: %s\n' "$S" | curl -sS -H @- -w ' %{http_code}\n' "$URL/health"
   ```

5. Configure the relay and restart it, then `unset S CLOUDFLARE_API_TOKEN`:

   ```sh
   RELAY_PROXIES=http://proxy-a.example:3128,workers
   RELAY_WORKERS_RELAY_ENDPOINT=https://<name>.<your-subdomain>.workers.dev
   RELAY_WORKERS_RELAY_SECRETS=<same value as RELAY_SECRET>
   # optional
   RELAY_WORKERS_RELAY_PURPOSES=deliver        # deliver and/or fetch
   RELAY_WORKERS_RELAY_DAILY_LIMIT=90000
   RELAY_WORKERS_RELAY_VIA_PROXY=false
   ```

   At least one forward proxy must be listed with `workers`: requests the Worker cannot carry
   (http destinations, purposes not listed) go to the proxies, never directly.

The Free plan allows 100,000 requests a day, reset at 00:00 UTC. The relay counts its own
requests in Redis (`relay:workersRelay:count:<date>`) and stops using the Worker for the rest of
the day after `RELAY_WORKERS_RELAY_DAILY_LIMIT` (default 90,000). Past Cloudflare's limit the
Worker answers Error 1027, which the relay also recognises and routes around.

## Rotating the secret

`secret put` takes effect immediately, so put the old value into `RELAY_SECRET_PREVIOUS` first:

1. `printf 'old: '; read -rs OLD; echo; printf %s "$OLD" | npx wrangler secret put RELAY_SECRET_PREVIOUS; unset OLD`
2. Generate and put a new `RELAY_SECRET` as in step 3 of Deploy.
3. Set `RELAY_WORKERS_RELAY_SECRETS` to the new value and restart the relay.
4. `npx wrangler secret delete RELAY_SECRET_PREVIOUS`

If `RELAY_WORKERS_RELAY_SECRETS` holds both values (`new,old`), steps 2 and 3 can happen in
either order: on a 401 the relay retries with the other secret and keeps using it.

## Protocol

One request per `GET /relay` or `POST /relay`.

| Header | Content |
|---|---|
| `X-Elythia-Relay-Auth` | Shared secret |
| `X-Elythia-Relay-URL` | Destination URL: https with a host name (IP addresses and `localhost` are refused) |
| `X-Elythia-Relay-Accept` | `Accept` for the destination |

Only `accept-language`, `content-type`, `date`, `digest`, `if-modified-since`, `if-none-match`,
`range`, `signature` and `user-agent` are forwarded; signed headers are not modified. Redirects
are returned, not followed. POST bodies need `Content-Length` and are limited to
`MAX_BODY_BYTES` (4 MiB). The Worker waits `TIMEOUT_MS` (15 s) for the destination, body
included, which is why only `deliver` and `fetch` may use it.

| Response | Meaning | Relay behaviour |
|---|---|---|
| with `X-Elythia-Relay: ok` | The destination's response | Used as is |
| `X-Elythia-Relay-Error: auth` (401) | Wrong secret | Retry with the other secret, else pause the Worker 30 s and use the next route |
| `X-Elythia-Relay-Error: protocol` (404, 405) | Wrong path or method (endpoint with a path, Worker version mismatch) | Pause 30 s, next route |
| `X-Elythia-Relay-Error: input` (4xx) | This request was refused; nothing was sent | Next route; the Worker stays in use |
| `X-Elythia-Relay-Error: unreachable` (502) | Could not reach the destination | Next route; the Worker stays in use |
| `X-Elythia-Relay-Error: unknown` (502) | Outcome unknown (connection dropped, timeout) | Not resent; the Worker stays in use |
| no marker | Cloudflare platform response | `error_code` 1027 (daily limit): next route, unused until 00:00 UTC; otherwise not resent, pause 30 s |

`GET /health` returns `{"version":"1"}` after authentication.

The Worker logs only the destination host, status, duration and failure kind — never bodies,
signatures or secrets (`npx wrangler tail`). Workers Logs (`observability` in `wrangler.toml`) is
off by default because it may record request headers, including the secret and signatures.

## Verification status

elythia verified on 2026-12-01 that deliveries sent through this Worker are accepted
(signatures verified) by Misskey-family servers. This relay uses the same Go client code
(`internal/safehttp`) but has not been verified against a deployed Worker yet.
