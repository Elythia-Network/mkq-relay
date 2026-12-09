# Code derived from elythia

The following packages are copied from
[Elythia-Network/elythia](https://github.com/Elythia-Network/elythia)
(AGPL-3.0), branch `develop`, commit
`6e81f20efac6a76a9151c698a73964bcf1f29da7` (2026-12-09).

Only import paths were rewritten (`github.com/elythia-network/elythia/internal/` -> `github.com/elythia-network/mkq-relay/internal/`)
unless noted otherwise.

| Local path | Upstream path | Notes |
|---|---|---|
| `internal/safehttp/` | `internal/safehttp/` | whole package |
| `internal/deliveryhealth/` | `internal/core/deliveryhealth/` | whole package |
| `internal/misc/jsdate/` | `internal/misc/jsdate/` | whole package |
| `internal/testutil/miniredis.go` | `internal/testutil/miniredis.go` | single file |
| `internal/activitypub/{signature,keypair,multikey,public_key_cache,inbox_admission,client}.go` and their tests | `internal/activitypub/` | subset of the package |
| `internal/activitypub/export_test.go` | `internal/activitypub/export_test.go` | |

Local additions inside copied packages (not from upstream):

- `internal/activitypub/context.go`: constants that upstream defines in `types.go`
  (`ContextURL`, `SecurityContextURL`, `MimeType`, `LDMimeType`) plus `PublicCollection`.
- `internal/activitypub/helpers_test.go`: the `within` helper that upstream defines in
  `input_fuzz_test.go`.

When syncing with upstream, diff these files against the commit above first.
