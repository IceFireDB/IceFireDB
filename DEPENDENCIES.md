# Dependency Upgrade Policy

IceFireDB is a single Go module at the repository root with a committed `vendor/` tree.
This file records the upgrade constraints that `go.mod` cannot express: modules that have to
move together, the upstream API boundary that currently blocks the newest IPFS/libp2p stack,
and the gates every bump has to pass. It replaces the per-upgrade planning files that used to
live under `docs/superpowers/`, which went stale as soon as each upgrade landed.

## Workflow

- `go.mod`, `go.sum` and `vendor/` move in the same commit. CI runs `go mod tidy && go mod
  vendor` before it builds, so a stale vendor tree is not what gets tested.
- Never hand-edit `vendor/`. Resolve vendor conflicts by regenerating:

  ```sh
  GOSUMDB=sum.golang.org GOFLAGS=-mod=mod go mod tidy
  GOFLAGS=-mod=mod go mod vendor
  ```

- One upgrade per PR, with the verification ladder below copied into the description.
- No version caps in `.github/dependabot.yml`. A bump that cannot build stays open and red,
  which keeps the blocker visible and re-tested on every push to `main`; a `versions` range
  in `ignore` would also filter the same dependency's security updates.

## Modules that must move together

| Modules | Why | Extra gate |
| --- | --- | --- |
| `tidwall/redcon` + `tidwall/uhaha` | redcon v1.6.4 added `WriteBulkFrom` to the `redcon.Conn` interface; uhaha below v0.14.3 does not implement it, so bumping redcon alone fails to compile (`*localRedconConn does not implement redcon.Conn`). uhaha v0.14.3 requires redcon v1.6.4. | `go build`, `DRIVER=goleveldb go test -tags alltest`, `make test-integration`, RESP smoke |
| `tidwall/uhaha` + `hashicorp/raft`, `raft-boltdb/v2`, `go-msgpack/v2`, `go.etcd.io/bbolt`, tidwall `gjson/pretty/sjson/wal/tinylru` | uhaha v0.14.3 pulls these as indirect requirements; they are not independent upgrades. | `make test-integration` is mandatory: it covers leader churn and crash recovery under raft 1.8.0 |

## Blocked: the ctx-less kad-dht API

Current pins: `go-libp2p-kad-dht v0.38.0`, `ipfs/kubo v0.40.1`,
`hsanjuan/ipfs-lite v1.8.6`, `IceFireDB/icefiredb-crdt-kv v0.3.0`.

Verified against the module cache: `kad-dht v0.41.0` still exposes
`dht.New(ctx, h, opts...)` and `dual.New(ctx, h, opts...)`; `v0.42.0` dropped the leading
`context.Context` from both, and `kubo v0.43.0` is the first kubo pinned to a ctx-less
kad-dht (`v0.42.1`). The two consumers pinned here both still call the ctx-first form:

- `hsanjuan/ipfs-lite` v1.8.6, `util.go`: `dualdht.New(ctx, h, dhtOpts...)`
- `IceFireDB/icefiredb-crdt-kv` v0.3.0, `pkg/p2p/p2p.go`: `dht.New(ctx, nodehost, mode, peers)`

Neither has a newer release, so any `kad-dht >= 0.42` / `kubo >= 0.43` bump fails to build
(`too many arguments in call to dht.New`). Unblock in this order:

1. retag `IceFireDB/icefiredb-crdt-kv` (or carry an IceFireDB fork of `ipfs-lite`) with the
   ctx-less `dht.New` / `dual.New`;
2. move `ipfs-lite` to a release built on kad-dht >= 0.42;
3. then land `kubo 0.43.x` + `kad-dht 0.42.x` + the `go-libp2p` they require in one PR.

`go-libp2p` itself is not the API boundary: the compile errors in the kad-dht bump come from
the changed `dht.New` signature, not from go-libp2p.

## Forks

- `IceFireDB/uhaha`: the fork differs from upstream `tidwall/uhaha v0.11.3` only by removing
  the `-v` flag. IceFireDB sets `conf.Flag.Custom = true` and parses its own flags
  (`flags.go`), so the fork provides no behaviour we use and can be dropped in favour of
  upstream v0.14.3.
- Before adopting an upstream release over a fork, diff the vendored module against the
  upstream tag and record the delta in the PR:

  ```sh
  diff -ru "$(go env GOMODCACHE)/github.com/<owner>/<module>@v<fork>" \
           "$(go env GOMODCACHE)/github.com/<upstream>/<module>@v<tag>"
  ```

- Known repository issue: the root `.gitignore` pattern `IceFireDB` also ignores
  `vendor/github.com/IceFireDB/**`, so those fork directories are not tracked; CI recreates
  them with `go mod vendor`. A clean clone has to run `go mod vendor` before `go build ./...`
  succeeds. Fixing the ignore pattern is a separate change because it starts tracking those
  directories.

## Licences

The vendored tree is permissive: MIT, BSD-3-Clause, Apache-2.0 and MPL-2.0 (hashicorp
`raft` and `raft-boltdb/v2`). Licence Compliance (FOSSA) gates every PR; a
bump that adds a module, or rewrites a `LICENSE` file (the hashicorp modules moved their
copyright lines to IBM), needs a dashboard review, not a code change.

## Verification ladder

Copy the rows that apply into the PR description; leave the rest out rather than claiming
them.

| Change | Gate |
| --- | --- |
| Any bump | `go build ./...` |
| Any bump | `DRIVER=goleveldb go test -count=1 -tags alltest ./` |
| Driver-specific | `DRIVER=<driver> make test-compat` |
| `uhaha` / `hashicorp/raft` / `bbolt` | `make test-integration` |
| Raft transport or network code | `make test-partition` (needs Docker) |
| Security-driven bump | `govulncheck ./...` before and after |
| `IceFireDB-SQLProxy` touched | `go vet ./IceFireDB-SQLProxy/... && go test ./IceFireDB-SQLProxy/...` |
| Big tree churn | `make race` |
| Live check | `redis-cli SET/GET/DEL` against a dev binary |
