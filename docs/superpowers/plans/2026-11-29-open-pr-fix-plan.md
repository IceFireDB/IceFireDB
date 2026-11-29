# Open PR Fix Plan — 2026-11-29

> **For agentic workers:** This is an executable plan. Track progress with the checkboxes below. Every verification step is a command with an expected result; do not claim a step is done without pasting the output.

**Goal:** Dispose of all five open PRs on `IceFireDB/IceFireDB` — merge the two green dependency/feature PRs, supersede the one that cannot pass CI as opened, close the one that is blocked upstream, and close the one that is a stub — leaving `main` with green CI and a written reason for every closed PR.

**Architecture:** Green-first. Low-risk, already-validated merges land before any rework. The red PRs are diagnosed from CI annotations and fixed on *new* branches rather than force-pushed, so the Dependabot commits stay auditable. Closed PRs get a comment with the exact blocker and the condition that will make them landable.

**Baseline:** `origin/main` = `b5210504` (2026-11-27), Go 1.27.3, vendored modules.

---

## 1. Inventory (2026-11-29)

| PR | Title | Author | Head | Base | CI | Verdict |
|----|-------|--------|------|------|----|---------|
| [#1072](https://github.com/IceFireDB/IceFireDB/pull/1072) | `chore(deps): bump mattn/go-sqlite3 1.14.52 → 1.14.53` | dependabot | `dbae4a06` | `b5210504` | ✅ Build + Test | **Merge** |
| [#1070](https://github.com/IceFireDB/IceFireDB/pull/1070) | `feat(sqlproxy): release 1.0.0 with a trustworthy replication path` | gitsrc | `680a27db` | `a51a09f0` | ✅ Build + Test (incl. new SQLProxy jobs) | **Merge** |
| [#1044](https://github.com/IceFireDB/IceFireDB/pull/1044) | `chore(deps): bump tidwall/redcon 1.6.2 → 1.6.4` | dependabot | `520acaf0` | `8d3c3367` (2026-08-21) | ❌ Build + Test | **Supersede with coupled bump** |
| [#1075](https://github.com/IceFireDB/IceFireDB/pull/1075) | `chore(deps): bump libp2p/go-libp2p-kad-dht 0.38.0 → 0.43.1` | dependabot | `9fc7964b` | `b5210504` | ❌ Build + Test | **Close — blocked upstream** |
| [#959](https://github.com/IceFireDB/IceFireDB/pull/959) | `feat: Add WebRTC network transport layer with configurable network modes` | gitsrc | `e7fc0b2c` | `8712a860` (2025-10-31) | ⚠️ no CI runs (stale base) | **Close — stub implementation** |

Merge style used on `main` is squash (`chore(deps): … (#1076)`); keep that for the two merges.

**Branches pushed for this plan (2026-11-29):**

- `docs/pr-fix-plan-2026-11-29` — this document: [compare → open PR](https://github.com/IceFireDB/IceFireDB/compare/main...docs/pr-fix-plan-2026-11-29?expand=1)
- `fix/deps-redcon-uhaha` — the coupled redcon+uhaha bump: [compare → open PR](https://github.com/IceFireDB/IceFireDB/compare/main...fix/deps-redcon-uhaha?expand=1). It was cut before Tasks 1–2 merged; open it as Draft and rebase/redo the vendor step after they land.

---

## 2. Diagnosis of the failing PRs

### 2.1 #1044 — redcon 1.6.4 breaks the pinned uhaha

CI run `32445142419` (Build) and `32445142421` (Test), 2026-08-21, both failed. The Build annotation on `build-icefiredb-nosql` is the root cause:

```
vendor/github.com/tidwall/uhaha/uhaha.go:3415:
  cannot use conn.rc (variable of type *localRedconConn) as redcon.Conn value
  in argument to conn.lc.accept:
  *localRedconConn does not implement redcon.Conn (missing method WriteBulkFrom)
```

redcon v1.6.4 adds `WriteBulkFrom(int64, io.Reader)` to the `Conn` interface. uhaha v0.11.3 (pinned in `go.mod`) predates that method, so the vendored copy no longer satisfies the interface. The failing PR is not stale in *its own* change — the bump is correct but incomplete. uhaha v0.14.3 requires redcon v1.6.4 and implements the method, so the two modules must move together.

The red status is also several months old: the PR's base (`8d3c3367`) is 14 commits behind `main` and predates the Go 1.27.3 toolchain bump, so CI has not re-run since.

### 2.2 #1075 — kad-dht 0.43.1 / go-libp2p 0.52.0 outrun the IPFS cluster

CI run `46019179490` (Build) and `46019179343` (Test), 2026-11-27, both failed. Annotations:

```
vendor/github.com/ipfs/kubo/routing/delegated.go:357:  too many arguments in call to dht.New
vendor/github.com/hsanjuan/ipfs-lite/util.go:117:       too many arguments in call to dualdht.New
vendor/github.com/IceFireDB/icefiredb-crdt-kv/pkg/p2p/p2p.go:300:
  cannot use nodehost (host.Host) as dht.Option in dht.New
```

The PR also moves `go-libp2p` 0.51.0 → 0.52.0 (kad-dht 0.43.1 requires it), but the compile errors come from kad-dht itself: starting with **v0.42.0**, `dht.New` and the `dual.New` wrapper both dropped the leading `context.Context` parameter — `New(host, opts…)` instead of `New(ctx, host, opts…)`. The PR lands on 0.43.1, where that change is fully in effect, while every dependent pinned here still calls the ctx-first form.

| Module (vendored here) | Version | Calls / role | Builds against kad-dht 0.43.1? |
|---|---|---|---|
| `libp2p/go-libp2p-kad-dht` | 0.38.0 (main) / 0.43.1 (PR) | — | v0.42.0+ is the new ctx-less API |
| `libp2p/go-libp2p` | 0.51.0 (main) / 0.52.0 (PR) | required by kad-dht 0.43.1 | not the API break; large tree churn |
| `ipfs/kubo` | 0.40.1 | `dht.New(ctx, host, opts…)` (old) | ❌ |
| `hsanjuan/ipfs-lite` | 1.8.6 (**latest release**) | `dualdht.New(ctx, h, opts…)` (old) | ❌ |
| `IceFireDB/icefiredb-crdt-kv` | 0.3.0 (**latest release**) | `dht.New(ctx, nodehost, mode, peers)` (old) | ❌ |

The newest kubo (0.43.2) pins kad-dht **0.42.2** (new API) and go-libp2p 0.52, so kubo itself would be aligned — but ipfs-lite and the crdt-kv fork are not, and neither has a newer tag. A safe conservative target already exists and is planned: kad-dht 0.40.0 / kubo 0.41.0 (the core-dependency plan), which stay on the ctx-first API. kad-dht 0.43.1 has no supported consumer set in this repository today. This is the same blocker family as the fork-dependency coordination plan (plan 04).

### 2.3 #959 — WebRTC transport is a stub

The PR is nine new files (1265 lines), but none of it changes how Raft communicates:

- `main.go` only declares three unused flag variables. Nothing calls `transport.NewCustomTransport`, and nothing passes `networkMode` to the Raft/`uhaha` transport setup.
- In `transport/transport.go`, every RPC method (`Consumer`, `AppendEntries`, `RequestVote`, `InstallSnapshot`, `AppendEntriesPipeline`, `TimeoutNow`) falls back to the TCP transport. The comments say so explicitly ("WebRTC transport doesn't implement RPC yet").
- In `transport/webrtc/transport.go`, `Dial` creates an offer but never exchanges SDP (`// In a real implementation, we would exchange SDP with the remote peer`), `Dial`'s remote address is hard-coded to `127.0.0.1:11001`, and `WebRTCConn.Read` always returns `io.EOF` while `Write` returns `len(b)` without sending anything.
- The advertised `--webrtc-stun` / `--webrtc-turn` flags are never read; the constructor hard-codes `stun:stun.l.google.com:19302`.
- `transport/e2e_webrtc_test.go` is named E2E but only asserts that the wrapper was constructed, addresses are non-empty, and `EncodePeer`/`DecodePeer` round-trip through the mocked TCP transport.
- The branch is based on 2025-10-31 and has never had a CI run (GitHub shows no workflow runs for `e7fc0b2c`).

---

## 3. Pre-flight

- [ ] **Step 1: Configure the toolchain environment.** This workstation has `GOSUMDB=off`, which blocks Go's toolchain download (`verifying module: checksum database disabled by GOSUMDB=off`). Prefix every module-resolving command with `GOSUMDB=sum.golang.org`:

```bash
export GOSUMDB=sum.golang.org
go version          # must print go1.27.3 (from the toolchain directive)
```

- [ ] **Step 2: Fetch and confirm the baseline.**

```bash
git fetch origin
git log -1 --format='%h %ci %s' origin/main
go build ./... && echo "baseline build ok"
```

Expected: `b5210504 …` and `baseline build ok`.

- [ ] **Step 3: Remember the known-bad test.** `driver/ipfs-synckv` fails on `origin/main` too (reproduced 2026-11-29) with `error initializing plugins: already have a datastore named "badgerds"`. It requires a live IPFS daemon and is an **environment** failure, not a regression from any PR. Exclude it when judging PR verification:

```bash
go test -count=1 ./... 2>&1 | grep -v '^ok' | grep -v 'no test files'
# only driver/ipfs-synckv may appear
```

---

## 4. Execution tasks

### Task 1: Merge #1072 (go-sqlite3 1.14.53)

Green on `dbae4a06` (Build `46019190582`, Test `46019190436`). Vendor-only diff (7 files; `sqlite3-binding.c/h` is the SQLite amalgamation bump, `sqlite3.go` carries upstream's latest prepared-statement changes), no API change used by this repository, and the target is the published 1.14.53 release.

- [ ] **Step 1: Merge (squash) once CI is green.**

```bash
gh pr merge 1072 --squash --delete-branch
# without gh: https://github.com/IceFireDB/IceFireDB/pull/1072 → Squash and merge
```

- [ ] **Step 2: Verify on main.**

```bash
git pull --ff-only origin main
grep -n 'github.com/mattn/go-sqlite3' go.mod    # v1.14.53
cd IceFireDB-SQLite && go test -count=1 ./internal/sqlite/...
```

### Task 2: Merge #1070 (SQLProxy 1.0.0)

Green on `680a27db` (Build `42557120150`, Test `42557120161`) including the two CI jobs the PR itself adds (`sqlproxy` vet + race tests, `sqlproxy-e2e` with MySQL 8 and two proxy nodes). Six signed-off commits; 40 files, +4371/−372. Verified locally on 2026-11-29:

```text
go vet ./IceFireDB-SQLProxy/...                    → clean
go test -count=1 ./IceFireDB-SQLProxy/...          → all packages ok (0.8 s internal/mysql)
```

The PR touches `.github/workflows/test.yml`, `IceFireDB-SQLProxy/{Dockerfile,CHANGELOG.md,README.md,docs,config,Makefile,main.go}` and `internal/mysql`. It does not touch the root `go.mod` or the root Raft transport.

- [ ] **Step 1: Merge (squash).** Merge after Task 1 so the workflow file lands on the sqlite bump rather than the other way round.

```bash
gh pr merge 1070 --squash --delete-branch
```

- [ ] **Step 2: Verify on main.**

```bash
go vet ./IceFireDB-SQLProxy/...
go test -count=1 ./IceFireDB-SQLProxy/...
git log -1 --format='%s'            # feat(sqlproxy): ...
```

- [ ] **Step 3: Confirm the new gates exist** in `.github/workflows/test.yml`: jobs `sqlproxy` and `sqlproxy-e2e`.

### Task 3: Supersede #1044 with a coupled redcon+uhaha bump

**Do not push to the Dependabot branch.** Create a maintainer branch off the post-Task-1/2 `main`, move both modules, regenerate the vendor tree, and open a PR that references #1044. A draft branch is already pushed as `fix/deps-redcon-uhaha`, but it was cut before Tasks 1–2 merged; rebase it and regenerate `vendor/` so the sqlite bump is not reverted by the regeneration. Keep the PR in Draft until then.

- [ ] **Step 1: Create the branch from current main.**

```bash
git checkout -B fix/1044-redcon-uhaha origin/main
```

- [ ] **Step 2: Move both modules.**

```bash
export GOSUMDB=sum.golang.org
GOFLAGS=-mod=mod go get github.com/tidwall/redcon@v1.6.4 github.com/tidwall/uhaha@v0.14.3
```

Expected `go get` lines: redcon `v1.6.2 => v1.6.4`, uhaha `v0.11.3 => v0.14.3`. The uhaha bump also pulls `hashicorp/raft` 1.8.0, `raft-boltdb/v2` 2.4.2, `bbolt` 1.4.1, `go-msgpack/v2` 2.1.5 and the tidwall `gjson/match/pretty/redlog/sjson/wal/tinylru` family — record these in the PR body.

- [ ] **Step 3: Tidy and vendor.**

```bash
GOFLAGS=-mod=mod go mod tidy
go mod vendor
git status --short | wc -l          # expected ~229 files (module + vendor churn)
```

- [ ] **Step 4: Build + unit tests.**

```bash
go build ./...                      # 2026-11-29: passed in 2m39s
DRIVER=goleveldb go test -count=1 .
```

- [ ] **Step 5: Full suite, excluding the known ipfs-synckv environment failure.**

```bash
DRIVER=goleveldb go test -count=1 ./...
# 2026-11-29: only driver/ipfs-synckv failed, identical to origin/main
```

- [ ] **Step 6: Raft regression check (mandatory, because raft moved 1.7.3 → 1.8.0).**

```bash
make test-integration
# 2026-11-29: PASS, ok github.com/IceFireDB/IceFireDB 141.735s
```

- [ ] **Step 7: Live smoke test (redcon’s Writer now wraps a `bufio.Writer`; prove the RESP path still works).**

```bash
go build -o /tmp/icefiredb-smoke .
timeout 15 /tmp/icefiredb-smoke -a 127.0.0.1:11021 -d /tmp/ifdb-smoke &
sleep 5
redis-cli -p 11021 set smoke_key hello && redis-cli -p 11021 get smoke_key && redis-cli -p 11021 del smoke_key
# 2026-11-29: OK / hello / 1
```

- [ ] **Step 8: Commit, push, open the replacement PR.**

```bash
git add -A
git commit -s -m "chore(deps): bump redcon to 1.6.4 with uhaha 0.14.3

redcon v1.6.4 adds WriteBulkFrom to the Conn interface, which uhaha
v0.11.3 does not implement, so the two modules must move together.

Verified: go build ./..., go test ./... (except the pre-existing
ipfs-synckv plugin-registration failure), make test-integration, plus a
live SET/GET smoke run."
git push -u origin fix/1044-redcon-uhaha
```

Open the PR against `main` (web compare link), then comment on #1044 with a link to it and close #1044 as superseded:

```
Superseded by #<new>. redcon 1.6.4 adds WriteBulkFrom to redcon.Conn, so
uhaha must move to v0.14.3 in the same change; this PR only bumps redcon,
which is why Build/Test fail on vendor/github.com/tidwall/uhaha/uhaha.go.
```

- [ ] **Step 9: Confirm the new PR is green** on Build and Test before merging; merge squash and delete the branch.

### Task 4: Close #1075 and stop the Dependabot noise

- [ ] **Step 1: Comment and close #1075.** Use this text:

```
Closing: this bump cannot build against the rest of the vendored IPFS cluster.

The PR moves kad-dht to v0.43.1 and go-libp2p to v0.52.0 (required by
kad-dht). Starting with kad-dht v0.42.0, dht.New and dual.New dropped the
leading context.Context argument, but every dependent pinned here still calls
the ctx-first form:
- ipfs/kubo v0.40.1 calls dht.New(ctx, host, opts...)
- hsanjuan/ipfs-lite v1.8.6 (latest release) calls dualdht.New(ctx, h, opts...)
- IceFireDB/icefiredb-crdt-kv v0.3.0 (latest release) calls
  dht.New(ctx, nodehost, mode, peers)

kubo v0.43.2 does pin kad-dht v0.42.2 (new API), but ipfs-lite and the crdt-kv
fork would still break, and neither has a newer release. The conservative
kad-dht v0.40.0 / kubo v0.41.0 pair is the planned path; it stays on the
ctx-first API. Reopen this bump only after ipfs-lite (upstream or an IceFireDB
fork) and icefiredb-crdt-kv support the ctx-less API.
```

- [ ] **Step 2: Add ignore rules to `.github/dependabot.yml`** under the `gomod` update entry, with the reason inline:

```yaml
  - package-ecosystem: "gomod"
    directory: "/"
    schedule:
      interval: "daily"
    ignore:
      # Blocked until hsanjuan/ipfs-lite (v1.8.6, latest) and
      # IceFireDB/icefiredb-crdt-kv (v0.3.0, latest) support the ctx-less
      # dht.New / dual.New API introduced in kad-dht v0.42.0.
      # See docs/superpowers/plans/2026-11-29-open-pr-fix-plan.md §2.2.
      - dependency-name: "github.com/libp2p/go-libp2p-kad-dht"
        versions: [">= 0.42.0"]
      - dependency-name: "github.com/libp2p/go-libp2p"
        versions: [">= 0.52.0"]
      - dependency-name: "github.com/ipfs/kubo"
        versions: [">= 0.43.0"]
```

- [ ] **Step 3: Commit and open the config PR.** `docs(dependabot): block libp2p upgrades until ipfs-lite supports go-libp2p v0.52` (signed off).
- [ ] **Step 4: Verify no new branch appears** after the next Dependabot run: `git ls-remote --heads origin 'dependabot/go_modules/github.com/libp2p/*'`.

### Task 5: Close #959 (WebRTC stub)

- [ ] **Step 1: Comment and close** with the evidence from §2.3:

```
Closing as a stub. Nothing in this PR changes how Raft communicates:

- main.go defines --network-mode/--webrtc-stun/--webrtc-turn but never calls
  transport.NewCustomTransport and never wires it into the Raft transport.
- Every CustomTransport RPC method falls back to TCP ("WebRTC transport doesn't
  implement RPC yet").
- webrtc.Dial never exchanges SDP, hard-codes the remote address to
  127.0.0.1:11001, and WebRTCConn.Read always returns io.EOF while Write only
  returns len(b).
- The "E2E" tests only assert that the wrapper was constructed.

A real implementation needs: SDP/ICE signalling, DataChannel-backed net.Conn
(Read/Write/deadlines), and integration with the transport passed to
uhaha/raft. Happy to review that as a design issue or a new PR, rebased on
current main (this branch is based on 2025-10-31 and never ran CI).
```

- [ ] **Step 2: Optionally open a tracking issue** "Design: WebRTC transport for Raft" and link the closing comment.

### Task 6: Follow-ups (not required for the five PRs)

- [ ] Delete stale Dependabot branches for already-merged PRs (`miniredis/v2-2.40.0`, `multiformats/go-multihash-0.3.0`) if the repo does not auto-delete them:

```bash
git push origin --delete \
  dependabot/go_modules/github.com/alicebob/miniredis/v2-2.40.0 \
  dependabot/go_modules/github.com/multiformats/go-multihash-0.3.0
```

- [ ] Track the environment-only `driver/ipfs-synckv` failure in an issue so it stops being mistaken for PR regressions.
- [ ] Plan the coordinated IPFS bump (plan 04): retag `icefiredb-crdt-kv` with the ctx-less `dht.New`, adopt an `ipfs-lite` that supports kad-dht v0.42+, then move kubo 0.43.2 + kad-dht 0.42.2 + go-libp2p 0.52 in one change.
- [ ] After #1070 lands, `go vet ./IceFireDB-SQLite/...` still reports unreachable code in `IceFireDB-SQLite/pkg/mysql/client/{conn,resp}.go` — either a separate fix or an explicit `//nolint` with a comment.
- [ ] Push the local-only `docs/superpowers/plans/2026-10-11-key-dependency-upgrade*.md` commits (they exist on this workstation's `main`, not on `origin/main`) or keep the key-dependency upgrade work out of this plan's scope.

---

## 5. Verification ladder (apply to every task)

| Gate | Command | Expected |
|---|---|---|
| Build | `go build ./...` | exit 0 |
| Core tests | `DRIVER=goleveldb go test -count=1 .` | `ok` |
| Suite | `DRIVER=goleveldb go test -count=1 ./...` | only `driver/ipfs-synckv` may fail (known env issue) |
| Raft regression | `make test-integration` | `PASS` / `ok` |
| RESP smoke | `redis-cli` SET/GET/DEL | `OK` / value / `1` |
| SQLProxy | `go vet ./IceFireDB-SQLProxy/... && go test ./IceFireDB-SQLProxy/...` | clean / `ok` |
| CI | Build + Test on the PR head | green |

## 6. Success criteria

- [ ] `main` has #1072 and #1070 squash-merged, with green Build + Test.
- [ ] #1044 is closed as superseded and its replacement (coupled redcon+uhaha bump) is green and merged.
- [ ] #1075 is closed with the upstream-blocker comment, and `.github/dependabot.yml` suppresses the libp2p family until ipfs-lite supports go-libp2p v0.52.
- [ ] #959 is closed with the stub evidence, or converted to a design issue.
- [ ] `git ls-remote --heads origin 'dependabot/*'` shows no open branch older than the current baseline.
- [ ] The pre-existing `driver/ipfs-synckv` failure is documented as an environment issue, not attributed to any PR.

## 7. Session verification log (2026-11-29)

| Check | Result |
|---|---|
| `go build ./...` on `origin/main` | pass (4m05s, cold cache) |
| `go test -count=1 .` on `origin/main` | pass |
| `go test ./...` on `origin/main` | only `driver/ipfs-synckv` fails (reproduced again on `b5210504`; pre-existing) |
| `go vet ./IceFireDB-SQLProxy/...` on `pr-1070` | clean |
| `go test ./IceFireDB-SQLProxy/...` on `pr-1070` | all packages `ok` |
| `fix/deps-redcon-uhaha`: `go build ./...` | pass (2m39s) |
| `fix/deps-redcon-uhaha`: `go test -count=1 .` + `./...` | pass, except known ipfs-synckv |
| `fix/deps-redcon-uhaha`: `make test-integration` | `PASS`, `141.735s` |
| `fix/deps-redcon-uhaha`: live SET/GET/DEL | `OK` / `hello` / `1` |
| Dependabot PR #1075 annotations | 3× `dht.New` signature errors (kubo, ipfs-lite, crdt-kv) |
| Dependabot PR #1044 annotations | 3× missing `WriteBulkFrom` on `*localRedconConn` |
