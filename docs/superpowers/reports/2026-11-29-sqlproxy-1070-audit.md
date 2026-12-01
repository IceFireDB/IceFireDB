# IceFireDB-SQLProxy 1.0.0 — audit of PR #1070

**Date:** 2026-11-29
**Scope:** PR [#1070](https://github.com/IceFireDB/IceFireDB/pull/1070) (`feat(sqlproxy): release 1.0.0
with a trustworthy replication path`), 38 files, +4315/−370, six signed-off commits, head
`680a27db`, base `a51a09f0`.
**Deliverable:** the decision document for this audit is
[`2026-11-29-sqlproxy-1.0.0-upgrade-roi-report.docx`](2026-11-29-sqlproxy-1.0.0-upgrade-roi-report.docx)
(why upgrade, how it works now, ROI model); this file is the engineering evidence behind it.

**Method:** read the whole replication path line by line, then prove every claim against a real
MySQL 8.0.46 instance, two live proxy processes and a MySQL-protocol client. Everything below has
a reproduction and, where fixed, a regression test.

**Verdict on the PR as opened:** the release narrative is broadly right — prepared statements,
transactions, read-only tenants, authentication, draining and observability are all real
improvements, and the CI it adds (unit + MySQL-8 two-node e2e) is a genuine gate. But the
transaction model only understood explicit `BEGIN`, and a "private" node still joined the public
IPFS DHT. Both are 1.0.0 blockers for a data-carrying proxy. They are fixed on top of the PR
(12 commits, see §6).

---

## 1. Findings

Severity is from the point of view of "a user puts data behind this".

| # | Severity | Finding | Evidence (before the fix) |
|---|----------|---------|--------------------------|
| 1 | **Critical** | `SET autocommit=0` sessions replicated writes that were then rolled back | `SET autocommit=0; INSERT (200); ROLLBACK` → local row gone, peer row present |
| 2 | **Critical** | `ROLLBACK TO SAVEPOINT` replicated the undone writes | `BEGIN; INSERT(210); SAVEPOINT s1; INSERT(220); ROLLBACK TO s1; COMMIT` → peer has 220 |
| 3 | **Critical** | One tenant's session state leaked into the next tenant on a pooled upstream connection | after `USE audit2; SET sql_mode='NO_BACKSLASH_ESCAPES'; SET @leak` → the next 2 clients also saw `audit2` / `NO_BACKSLASH_ESCAPES` / the variable |
| 4 | **Critical** | A node configured with `p2p.bootstrapPeers` still joined the public IPFS DHT | `sqlproxy_p2p_peers 131` on a two-node private test; 5 public bootstrap peers connected, `kad-dht` in `ModeServer` |
| 5 | High | Writes to temporary tables were published and failed on every peer | `CREATE TEMPORARY TABLE tt; INSERT INTO tt` → peer `apply_failed=1`, `ERROR 1146 Table 'audit.tt' doesn't exist` |
| 6 | High | DDL inside a transaction published the pre-DDL batch *after* the DDL | `BEGIN; INSERT(230); CREATE TABLE …; ROLLBACK` — batch order wrong relative to the implicit commit |
| 7 | High | `GRANT`/`REVOKE`/`CREATE USER`/`SET GLOBAL` were replicated as data writes | keyword tables classified them `sqlKindWrite` → published, and read-only tenants were allowed to run them |
| 8 | Medium | A signed message could be replayed indefinitely | the HMAC covers `ts`, but no receiver compared it to its clock; only the 4096-entry dedup ring stood in the way |
| 9 | Medium | A serving node could panic during shutdown | `sync: negative WaitGroup counter` in `untrackConn`, from registering a connection inside its own goroutine |
| 10 | Medium | `/healthz` was unavailable during p2p bring-up | debug endpoints started after `initP2P`, which can block ~30 s on service advertisement |
| 11 | Low | `make docker` used the wrong build context | `docker build -f Dockerfile .` contradicts the Dockerfile's own note that the context is the repo root |
| 12 | Low | The status packet never reflected `autocommit=0` | `SERVER_STATUS_AUTOCOMMIT` was fixed at connect time; the client kept believing autocommit was on |
| 13 | Low | `SHOW STATUS`-style state (session charset, default DB) was not restored on checkout | only transaction/autocommit/charset were reset, and only when the cached values disagreed |
| 14 | Info | E2E suite took 161 s and failed its first run in this environment | node health was blocked behind DHT advertising, and a public-DHT node is not reproducible off a public network |

### 1.1 Two more findings from the final re-check (both introduced by the fixes above, both fixed)

| # | Severity | Finding | Evidence |
|---|----------|---------|----------|
| 14 | High | `COMMIT` cleared the session's temporary-table bookkeeping, so a write to a temporary table **after** a `COMMIT` was published and failed on every peer | `CREATE TEMPORARY TABLE tt; BEGIN; INSERT INTO t; COMMIT; INSERT INTO tt` → peer `apply_failed` grew, `ERROR 1146` |
| 15 | Medium | Savepoints that share a buffer position (`SAVEPOINT a; SAVEPOINT b`) were both kept by `ROLLBACK TO a`, so a later `ROLLBACK TO b` would replay b's portion | unit test `TestSavepointOrderDistinguishesEqualPositions` reproduced on the position-based map |

Root cause of 14: transaction state and session state were cleared by the same `reset()`. They are now split — `resetForTransaction()` on COMMIT/ROLLBACK/BEGIN, full `reset()` only when the client disconnects (the upstream connection is reset then, which is what drops the temporary tables). Root cause of 15: savepoints were tracked by buffer position alone; they now carry a creation order as well, which is what MySQL uses to decide which ones a `ROLLBACK TO`/`RELEASE` destroys.

### What the PR gets right (verified, not assumed)

- Prepared statements: arguments are inlined as literals; `INSERT … VALUES (?,?)` reaches the peer.
- Explicit transactions: buffered, published as one `txn` message, applied atomically.
- Rolled-back explicit transactions and locally failed statements are never published.
- Read-only tenants are refused writes at both ends and are routed to the readonly pool.
- Inbound messages: HMAC, peer allow list, size and statement-count bounds, write-only filter.
- Connection lifecycle: retries with deadlines, pool `Close`, drain on shutdown, no nil deref.
- Observability: `/healthz` and `/metrics` on loopback with counters per rejection reason.

---

## 2. Root cause of #1 and #2 (the important one)

The replication state machine was driven by the *statement text*:

```go
switch cls.Kind { case sqlKindBegin: … case sqlKindCommit: … case sqlKindRollback: … }
```

Two things are wrong with that:

1. **Implicit transactions are invisible.** With `SET autocommit=0`, MySQL opens a transaction on
   the first write and commits on `COMMIT` or on `SET autocommit=1`. No `BEGIN` is ever sent, so
   every write was classified `replicated()` and published immediately — then the user's
   `ROLLBACK` undid it locally only.
2. **`SAVEPOINT`/`ROLLBACK TO`/`RELEASE` are not transaction boundaries.** They were classified
   `sqlKindAdmin`, and a batch that mixes admin and writes leaves `afterExecute` with no state
   change at all.

Also, `BEGIN` was treated as "start a new buffer", which silently dropped a buffer that MySQL had
already committed (a second `BEGIN` implicitly commits the first transaction).

The fix reads the truth from the upstream connection instead of guessing:

- after every statement, `conn.IsAutoCommit()` / `conn.IsInTransaction()` are consulted;
- a write is buffered when an explicit transaction is open **or** autocommit is off **or** the
  upstream reports an open transaction;
- the implicit commit is detected as the `SET autocommit=0 → 1` *transition*, which also flushes;
- `SAVEPOINT` records the buffer length, `ROLLBACK TO` truncates to it (and forgets later
  savepoints), `RELEASE` forgets them;
- a repeated `BEGIN` publishes the implicitly committed batch before starting a new one;
- DDL flushes the batch first (that is what MySQL committed) and then publishes itself alone.

Documented in `docs/replication.md` §"Message flow" and pinned by
`TestAutocommitOffBuffersUntilCommit`, `TestRollbackToSavepointTruncatesBatch`,
`TestBeginCommitsOpenBatch`, `TestDDLFlushesCommittedBatchFirst`, plus three new e2e subtests.

## 3. Session isolation (#3)

`prepareConn` reset a pooled connection only when it *detected* a difference, using values cached
on the client side. `client.Conn.db` and `.charset` are set by `UseDB`/`SetCharset`, but **not**
when the client runs `USE …` or `SET NAMES …` as SQL text — so the cache stayed stale, the reset
short-circuited, and the next client inherited the previous client's database, `sql_mode`, user
variables and temporary tables. Reproduced deterministically with three sequential clients.

The fix issues `COM_RESET_CONNECTION` (one round trip; rolls back, drops temp tables, clears user
variables and `sql_mode`, releases prepared statements), invalidates the client-side cache because
the server does *not* restore the default database or charset, then re-selects the pool's
`dbname` unconditionally. Servers older than 5.7.3 fall back to the previous explicit resets.

## 4. "Private" mode was not private (#4)

`bootstrapPeers` only skipped `bootstrapDHT`. The host still built the DHT with
`dht.Mode(dht.ModeServer)` and `dht.GetDefaultBootstrapPeerAddrInfos()`, and pubsub was still
constructed with `pubsub.WithDiscovery(...)`. Measured on a two-node test configured with
`bootstrapPeers`: **131 connected peers**, five of them public IPFS bootstrap nodes. A user who
configured a "private" cluster was announcing it to the public network and paying ~30 s of
advertisement latency at startup.

The fix: private mode builds the DHT as `ModeClient` with no bootstrap peers, and installs no
pubsub discovery. New `p2p.disablePublicDiscovery` covers the single-node / out-of-band case where
`bootstrapPeers` is empty. Measured after the fix: **1–2 peers** (the configured ones), and the
e2e suite dropped to 60 s.

## 5. Smaller findings, same audit

- **Temporary tables (#5).** `CREATE TEMPORARY TABLE` is now session state, the names are tracked
  per session, and a write whose target (or `INSERT … SELECT` source) is one of them is kept
  local and counted in `sqlproxy_replication_skipped_total{reason="session_local"}` instead of
  failing on peers.

  The first version of this check scanned *every* identifier in the statement, which would also
  have skipped `INSERT INTO db.t` (the permanent table) and `UPDATE other SET t = 5` — a silent
  divergence, the exact failure class this audit is about. It now parses table positions only
  (`INTO`/`FROM`/`UPDATE`/`JOIN`/`TABLE`, including comma-separated lists) and ignores
  schema-qualified references. Pinned by `TestTableRefs`, `TestTempTableMatchIsPrecise` and
  `TestQualifiedTableIsStillReplicated`, and re-checked live: a temp-table write is not published,
  a permanent write in the same session is published and applied, and `INSERT INTO audit.t` is
  published even while a temporary `t` shadows it.
- **DCL and server-wide `SET` (#7).** `GRANT`, `REVOKE`, `CREATE/ALTER/DROP/RENAME USER`,
  `CREATE/DROP ROLE`, `ALTER INSTANCE`, `SET GLOBAL|PERSIST|PERSIST_ONLY` are admin: node-local,
  refused to read-only tenants, never published.
- **Replays (#8).** A signed envelope whose `ts` is more than ±15 min from the receiver's clock is
  refused (`…{reason="stale"}`). Best-effort replication has no catch-up, so the window costs
  nothing real.
- **Shutdown panic (#9).** Connections are registered in the accept loop, before the serving
  goroutine starts, so `drain` cannot observe a zero counter and a late `Done` cannot go negative.
- **Debug endpoints (#10).** Started before p2p.
- **`make docker` (#11).** Context is now `..` (the repository root), matching the Dockerfile.
- **Autocommit status (#12).** Mirrored into the status packet after every statement.

---

## 6. Change set (on top of PR #1070)

| Commit | Subject |
|---|---|
| 1 | `fix(sqlproxy): replicate only what the upstream actually committed` (implicit transactions, savepoints, DDL ordering, temporary tables, DCL/global SET, autocommit status) |
| 1a | `fix(sqlproxy): match temporary tables by table position only` (the first version of the check would have skipped real writes) |
| 1b | `fix(sqlproxy): keep session state across a COMMIT and order savepoints` (findings 14 and 15) |
| 2 | `fix(sqlproxy): isolate pooled upstream sessions per tenant` |
| 3 | `fix(sqlproxy): isolate pooled upstream sessions per tenant` |
| 4 | `fix(sqlproxy): classify DCL and server-wide SET as node-local` |
| 5 | `fix(sqlproxy): keep private nodes off the public DHT` |
| 6 | `fix(sqlproxy): refuse replayed signed messages outside the clock window` |
| 7 | `fix(sqlproxy): register client connections before serving them` |
| 8 | `fix(sqlproxy): serve health endpoints before p2p bring-up` |
| 9 | `docs(sqlproxy): record the 1.0.0 audit findings` |

## 7. Verification log (2026-11-29)

| Check | Command | Result |
|---|---|---|
| Unit + race | `go test -race -count=1 ./IceFireDB-SQLProxy/...` | all packages `ok` |
| Vet | `go vet ./IceFireDB-SQLProxy/...` | clean (e2e tag too) |
| Build | `go build ./...` | ok |
| Root tests | `DRIVER=goleveldb go test -count=1 .` | ok |
| E2E | `cd IceFireDB-SQLProxy && make e2e` | `ok ... 54.833s`; 9/9 subtests PASS, incl. 3 new |
| Live run: autocommit=0 rollback | two proxies + MySQL 8.0.46 | peer does **not** get the row |
| Live run: autocommit=0 commit | same | peer gets the row |
| Live run: savepoint rollback | same | prefix row replicated, undone row not |
| Live run: DDL implicit commit | same | committed batch replicated before the DDL |
| Live run: temp-table write | same | `apply_failed 0`, `skipped 2` |
| Live run: session isolation | same | `sql_mode`/db/user-variable all default for the next clients |
| Live run: private peers | same | 1–2 peers (was 131) |
| Live run: bulk | same | 200/200 autocommit writes replicated |
| Live run: temp-table precision | same | temp write not published, permanent write in the same session published + applied, `INSERT INTO audit.t` published while a temporary `t` shadows the name |
| Merge with `main` (`9971ac68`, the go-sqlite3 bump) | `git merge origin/main` | no conflicts; `go build ./...`, `go vet`, `go test -race ./IceFireDB-SQLProxy/...`, `go test .`, `go test ./IceFireDB-SQLite/internal/sqlite/...` all pass |
| CI on the merged tree (`be1b6029`) | Test run [46265803607](https://github.com/IceFireDB/IceFireDB/actions/runs/46265803607) / Build [46265803597](https://github.com/IceFireDB/IceFireDB/actions/runs/46265803597) | **44/44 test jobs success, 0 failures** (incl. both SQLProxy jobs); 5/5 build jobs success |
| PR state | GitHub API | `mergeable: true`, `mergeable_state: clean`, 15 commits, 41 files, +5734/−391 |

Environment notes: `GOSUMDB=off` blocks the Go 1.27.3 toolchain download, so every module command
ran with `GOSUMDB=sum.golang.org`. `driver/ipfs-synckv` fails on `origin/main` as well
(`already have a datastore named "badgerds"`, needs a live IPFS daemon) and is not a regression.

CI on `4be88790` (run
[46259858879](https://github.com/IceFireDB/IceFireDB/actions/runs/46259858879) / Build
[46259858888](https://github.com/IceFireDB/IceFireDB/actions/runs/46259858888)):

| Job | Result |
|---|---|
| Build — nosql, sqlproxy, sqlite, redis-proxy, pubsub | all success |
| SQLProxy unit tests | success |
| SQLProxy end-to-end (MySQL 8 + two nodes) | success |
| `ipfssynckvtest (arm64)` (root driver matrix) | failure |

Re-run on `0006655d` (Test run
[46261040427](https://github.com/IceFireDB/IceFireDB/actions/runs/46261040427)): **44/44 jobs
success, 0 failures** — including `ipfssynckvtest`, which confirms the earlier red was flaky
rather than a regression. Build run
[46261040423](https://github.com/IceFireDB/IceFireDB/actions/runs/46261040423) is green too, and
PR #1070 now reports `mergeable: true, mergeable_state: clean` with 12 commits.

The single failure is the root module's `DRIVER=ipfs-synckv` matrix entry, which this change does
not touch (no root code, `go.mod`, `go.sum` or `vendor/` change) and which fails the same way on
unrelated Dependabot PRs (e.g. run `43551479000`, `43429100761`). It is the same environment
family as the local `already have a datastore named "badgerds"` failure. Follow-up: make that
matrix job deterministic (wait for the Kubo API, or run the driver suite instead of the root
`-tags alltest` suite).

## 8. Remaining, deliberately not changed

- Replication is still best-effort: no durable outbox, no anti-entropy, no conflict resolution.
  Adding any of those is a design change, not a fix, and the README says so.
- Argument inlining assumes the default SQL mode; under `NO_BACKSLASH_ESCAPES` a replicated literal
  can be misparsed. Fixing it properly means carrying the session's `sql_mode` in the envelope
  (a protocol version bump), which is out of scope for this audit. Documented in
  `docs/replication.md` §"Known semantic gaps".
- `LOAD DATA` is classified as a data write. It is replicated and will usually fail on a peer
  (file paths differ). Treating it as admin would silently skip legitimate bulk loads; left as is,
  documented.
- `pkg/mysql` remains a fork of the upstream library; only the defects found here were touched.
