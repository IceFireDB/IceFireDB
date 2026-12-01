# Changelog

All notable changes to IceFireDB-SQLProxy are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project
follows the version reported by `IceFireDB-SQLProxy --version`. The proxy is part of the
IceFireDB repository's single Go module, so there is one release per repository version.

## [1.0.0]

The first release that can be trusted with data. Previous versions replicated SQL text on a
best-effort channel but silently lost prepared-statement writes, split transactions across nodes,
had a read-only mode that never took effect, and could leak or crash on a failed upstream
connection.

### Added

- `/healthz` and `/metrics` on `127.0.0.1:<debug.port>`, behind the existing `debug.enable`
  switch: upstream pool health, replication published/applied/dropped/failed counters, rejection
  reasons by label, p2p peer count, and this node's peer ID and multiaddrs.
- `p2p.authToken` (HMAC-SHA256 message signing) and `p2p.allowedPeers` (peer ID allow list).
  Unset values keep the old permissive behaviour and log a warning.
- `p2p.bootstrapPeers`: explicit peer multiaddrs for private clusters, which disables public DHT
  discovery and makes startup deterministic.
- `p2p.disablePublicDiscovery`: keeps a node off the public IPFS DHT even when no
  `bootstrapPeers` are configured (single-node trials, out-of-band dials). In private mode the
  node runs the DHT as a client with no bootstrap peers and installs no pubsub discovery, so it
  never dials the public network on its own.
- `sqlproxy_replication_skipped_total{reason="session_local"}`: counts writes kept local because
  they target a session-local temporary table.
- `userlist[].role` (`admin` by default, or `readonly`), which routes a tenant to the readonly
  upstream pool.
- `server.idleTimeout` and `server.writeTimeout` to drop stalled clients.
- Graceful shutdown: SIGTERM/SIGINT stop accepting, drain in-flight connections for 5s, close
  upstream pools, and exit 0. A second signal exits immediately.
- `make vet`, `make test`, `make e2e`, `make docker`, and a Dockerfile
  (build context: the repository root).
- End-to-end suite against a real MySQL 8 instance with two proxy nodes.
- `docs/replication.md`: message envelope, bounds, failure modes, divergence detection.

### Fixed

- **Prepared statements were never replicated correctly**: the published text still contained
  `?` placeholders, so a peer either failed the statement or inserted a literal `?`. Arguments
  are now inlined as MySQL literals (binary, numeric, temporal and `NULL` values included).
- **Transactions were replicated statement by statement**, handing peers a partial transaction
  that committed there independently. They are now buffered and published as one batch at
  `COMMIT`, and discarded on `ROLLBACK`.
- **`ALTER` was never replicated**: the keyword list contained `ALERT`. Classification is now
  lexical, ignores comments and whitespace, splits multi-statement batches, resolves `WITH`
  CTEs, and covers `REPLACE`, `TRUNCATE`, `RENAME`, `GRANT`, `REVOKE` and `LOAD`.
- **Read-only mode never worked**: connections always took a connection from the admin pool, and
  the check compared the upstream connection's user name against `mysql.readonly.user`, which
  never matched. Role-based pool routing makes it effective, and the classifier refuses every
  statement that is not provably a read or a session statement.
- **Inbound messages were executed unauthenticated**: any peer that joined the topic could run
  arbitrary SQL, including `DROP TABLE`, on the local MySQL. Messages are now authenticated,
  bounded, de-duplicated, and restricted to data-changing statements.
- **A failed `popConn` returned a nil connection with a nil error**, so a proxy whose MySQL was
  down dereferenced nil on the next client connection. Retries now return the error, and the
  failure is reported to the client as `ERROR 1040` per statement instead of a protocol desync.
- **`popConn` could block forever**: the pool was asked for a connection with the process
  context, which never expires. Each attempt now has a deadline.
- **`Handle.CloseConn` committed connections instead of rolling back**: it called `Commit` when
  the session was *not* in a transaction and never rolled back an open one.
- **Connection leaks**: connections left in a transaction were neither returned to the pool nor
  closed, the incoming per-sender connection map dropped connections on the floor, and a peer
  that never sent `COMMIT` held a connection and its locks forever.
- **The pool's background goroutines never stopped**, so every restart leaked two goroutines and
  its idle connections. `Pool.Close` now stops them.
- **`asyncSQL` panicked in a loop** when a topic subscription closed; closed channels are now
  handled and the per-sender map is not resurrected in a broken state.
- **`Accept` errors panicked the process**; they are now logged and retried with a backoff.
- **SIGTERM called `os.Exit(0)`**, skipping every defer: pools were never closed and in-flight
  queries were killed mid-response.
- **The publish path blocked client writes** on an unbuffered channel; publishing is now
  non-blocking and reports drops.
- **The server never reported `SERVER_STATUS_AUTOCOMMIT`**, so clients that track the session
  state believed autocommit was off. It is now the initial status flag, and it is updated when
  the upstream connection's autocommit mode changes.
- **Writes rolled back under `SET autocommit=0` were replicated.** The state machine only tracked
  explicit `BEGIN`, so JDBC/PDO-style sessions (autocommit off, `INSERT`, `ROLLBACK`) published
  every write before its transaction ended. Implicit transactions are now detected from the
  upstream connection's status flags, buffered like explicit ones, and flushed at `COMMIT`, at
  the implicit commit of `SET autocommit=1`, or at DDL.
- **`COMMIT` forgot the session's temporary tables**, so a write to one after a commit was published and
  failed on every peer. Transaction state and session state are now reset separately: a commit clears
  the batch, and only the upstream connection reset (on checkout or disconnect) drops temporary tables.
- **Savepoints sharing a buffer position were both kept by `ROLLBACK TO`**, so a later rollback to the
  newer one replayed part of the batch. Savepoints now carry a creation order, which is what MySQL uses
  to decide which ones a `ROLLBACK TO`/`RELEASE` destroys.
- **`ROLLBACK TO SAVEPOINT` still replicated the undone writes.** Savepoints are now tracked with
  their buffer position, so the batch is truncated to the savepoint; `RELEASE SAVEPOINT` and a
  repeated `BEGIN` (which commits implicitly) are handled the same way.
- **DDL inside a transaction published the pre-DDL batch after the DDL.** MySQL commits the
  open transaction before executing DDL, so the buffered writes are now published first and the
  DDL is published on its own, matching what the local server actually committed.
- **A write against a temporary table was published and failed on every peer.** Temporary tables
  are created on one upstream connection and never exist on a peer; writes whose target (or
  `INSERT … SELECT` source) is one of them are now kept local and counted, and
  `CREATE/DROP TEMPORARY TABLE` is classified as session state instead of a replicated write.
  The check only looks at table positions and ignores schema-qualified references, so a real
  write to `db.t` is never swallowed by a temporary table that happens to share its name.
- **One tenant's session state leaked into the next tenant.** A pooled connection handed to a new
  client could carry the previous client's `USE`, `SET sql_mode`, user variables and temporary
  tables. Checkout now issues `COM_RESET_CONNECTION` and re-selects the pool's database, falling
  back to explicit resets on servers that predate the command.
- **A node configured with `bootstrapPeers` still joined the public IPFS DHT.** The DHT was a
  server with the default public bootstrap peers and pubsub discovery was installed regardless of
  mode, so a "private" cluster advertised itself on the public network and waited ~30s on service
  advertisement. Private mode now uses a client-mode DHT with no public bootstrap peers and no
  discovery.
- **`GRANT`/`REVOKE`/`CREATE USER`/`SET GLOBAL` were replicated as data writes**, so account and
  server changes were replayed on peers. They are now admin statements: node-local, refused to
  read-only tenants, never published.
- **Signed messages could be replayed indefinitely.** The HMAC covered the timestamp but nothing
  checked it; a signed envelope older or newer than 15 minutes is now refused
  (`…{reason="stale"}`), independent of the de-duplication ring.
- **Shutdown could panic a serving node.** Tracking a client connection happened inside the
  connection goroutine, so a drain could observe a zero counter and then a late `Done` panicked
  the process. Registration now happens in the accept loop before the goroutine starts.
- **The debug endpoints were started after p2p bring-up**, leaving `/healthz` unavailable during
  the (potentially slow) DHT phase. They now start first.
- **`make docker` built from the wrong context** (`-f Dockerfile .` while the file says the
  context is the repository root); it now builds with the root as context.
- `go vet ./...` failures (unreachable code) and the dead `NewMySQLProxy` constructor.
- A configuration file that could not be read panicked with a stack trace; it now produces a
  readable error and exit code 1.

### Changed

- `config/config.yaml` gained commented examples for the new options. Existing configuration
  files keep working unchanged: every new field is optional and defaults to the previous
  behaviour, except that `debug.enable: true` now actually serves the debug endpoints.
- Batch classification is conservative: a statement whose leading keyword is not recognised is
  refused for read-only tenants and is not replicated.
- Logs no longer print the full statement text at info level on the replication path; statements
  are logged at debug level, and failures are logged with the message id.
- The `pkg/mysql` fork was left structurally intact; only the specific defects above were fixed.

### Known limitations

- Replication remains best-effort: no consensus, no conflict resolution, no catch-up for a peer
  that was offline. See `docs/replication.md`.
- Pre-1.0.0 nodes cannot replicate to 1.0.0 nodes when `p2p.authToken` is configured.
