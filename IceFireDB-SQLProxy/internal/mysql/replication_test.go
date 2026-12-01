package mysql

import "testing"

// captureEmit records every message a Handle publishes.
func captureEmit() (*[]*replicationMessage, func(*replicationMessage)) {
	var got []*replicationMessage
	return &got, func(msg *replicationMessage) { got = append(got, msg) }
}

// run feeds statements through afterExecute the way the query path would.
func run(t *testing.T, h *Handle, statements ...string) {
	t.Helper()
	for _, statement := range statements {
		cls := classifySQL(statement)
		if err := h.checkReadOnly(cls); err != nil {
			t.Fatalf("checkReadOnly(%q): %v", statement, err)
		}
		h.afterExecute(nil, cls, statement)
	}
}

func newTestHandle(role string) (*Handle, *[]*replicationMessage) {
	got, emit := captureEmit()
	return newHandle(nil, newSession(role), emit), got
}

func TestAutocommitWriteIsPublishedImmediately(t *testing.T) {
	h, got := newTestHandle(roleAdmin)
	run(t, h, "INSERT INTO t VALUES (1)")

	if len(*got) != 1 {
		t.Fatalf("published %d messages, want 1", len(*got))
	}
	msg := (*got)[0]
	if msg.Kind != messageKindSQL || len(msg.Statements) != 1 || msg.Statements[0] != "INSERT INTO t VALUES (1)" {
		t.Fatalf("unexpected message: %+v", msg)
	}
	if msg.Version != replicationProtocolVersion || msg.ID == "" {
		t.Fatalf("message envelope incomplete: %+v", msg)
	}
}

func TestTransactionIsPublishedAsOneBatch(t *testing.T) {
	h, got := newTestHandle(roleAdmin)
	run(t, h,
		"BEGIN",
		"INSERT INTO t VALUES (1)",
		"INSERT INTO t VALUES (2)",
		"SELECT 1",
		"COMMIT",
	)

	if len(*got) != 1 {
		t.Fatalf("published %d messages, want 1 batch", len(*got))
	}
	msg := (*got)[0]
	if msg.Kind != messageKindTxn {
		t.Fatalf("kind = %q, want %q", msg.Kind, messageKindTxn)
	}
	want := []string{"INSERT INTO t VALUES (1)", "INSERT INTO t VALUES (2)"}
	if len(msg.Statements) != len(want) {
		t.Fatalf("statements = %v, want %v", msg.Statements, want)
	}
	for i := range want {
		if msg.Statements[i] != want[i] {
			t.Fatalf("statements = %v, want %v", msg.Statements, want)
		}
	}
	if h.session.inTx {
		t.Fatal("session still in transaction after COMMIT")
	}
}

func TestRollbackDiscardsBatch(t *testing.T) {
	h, got := newTestHandle(roleAdmin)
	run(t, h, "BEGIN", "INSERT INTO t VALUES (1)", "ROLLBACK")

	if len(*got) != 0 {
		t.Fatalf("published %d messages after ROLLBACK, want 0", len(*got))
	}
	if h.session.inTx || h.session.buffer != nil {
		t.Fatal("session state not reset after ROLLBACK")
	}
}

func TestCommitWithoutWritesPublishesNothing(t *testing.T) {
	h, got := newTestHandle(roleAdmin)
	run(t, h, "BEGIN", "SELECT 1", "COMMIT")

	if len(*got) != 0 {
		t.Fatalf("published %d messages, want 0", len(*got))
	}
}

func TestCommitWithoutBeginIsNotAReplicationBatch(t *testing.T) {
	h, got := newTestHandle(roleAdmin)
	run(t, h, "INSERT INTO t VALUES (1)", "COMMIT")

	if len(*got) != 1 || (*got)[0].Kind != messageKindSQL {
		t.Fatalf("unexpected messages: %+v", *got)
	}
}

// TestBeginCommitsOpenBatch pins MySQL's rule that BEGIN (or START TRANSACTION)
// implicitly commits any transaction that is already open. Dropping the first batch
// would lose a write the local server has already committed.
func TestBeginCommitsOpenBatch(t *testing.T) {
	h, got := newTestHandle(roleAdmin)
	run(t, h, "BEGIN", "INSERT INTO t VALUES (1)", "BEGIN", "INSERT INTO t VALUES (2)", "COMMIT")

	if len(*got) != 2 {
		t.Fatalf("published %d messages, want 2 batches", len(*got))
	}
	if msg := (*got)[0]; msg.Kind != messageKindTxn || len(msg.Statements) != 1 || msg.Statements[0] != "INSERT INTO t VALUES (1)" {
		t.Fatalf("first batch = %+v, want the implicitly committed INSERT 1", msg)
	}
	if msg := (*got)[1]; msg.Kind != messageKindTxn || len(msg.Statements) != 1 || msg.Statements[0] != "INSERT INTO t VALUES (2)" {
		t.Fatalf("second batch = %+v, want the committed INSERT 2", msg)
	}
}

func TestAutocommitOffBuffersUntilCommit(t *testing.T) {
	h, got := newTestHandle(roleAdmin)
	h.session.autocommitOff = true
	run(t, h, "INSERT INTO t VALUES (1)", "INSERT INTO t VALUES (2)")
	if len(*got) != 0 {
		t.Fatalf("published %d messages while autocommit was off, want 0", len(*got))
	}
	run(t, h, "COMMIT")
	if len(*got) != 1 || (*got)[0].Kind != messageKindTxn {
		t.Fatalf("published %+v, want one txn batch", *got)
	}
}

func TestRollbackToSavepointTruncatesBatch(t *testing.T) {
	h, got := newTestHandle(roleAdmin)
	run(t, h,
		"BEGIN",
		"INSERT INTO t VALUES (1)",
		"SAVEPOINT s1",
		"INSERT INTO t VALUES (2)",
		"ROLLBACK TO SAVEPOINT s1",
		"INSERT INTO t VALUES (3)",
		"COMMIT",
	)
	if len(*got) != 1 {
		t.Fatalf("published %d messages, want one batch", len(*got))
	}
	want := []string{"INSERT INTO t VALUES (1)", "INSERT INTO t VALUES (3)"}
	if have := (*got)[0].Statements; len(have) != len(want) {
		t.Fatalf("statements = %v, want %v", have, want)
	} else {
		for i := range want {
			if have[i] != want[i] {
				t.Fatalf("statements = %v, want %v", have, want)
			}
		}
	}
}

func TestTempTableWritesStayLocal(t *testing.T) {
	h, got := newTestHandle(roleAdmin)
	run(t, h,
		"CREATE TEMPORARY TABLE tt (id INT PRIMARY KEY)",
		"INSERT INTO tt VALUES (1)",
		"UPDATE tt SET id = 2",
		"DROP TEMPORARY TABLE tt",
	)
	if len(*got) != 0 {
		t.Fatalf("published %d messages for session-local temporary tables, want 0", len(*got))
	}
	if stats.sessionLocal.Load() == 0 {
		t.Fatal("session-local skips were not counted")
	}
}

// TestQualifiedTableIsStillReplicated guards the boundary of the temporary-table rule:
// a schema-qualified reference is the permanent table, so it must be published even
// when a temporary table of the same name exists in this session.
func TestQualifiedTableIsStillReplicated(t *testing.T) {
	h, got := newTestHandle(roleAdmin)
	run(t, h, "CREATE TEMPORARY TABLE t (id INT PRIMARY KEY)")
	run(t, h, "INSERT INTO app.t VALUES (1)")
	if len(*got) != 1 {
		t.Fatalf("published %d messages, want the qualified write to be replicated", len(*got))
	}
}

// TestTempTablesSurviveCommit guards the split between transaction state and session
// state: COMMIT clears the batch but must not forget the session's temporary tables,
// which only the upstream connection reset drops.
func TestTempTablesSurviveCommit(t *testing.T) {
	h, got := newTestHandle(roleAdmin)
	run(t, h, "CREATE TEMPORARY TABLE tt (id INT PRIMARY KEY)")
	run(t, h, "BEGIN", "INSERT INTO t VALUES (1)", "COMMIT")
	before := len(*got)
	run(t, h, "INSERT INTO tt VALUES (2)")
	if len(*got) != before {
		t.Fatalf("a write to a temporary table was published after COMMIT: %+v", (*got)[before:])
	}
}

// TestSavepointOrderDistinguishesEqualPositions covers "SAVEPOINT a; SAVEPOINT b", where
// both savepoints share a buffer position: order, not position, decides which ones a
// ROLLBACK TO or RELEASE destroys.
func TestSavepointOrderDistinguishesEqualPositions(t *testing.T) {
	h, _ := newTestHandle(roleAdmin)
	run(t, h, "BEGIN", "SAVEPOINT a", "SAVEPOINT b", "INSERT INTO t VALUES (1)")

	if !h.session.rollbackToSavepoint("a") {
		t.Fatal("rollback to a should succeed")
	}
	if _, ok := h.session.savepoints["b"]; ok {
		t.Fatal("ROLLBACK TO a must destroy the later savepoint b")
	}
	if len(h.session.buffer) != 0 {
		t.Fatalf("buffer = %v, want the statement after a to be dropped", h.session.buffer)
	}
	if _, ok := h.session.savepoints["a"]; !ok {
		t.Fatal("ROLLBACK TO keeps the target savepoint")
	}

	// Rolling back to the later savepoint keeps the batch up to it.
	h2, _ := newTestHandle(roleAdmin)
	run(t, h2, "BEGIN", "INSERT INTO t VALUES (2)", "SAVEPOINT a", "SAVEPOINT b", "INSERT INTO t VALUES (3)")
	if !h2.session.rollbackToSavepoint("b") {
		t.Fatal("rollback to b should succeed")
	}
	if len(h2.session.buffer) != 1 || h2.session.buffer[0] != "INSERT INTO t VALUES (2)" {
		t.Fatalf("buffer = %v, want only the write before the savepoints", h2.session.buffer)
	}
	if _, ok := h2.session.savepoints["a"]; !ok {
		t.Fatal("ROLLBACK TO b must keep the earlier savepoint a")
	}

	// RELEASE destroys the named savepoint and every later one.
	h3, _ := newTestHandle(roleAdmin)
	run(t, h3, "BEGIN", "SAVEPOINT a", "SAVEPOINT b")
	h3.session.releaseSavepoint("a")
	if len(h3.session.savepoints) != 0 {
		t.Fatalf("RELEASE a must drop a and b, got %v", h3.session.savepoints)
	}
}

func TestDDLFlushesCommittedBatchFirst(t *testing.T) {
	h, got := newTestHandle(roleAdmin)
	run(t, h, "BEGIN", "INSERT INTO t VALUES (1)", "CREATE TABLE u (id INT)")
	if len(*got) != 2 {
		t.Fatalf("published %d messages, want a txn batch and the DDL", len(*got))
	}
	if (*got)[0].Kind != messageKindTxn || (*got)[1].Kind != messageKindSQL {
		t.Fatalf("message kinds = %q/%q, want txn/sql", (*got)[0].Kind, (*got)[1].Kind)
	}
	if h.session.inTx || len(h.session.buffer) != 0 {
		t.Fatal("DDL should have cleared the buffered transaction")
	}
}

func TestReadOnlySessionPublishesNothing(t *testing.T) {
	h, got := newTestHandle(roleReadonly)
	run(t, h, "SELECT 1", "SET NAMES utf8mb4", "BEGIN", "COMMIT")

	if len(*got) != 0 {
		t.Fatalf("published %d messages from a read-only session, want 0", len(*got))
	}
}

func TestReadOnlySessionRejectsWrites(t *testing.T) {
	h, _ := newTestHandle(roleReadonly)
	for _, statement := range []string{
		"INSERT INTO t VALUES (1)",
		"/* c */ DELETE FROM t",
		"ALTER TABLE t ADD COLUMN b int",
		"KILL 1",
		"UNKNOWN STATEMENT",
	} {
		if err := h.checkReadOnly(classifySQL(statement)); err == nil {
			t.Errorf("read-only session accepted %q", statement)
		}
	}
	for _, statement := range []string{"SELECT 1", "SHOW TABLES", "SET NAMES utf8mb4", "BEGIN", "COMMIT"} {
		if err := h.checkReadOnly(classifySQL(statement)); err != nil {
			t.Errorf("read-only session refused %q: %v", statement, err)
		}
	}
}

func TestCloseConnResetsSessionState(t *testing.T) {
	h, got := newTestHandle(roleAdmin)
	run(t, h, "BEGIN", "INSERT INTO t VALUES (1)")
	if !h.session.inTx {
		t.Fatal("expected an open transaction")
	}

	// conn is nil in this test; CloseConn would roll back on a real connection, so
	// only the session bookkeeping is exercised here.
	h.session.reset()
	if h.session.inTx || h.session.buffer != nil {
		t.Fatal("session not reset")
	}
	if len(*got) != 0 {
		t.Fatalf("published %d messages for an aborted transaction, want 0", len(*got))
	}
}

func TestDecodeReplicationMessage(t *testing.T) {
	msg := newReplicationMessage(messageKindTxn, roleAdmin, []string{"INSERT INTO t VALUES (1)"})
	payload, err := msg.encode()
	if err != nil {
		t.Fatalf("encode: %v", err)
	}

	decoded, legacy, err := decodeReplicationMessage(payload)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if legacy {
		t.Fatal("envelope decoded as legacy payload")
	}
	if decoded.ID != msg.ID || decoded.Kind != msg.Kind || len(decoded.Statements) != 1 {
		t.Fatalf("decoded = %+v, want %+v", decoded, msg)
	}

	if _, legacy, err := decodeReplicationMessage([]byte("INSERT INTO t VALUES (1)")); err != nil || !legacy {
		t.Fatalf("bare SQL should decode as legacy: legacy=%v err=%v", legacy, err)
	}
	if _, _, err := decodeReplicationMessage([]byte("{")); err == nil {
		t.Fatal("malformed JSON accepted")
	}
	if _, _, err := decodeReplicationMessage(nil); err == nil {
		t.Fatal("empty payload accepted")
	}
	if _, _, err := decodeReplicationMessage([]byte(`{"v":99,"stmts":["INSERT INTO t VALUES (1)"]}`)); err == nil {
		t.Fatal("unknown protocol version accepted")
	}
	if _, _, err := decodeReplicationMessage([]byte(`{"v":1,"stmts":[]}`)); err == nil {
		t.Fatal("envelope without statements accepted")
	}
}
