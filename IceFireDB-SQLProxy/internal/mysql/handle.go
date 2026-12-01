package mysql

import (
	"errors"
	"fmt"
	"strings"

	"github.com/IceFireDB/IceFireDB/IceFireDB-SQLProxy/pkg/mysql/client"
	"github.com/IceFireDB/IceFireDB/IceFireDB-SQLProxy/pkg/mysql/mysql"
	"github.com/IceFireDB/IceFireDB/IceFireDB-SQLProxy/pkg/mysql/server"
	"github.com/sirupsen/logrus"
)

var (
	// errReadOnlyStatement refuses data and server-state changes from a read-only tenant.
	errReadOnlyStatement = errors.New("readonly user cannot execute write operations")
	// errStmtContext reports a prepared statement whose context is not ours.
	errStmtContext = errors.New("prepared statement context has unexpected type")
	// errUpstreamUnavailable is returned when a query arrives without an upstream
	// connection, which should not happen after a successful attach.
	errUpstreamUnavailable = errors.New("upstream database connection is not available")
)

// Handle serves one client connection against one upstream MySQL connection. It owns
// the session state needed to replicate writes correctly.
type Handle struct {
	conn    *client.Conn
	session *session
	// emit publishes a replication message. nil means replication is disabled.
	emit func(*replicationMessage)
	// pendingDB is the database the client asked for during the handshake, before the
	// tenant's role identified an upstream connection.
	pendingDB string
	// attachErr is why the session has no upstream connection. It is reported through the
	// normal command path so the client receives a proper MySQL error packet with the
	// right sequence number, instead of a connection that breaks mid-protocol.
	attachErr error
}

func newHandle(conn *client.Conn, sess *session, emit func(*replicationMessage)) *Handle {
	if sess == nil {
		sess = newSession(roleAdmin)
	}
	return &Handle{conn: conn, session: sess, emit: emit}
}

// attach binds the upstream connection and session once the tenant is authenticated. A
// database selected during the handshake is applied here, because the upstream
// connection does not exist yet at that point.
func (h *Handle) attach(conn *client.Conn, sess *session) error {
	if sess != nil {
		h.session = sess
	}
	h.conn = conn
	if conn == nil || h.pendingDB == "" {
		return nil
	}
	db := h.pendingDB
	h.pendingDB = ""
	return conn.UseDB(db)
}

// CloseConn is called when the client connection goes away. An open transaction is
// rolled back — closing a MySQL connection never commits it — and the connection is
// left clean for the pool.
func (h *Handle) CloseConn(c *server.Conn) error {
	return h.resetSession()
}

// resetSession discards any open transaction and its replication buffer. It is called
// both on an orderly disconnect (COM_QUIT) and when the client vanishes mid-session.
func (h *Handle) resetSession() error {
	inTx := h.session.inTx
	h.session.reset()
	if !inTx || h.conn == nil {
		return nil
	}
	return h.conn.Rollback()
}

// UseDB is called during the handshake and on COM_INIT_DB. During the handshake there is
// no upstream connection yet — the tenant's role is only known once the user is
// authenticated — so the requested database is remembered and applied on attach.
func (h *Handle) UseDB(c *server.Conn, dbName string) error {
	if h.conn == nil {
		if h.attachErr != nil {
			return h.attachErr
		}
		h.pendingDB = dbName
		return nil
	}
	return h.conn.UseDB(dbName)
}

func (h *Handle) HandleQuery(c *server.Conn, query string) (*mysql.Result, error) {
	if err := h.checkUpstream(); err != nil {
		return nil, err
	}
	cls := classifySQL(query)
	if err := h.checkReadOnly(cls); err != nil {
		return nil, err
	}

	res, err := h.conn.Execute(query)
	if err != nil {
		return nil, err
	}

	h.afterExecute(c, cls, query)
	return res, nil
}

func (h *Handle) HandleFieldList(c *server.Conn, table string, fieldWildcard string) ([]*mysql.Field, error) {
	if err := h.checkUpstream(); err != nil {
		return nil, err
	}
	return h.conn.FieldList(table, fieldWildcard)
}

func (h *Handle) HandleStmtPrepare(c *server.Conn, query string) (int, int, any, error) {
	if err := h.checkUpstream(); err != nil {
		return 0, 0, nil, err
	}
	stmt, err := h.conn.Prepare(query)
	if err != nil {
		return 0, 0, nil, err
	}
	return stmt.ParamNum(), stmt.ColumnNum(), stmt, nil
}

func (h *Handle) HandleStmtExecute(c *server.Conn, context any, query string, args []any) (*mysql.Result, error) {
	if err := h.checkUpstream(); err != nil {
		return nil, err
	}
	stmt, ok := context.(*client.Stmt)
	if !ok {
		return nil, errStmtContext
	}

	// Replication can only carry SQL text, so the parameters are inlined before the
	// statement is classified and published. A bare "INSERT ... VALUES (?)" would be
	// executed literally by a peer.
	statement, err := materialize(query, args)
	if err != nil {
		return nil, err
	}

	cls := classifySQL(statement)
	if err := h.checkReadOnly(cls); err != nil {
		return nil, err
	}

	res, err := stmt.Execute(args...)
	if err != nil {
		return nil, err
	}

	h.afterExecute(c, cls, statement)
	return res, nil
}

func (h *Handle) HandleStmtClose(c *server.Conn, context any) error {
	if h.conn == nil {
		return nil
	}
	stmt, ok := context.(*client.Stmt)
	if !ok {
		return errStmtContext
	}
	return stmt.Close()
}

func (h *Handle) HandleOtherCommand(c *server.Conn, cmd byte, data []byte) error {
	return fmt.Errorf("command %d is not supported", cmd)
}

// checkUpstream returns why this session cannot serve a statement, or nil.
func (h *Handle) checkUpstream() error {
	if h.conn != nil {
		return nil
	}
	if h.attachErr != nil {
		return h.attachErr
	}
	return errUpstreamUnavailable
}

// checkReadOnly refuses anything a read-only tenant must not run. The classifier
// answers "may this run at all"; unrecognised statements are refused too.
func (h *Handle) checkReadOnly(cls sqlClassification) error {
	if h.session.readOnly() && !cls.readOnlyAllowed() {
		recordRejected("readonly")
		return errReadOnlyStatement
	}
	return nil
}

// txnCommand identifies the transaction-control statements that affect the buffered
// replication batch. It is deliberately parsed from the statement text instead of the
// coarse classification, because ROLLBACK TO and RELEASE are admin statements that
// still change which buffered writes a COMMIT will publish.
type txnCommand int

const (
	txnNone txnCommand = iota
	txnBegin
	txnCommit
	txnRollback
	txnRollbackTo
	txnSavepoint
	txnRelease
)

// afterExecute replicates what just succeeded locally and advances the transaction
// state machine. It is only called after the local statement succeeded, so a failed
// write is never shared with peers.
func (h *Handle) afterExecute(c *server.Conn, cls sqlClassification, statement string) {
	s := h.session
	known, auto, inTx := h.upstreamState()

	if known {
		// Setting autocommit back on commits an implicit transaction. The transition
		// (not the statement text) is the reliable signal, so parse nothing.
		if s.autocommitOff && auto {
			h.flushBuffer(c)
		}
		s.autocommitOff = !auto
		// Mirror the upstream flag so drivers that read the status packet do not
		// believe autocommit is still on after SET autocommit=0.
		setAutocommitStatus(c, auto)
	}

	if cls.replicated() {
		if s.readOnly() {
			// Unreachable: read-only sessions are refused before execution.
			return
		}
		if s.referencesTempTable(statement) {
			// The write landed on a temporary table that exists only on this node's
			// upstream connection. Sending it to a peer would fail there, or hit a
			// permanent table with the same name.
			recordSessionLocalSkipped()
			return
		}
		if cls.DDL {
			// MySQL implicitly commits the current transaction before executing DDL.
			// Publish the committed batch first, then the DDL as its own message, so a
			// peer never replays a batch that a ROLLBACK could no longer undo here.
			h.flushBuffer(c)
			h.emitMessage(newReplicationMessage(messageKindSQL, s.role, []string{statement}))
			return
		}
		if s.inTx || (known && (!auto || inTx)) || (!known && s.autocommitOff) {
			// Explicit transaction, an implicit autocommit=0 transaction, or the unit
			// test path with no upstream connection: hold until COMMIT.
			s.buffer = append(s.buffer, statement)
			s.inTx = true
			setTransactionStatus(c, true)
			return
		}
		if len(s.buffer) > 0 {
			// Defensive: a batch the upstream already committed must not be dropped.
			h.flushBuffer(c)
		}
		h.emitMessage(newReplicationMessage(messageKindSQL, s.role, []string{statement}))
		return
	}

	if cls.Count != 1 {
		// A multi-statement batch is not executed by the upstream (the pool does not
		// enable CLIENT_MULTI_STATEMENTS), so it cannot change the state machine.
		return
	}

	// CREATE TEMPORARY TABLE / DROP TEMPORARY TABLE are session statements; remember
	// the names so later writes against them can be kept local.
	h.trackTempTables(statement)

	cmd, name := transactionCommand(statement)
	switch cmd {
	case txnBegin:
		// BEGIN implicitly commits whatever transaction was already open.
		if s.inTx || len(s.buffer) > 0 {
			h.flushBuffer(c)
		}
		s.resetForTransaction()
		s.inTx = true
		setTransactionStatus(c, true)
	case txnCommit:
		h.flushBuffer(c)
		setTransactionStatus(c, false)
	case txnRollback:
		s.resetForTransaction()
		setTransactionStatus(c, false)
	case txnRollbackTo:
		if !s.rollbackToSavepoint(name) {
			// The savepoint was not recorded (odd syntax or a lost statement). Replaying
			// writes that MySQL rolled back is worse than losing them, so discard.
			logrus.Warnf("ROLLBACK TO unknown savepoint %q: dropping %d buffered statement(s)",
				name, len(s.buffer))
			s.buffer = nil
			s.savepoints = nil
		}
		setTransactionStatus(c, true)
	case txnSavepoint:
		s.addSavepoint(name)
	case txnRelease:
		s.releaseSavepoint(name)
	default:
		if len(s.buffer) > 0 && known && !inTx {
			// LOCK TABLES, UNLOCK TABLES, ANALYZE and similar statements commit the
			// current transaction implicitly. Publish what the upstream committed.
			h.flushBuffer(c)
		}
	}
}

// trackTempTables updates the session's set of temporary table names. The statements
// were already accepted as session statements by the classifier.
func (h *Handle) trackTempTables(statement string) {
	first, second := leadingKeywords(statement)
	third, _ := readWord(statement, skipIgnorable(statement, afterWords(statement, 2)))
	switch {
	case first == "CREATE" && second == "TEMPORARY" && third == "TABLE":
		for _, name := range tableNamesAfterWords(statement, 3) {
			h.session.addTempTable(name)
		}
	case first == "DROP" && second == "TEMPORARY" && third == "TABLE":
		for _, name := range tableNamesAfterWords(statement, 3) {
			h.session.dropTempTable(name)
		}
	}
}

// tableNamesAfterWords reads the comma-separated table names that follow n leading
// words, skipping an optional IF [NOT] EXISTS clause. Names are lower-cased and any
// schema qualifier is dropped.
func tableNamesAfterWords(statement string, n int) []string {
	i := afterWords(statement, n)
	if i < 0 {
		return nil
	}
	if word, next := readWord(statement, i); word == "IF" {
		i = skipIgnorable(statement, next)
		word, next = readWord(statement, i)
		if word == "NOT" {
			i = skipIgnorable(statement, next)
			_, next = readWord(statement, i)
			i = skipIgnorable(statement, next)
		} else if word == "EXISTS" {
			i = skipIgnorable(statement, next)
		}
	}

	var names []string
	for i >= 0 && i < len(statement) {
		var name string
		if statement[i] == '`' {
			end := skipQuoted(statement, i)
			if end <= i+1 {
				return names
			}
			name = statement[i+1 : end-1]
			i = end
		} else {
			word, next := readWord(statement, i)
			if next < 0 {
				return names
			}
			name = word
			i = next
		}
		i = skipIgnorable(statement, i)
		if i < 0 {
			return names
		}
		if i < len(statement) && statement[i] == '.' {
			// Schema-qualified: keep the object name, drop the schema.
			i = skipIgnorable(statement, i+1)
			if i < 0 || i >= len(statement) {
				return names
			}
			if statement[i] == '`' {
				end := skipQuoted(statement, i)
				if end <= i+1 {
					return names
				}
				name = statement[i+1 : end-1]
				i = end
			} else {
				word, next := readWord(statement, i)
				if next < 0 {
					return names
				}
				name = word
				i = next
			}
			i = skipIgnorable(statement, i)
		}
		names = append(names, strings.ToLower(name))
		if i < 0 || i >= len(statement) || statement[i] != ',' {
			return names
		}
		i = skipIgnorable(statement, i+1)
	}
	return names
}

// upstreamState reports whether the upstream connection exposed its status flags, plus
// autocommit and transaction flags. Unit tests run with no upstream connection.
func (h *Handle) upstreamState() (known bool, auto bool, inTx bool) {
	if h.conn == nil {
		return false, true, h.session.inTx
	}
	return true, h.conn.IsAutoCommit(), h.conn.IsInTransaction()
}

// flushBuffer publishes the buffered writes as one transaction message and clears the
// transaction state. An empty buffer only resets the state; the session's temporary
// tables are untouched, because a COMMIT does not drop them.
func (h *Handle) flushBuffer(c *server.Conn) {
	if len(h.session.buffer) > 0 {
		h.emitMessage(newReplicationMessage(messageKindTxn, h.session.role, h.session.buffer))
	}
	h.session.resetForTransaction()
	setTransactionStatus(c, false)
}

// transactionCommand classifies a transaction-control statement and returns the
// savepoint name when it has one.
func transactionCommand(statement string) (txnCommand, string) {
	first, second := leadingKeywords(statement)
	switch first {
	case "BEGIN":
		if second == "" || second == "WORK" || second == "TRANSACTION" {
			return txnBegin, ""
		}
	case "START":
		if second == "TRANSACTION" {
			return txnBegin, ""
		}
	case "COMMIT":
		return txnCommit, ""
	case "END":
		if second == "" || second == "TRANSACTION" {
			return txnCommit, ""
		}
	case "ROLLBACK":
		if second != "TO" {
			return txnRollback, ""
		}
		// ROLLBACK TO [SAVEPOINT] name
		third, _ := readWord(statement, skipIgnorable(statement, afterWords(statement, 2)))
		if third == "SAVEPOINT" {
			return txnRollbackTo, identifierAfterWords(statement, 3)
		}
		return txnRollbackTo, identifierAfterWords(statement, 2)
	case "SAVEPOINT":
		return txnSavepoint, identifierAfterWords(statement, 1)
	case "RELEASE":
		if second == "SAVEPOINT" {
			return txnRelease, identifierAfterWords(statement, 2)
		}
	}
	return txnNone, ""
}

// afterWords returns the index just past n whitespace-separated words.
func afterWords(s string, n int) int {
	i := skipIgnorable(s, 0)
	for k := 0; k < n; k++ {
		_, next := readWord(s, i)
		if next < 0 {
			return -1
		}
		i = skipIgnorable(s, next)
	}
	return i
}

// identifierAfterWords reads the identifier that follows n words, accepting a
// backtick-quoted identifier. Savepoint names are case-insensitive.
func identifierAfterWords(s string, n int) string {
	i := afterWords(s, n)
	if i < 0 || i >= len(s) {
		return ""
	}
	if s[i] == '`' {
		end := skipQuoted(s, i)
		if end <= i+1 || end > len(s) {
			return ""
		}
		return strings.ToLower(s[i+1 : end-1])
	}
	name, _ := readWord(s, i)
	return strings.ToLower(name)
}

// setTransactionStatus keeps the status flags the client sees in line with the session,
// so drivers that track the explicit transaction state stay correct.
func setTransactionStatus(c *server.Conn, inTx bool) {
	if c == nil {
		return
	}
	if inTx {
		c.SetInTransaction()
		return
	}
	c.ClearInTransaction()
}

// setAutocommitStatus mirrors the upstream autocommit flag into the status packet the
// client receives. Without it a driver that ran SET autocommit=0 keeps seeing the
// connection as autocommit-capable while its writes are actually held in a transaction.
func setAutocommitStatus(c *server.Conn, on bool) {
	if c == nil {
		return
	}
	if on {
		c.SetStatus(mysql.SERVER_STATUS_AUTOCOMMIT)
		return
	}
	c.UnsetStatus(mysql.SERVER_STATUS_AUTOCOMMIT)
}

func (h *Handle) emitMessage(msg *replicationMessage) {
	if h.emit == nil {
		return
	}
	h.emit(msg)
}
