package mysql

import "strings"

// Tenant roles a client connection can authenticate as. The role decides which
// upstream connection pool the session is served from and whether writes are
// accepted at all.
const (
	roleAdmin    = "admin"
	roleReadonly = "readonly"
)

// session is the per-client-connection state needed to replicate writes correctly:
// the role the connection authenticated as, whether a transaction is open, and the
// statements executed inside it.
//
// A transaction is replicated as one batch at COMMIT time. Publishing statements as
// they run would hand peers a partial transaction — a lone INSERT with no BEGIN and
// no COMMIT, which commits immediately there and cannot be rolled back with it.
//
// The same bookkeeping covers the implicit transactions MySQL opens when autocommit
// is disabled, which is how JDBC, PDO and many ORMs run. Buffered statements are
// published at COMMIT (or at the implicit commit that SET autocommit=1 and DDL
// perform) and discarded on ROLLBACK, so a rolled-back write never reaches a peer.
type session struct {
	role   string
	inTx   bool
	buffer []string
	// autocommitOff mirrors the upstream connection's autocommit flag. It is read
	// from the server status flags after every statement, not configured.
	autocommitOff bool
	// savepoints maps a lower-cased savepoint name to the number of buffered
	// statements present when it was created, so ROLLBACK TO can truncate the batch.
	savepoints map[string]int
	// tempTables holds the lower-cased names of the temporary tables this session
	// created on its upstream connection. A write that touches one of them is
	// session-local: replicating it would either fail on a peer or, worse, hit a
	// permanent table with the same name there.
	tempTables map[string]struct{}
}

func newSession(role string) *session {
	return &session{role: normalizeRole(role)}
}

// normalizeRole maps a configured role onto the roles the proxy understands. An
// unknown or missing role is admin, which is the behaviour every pre-1.0.0 tenant had.
func normalizeRole(role string) string {
	if strings.EqualFold(strings.TrimSpace(role), roleReadonly) {
		return roleReadonly
	}
	return roleAdmin
}

// readOnly reports whether the session must be refused data writes.
func (s *session) readOnly() bool { return s.role == roleReadonly }

// addTempTable remembers a temporary table name for the rest of the session.
func (s *session) addTempTable(name string) {
	if name == "" {
		return
	}
	if s.tempTables == nil {
		s.tempTables = make(map[string]struct{})
	}
	s.tempTables[name] = struct{}{}
}

// dropTempTable forgets a temporary table name.
func (s *session) dropTempTable(name string) {
	delete(s.tempTables, name)
}

// referencesTempTable reports whether a statement mentions one of the session's
// temporary tables. The match is a whole-word, case-insensitive comparison of every
// identifier in the statement, which is conservative in the safe direction: a false
// positive merely keeps a write local to this node.
func (s *session) referencesTempTable(statement string) bool {
	if len(s.tempTables) == 0 {
		return false
	}
	for _, word := range identifiers(statement) {
		if _, ok := s.tempTables[word]; ok {
			return true
		}
	}
	return false
}

// reset drops any open transaction, its buffered statements and its savepoints.
// Temporary tables are a property of the upstream connection (which is reset on
// checkout), so they are dropped here too.
// autocommitOff is a property of the upstream connection and deliberately survives a
// COMMIT: a client that disabled autocommit stays in that mode until it says otherwise.
func (s *session) reset() {
	s.inTx = false
	s.buffer = nil
	s.savepoints = nil
	s.tempTables = nil
}

// addSavepoint records the current batch position under the savepoint name.
func (s *session) addSavepoint(name string) {
	if name == "" {
		return
	}
	if s.savepoints == nil {
		s.savepoints = make(map[string]int)
	}
	s.savepoints[name] = len(s.buffer)
}

// rollbackToSavepoint truncates the batch to the named savepoint and drops the
// savepoints created after it. It reports false when the name is unknown.
func (s *session) rollbackToSavepoint(name string) bool {
	if name == "" {
		return false
	}
	pos, ok := s.savepoints[name]
	if !ok {
		return false
	}
	if pos < len(s.buffer) {
		s.buffer = s.buffer[:pos]
	}
	for n, p := range s.savepoints {
		if p > pos {
			delete(s.savepoints, n)
		}
	}
	return true
}

// releaseSavepoint drops the named savepoint and every savepoint created after it.
func (s *session) releaseSavepoint(name string) {
	if name == "" {
		return
	}
	pos, ok := s.savepoints[name]
	if !ok {
		return
	}
	for n, p := range s.savepoints {
		if p >= pos {
			delete(s.savepoints, n)
		}
	}
}
