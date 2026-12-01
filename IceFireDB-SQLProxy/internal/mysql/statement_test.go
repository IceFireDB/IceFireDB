package mysql

import "testing"

func TestClassifyStatement(t *testing.T) {
	cases := []struct {
		sql  string
		want sqlKind
	}{
		{"SELECT 1", sqlKindRead},
		{"  \n\t select * from t", sqlKindRead},
		{"/* hint */ SELECT 1", sqlKindRead},
		{"-- comment\nSELECT 1", sqlKindRead},
		{"# comment\nSELECT 1", sqlKindRead},
		{"WITH x AS (SELECT 1) SELECT * FROM x", sqlKindRead},
		{"WITH x AS (SELECT 1), y AS (SELECT 2) SELECT * FROM x, y", sqlKindRead},
		{"WITH RECURSIVE t (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t) SELECT n FROM t", sqlKindRead},
		{"WITH x AS (SELECT 1) DELETE FROM t WHERE a IN (SELECT * FROM x)", sqlKindWrite},
		{"SHOW TABLES", sqlKindRead},
		{"DESC t", sqlKindRead},
		{"SET NAMES utf8mb4", sqlKindSession},
		{"SET autocommit = 0", sqlKindSession},
		{"SET NAMES utf8mb4", sqlKindSession},
		{"SET @@SESSION.sql_mode = 'STRICT_TRANS_TABLES'", sqlKindSession},
		{"SET GLOBAL max_connections = 10", sqlKindAdmin},
		{"SET @@GLOBAL.max_connections = 10", sqlKindAdmin},
		{"SET PERSIST max_connections = 10", sqlKindAdmin},
		{"GRANT SELECT ON db.* TO u", sqlKindAdmin},
		{"REVOKE SELECT ON db.* FROM u", sqlKindAdmin},
		{"CREATE USER u IDENTIFIED BY 'p'", sqlKindAdmin},
		{"ALTER USER u IDENTIFIED BY 'p'", sqlKindAdmin},
		{"DROP USER u", sqlKindAdmin},
		{"RENAME USER a TO b", sqlKindAdmin},
		{"CREATE TEMPORARY TABLE t (id INT)", sqlKindSession},
		{"DROP TEMPORARY TABLE t", sqlKindSession},
		{"USE db1", sqlKindSession},
		{"INSERT INTO t VALUES (1)", sqlKindWrite},
		{"update t set a = 1", sqlKindWrite},
		{"DELETE FROM t", sqlKindWrite},
		{"REPLACE INTO t VALUES (1)", sqlKindWrite},
		{"CREATE TABLE t (a int)", sqlKindWrite},
		{"CREATE DATABASE db2", sqlKindWrite},
		{"/* ALERT was never a keyword */ ALTER TABLE t ADD COLUMN b int", sqlKindWrite},
		{"DROP TABLE t", sqlKindWrite},
		{"TRUNCATE t", sqlKindWrite},
		{"RENAME TABLE a TO b", sqlKindWrite},
		{"LOAD DATA INFILE 'x' INTO TABLE t", sqlKindWrite},
		{"BEGIN", sqlKindBegin},
		{"begin work", sqlKindBegin},
		{"BEGIN TRANSACTION", sqlKindBegin},
		{"START TRANSACTION", sqlKindBegin},
		{"START TRANSACTION READ WRITE", sqlKindBegin},
		{"START REPLICA", sqlKindAdmin},
		{"COMMIT", sqlKindCommit},
		{"commit work", sqlKindCommit},
		{"ROLLBACK", sqlKindRollback},
		{"ROLLBACK WORK", sqlKindRollback},
		{"ROLLBACK TO SAVEPOINT sp1", sqlKindAdmin},
		{"CALL p()", sqlKindAdmin},
		{"KILL 12", sqlKindAdmin},
		{"FLUSH PRIVILEGES", sqlKindAdmin},
		{"PRAGMA something", sqlKindUnknown},
		{"", sqlKindUnknown},
		{";;", sqlKindUnknown},
	}
	for _, c := range cases {
		if got := classifyStatement(c.sql); got != c.want {
			t.Errorf("classifyStatement(%q) = %v, want %v", c.sql, got, c.want)
		}
	}
}

func TestClassifySQLBatch(t *testing.T) {
	cases := []struct {
		name      string
		sql       string
		wantKind  sqlKind
		wantCount int
		wantWrite bool
	}{
		{"single read", "SELECT 1", sqlKindRead, 1, false},
		{"trailing semicolon", "SELECT 1;   ", sqlKindRead, 1, false},
		{"empty at start", "  ; SELECT 1", sqlKindRead, 1, false},
		{"read then write", "SELECT 1; INSERT INTO t VALUES (1)", sqlKindWrite, 2, true},
		{"write then read", "INSERT INTO t VALUES (1); SELECT 1", sqlKindWrite, 2, true},
		{"injected comment write", "/* x */ ; INSERT INTO t VALUES (1)", sqlKindWrite, 2, true},
		{"semicolon inside literal", "INSERT INTO t VALUES ('a;b')", sqlKindWrite, 1, true},
		{"semicolon inside comment", "SELECT 1 /* ; DROP TABLE t */", sqlKindRead, 1, false},
		{"semicolon inside backtick", "SELECT `a;b` FROM t", sqlKindRead, 1, false},
		{"escaped quote", "SELECT 'it\\'s; fine'", sqlKindRead, 1, false},
		{"doubled quote", "SELECT 'it''s; fine'", sqlKindRead, 1, false},
		{"begin only", "BEGIN", sqlKindBegin, 1, false},
		{"begin then insert", "BEGIN; INSERT INTO t VALUES (1)", sqlKindWrite, 2, true},
		{"empty", "", sqlKindUnknown, 0, false},
	}
	for _, c := range cases {
		got := classifySQL(c.sql)
		if got.Kind != c.wantKind || got.Count != c.wantCount || got.Write != c.wantWrite {
			t.Errorf("%s: classifySQL(%q) = {%v %d %v}, want {%v %d %v}",
				c.name, c.sql, got.Kind, got.Count, got.Write, c.wantKind, c.wantCount, c.wantWrite)
		}
	}
}

func TestClassifySQLMarksDDL(t *testing.T) {
	for _, sql := range []string{
		"CREATE TABLE t (id INT)",
		"ALTER TABLE t ADD COLUMN b INT",
		"DROP TABLE t",
		"TRUNCATE TABLE t",
		"RENAME TABLE a TO b",
	} {
		if cls := classifySQL(sql); !cls.DDL || !cls.Write {
			t.Errorf("classifySQL(%q) = %+v, want a DDL write", sql, cls)
		}
	}
	for _, sql := range []string{
		"INSERT INTO t VALUES (1)",
		"GRANT SELECT ON db.* TO u",
		"CREATE TEMPORARY TABLE t (id INT)",
	} {
		if cls := classifySQL(sql); cls.DDL {
			t.Errorf("classifySQL(%q) marked as DDL, want not DDL", sql)
		}
	}
}

func TestTableNamesAfterWords(t *testing.T) {
	cases := map[string][]string{
		"CREATE TEMPORARY TABLE tt (id INT)":                 {"tt"},
		"CREATE TEMPORARY TABLE IF NOT EXISTS `T2` (id INT)": {"t2"},
		"DROP TEMPORARY TABLE IF EXISTS a, b":                {"a", "b"},
		"DROP TEMPORARY TABLE db.tt":                         {"tt"},
		"CREATE TEMPORARY TABLE tt (id INT) ENGINE=InnoDB":   {"tt"},
	}
	for stmt, want := range cases {
		got := tableNamesAfterWords(stmt, 3)
		if len(got) != len(want) {
			t.Errorf("tableNamesAfterWords(%q) = %v, want %v", stmt, got, want)
			continue
		}
		for i := range want {
			if got[i] != want[i] {
				t.Errorf("tableNamesAfterWords(%q) = %v, want %v", stmt, got, want)
			}
		}
	}
}

func TestReadOnlyAllowed(t *testing.T) {
	cases := []struct {
		sql  string
		want bool
	}{
		{"SELECT 1", true},
		{"SHOW TABLES", true},
		{"SET NAMES utf8mb4", true},
		{"BEGIN", true},
		{"COMMIT", true},
		{"INSERT INTO t VALUES (1)", false},
		{"/* c */ DELETE FROM t", false},
		{"  update t set a = 1", false},
		{"SELECT 1; DELETE FROM t", false},
		{"KILL 1", false},
		{"WEIRD COMMAND", false},
	}
	for _, c := range cases {
		if got := classifySQL(c.sql).readOnlyAllowed(); got != c.want {
			t.Errorf("readOnlyAllowed(%q) = %v, want %v", c.sql, got, c.want)
		}
	}
}

func TestReplicateSafe(t *testing.T) {
	cases := []struct {
		sql  string
		want bool
	}{
		{"INSERT INTO t VALUES (1)", true},
		{"ALTER TABLE t ADD COLUMN b int", true},
		{"SELECT 1", false},
		{"SET NAMES utf8mb4", false},
		{"KILL 1", false},
		{"INSERT INTO t VALUES (1); SELECT 1", true},
	}
	for _, c := range cases {
		if got := classifySQL(c.sql).replicateSafe(); got != c.want {
			t.Errorf("replicateSafe(%q) = %v, want %v", c.sql, got, c.want)
		}
	}
}

func TestUnterminatedBlockCommentIsNotRead(t *testing.T) {
	// An unterminated comment must never be mistaken for a safe read.
	if classifySQL("/* SELECT 1").Kind == sqlKindRead {
		t.Fatal("unterminated block comment classified as read")
	}
	if classifySQL("INSERT /* x").Kind != sqlKindWrite {
		t.Fatal("write followed by unterminated comment should stay a write")
	}
}
func TestTableRefs(t *testing.T) {
	cases := []struct {
		sql  string
		want []tableRef
	}{
		{"INSERT INTO t VALUES (1)", []tableRef{{name: "t"}}},
		{"insert into `T` (a) values (1)", []tableRef{{name: "t"}}},
		{"INSERT IGNORE INTO t (a) VALUES (1)", []tableRef{{name: "t"}}},
		{"INSERT INTO db.t VALUES (1)", []tableRef{{name: "db", qualified: true}}},
		{"UPDATE t SET a = 1", []tableRef{{name: "t"}}},
		{"UPDATE db.t SET a = 1", []tableRef{{name: "db", qualified: true}}},
		{"UPDATE a, t SET x = 1", []tableRef{{name: "a"}, {name: "t"}}},
		{"DELETE FROM t WHERE id = 1", []tableRef{{name: "t"}}},
		{"REPLACE INTO t VALUES (1)", []tableRef{{name: "t"}}},
		{"INSERT INTO perm SELECT * FROM tmp", []tableRef{{name: "perm"}, {name: "tmp"}}},
		{"UPDATE perm p JOIN tmp q ON p.id = q.id SET p.v = q.v", []tableRef{{name: "perm"}, {name: "tmp"}}},
		{"UPDATE perm SET t = 5 WHERE id = 1", []tableRef{{name: "perm"}}},
		{"INSERT INTO perm (t) VALUES (1)", []tableRef{{name: "perm"}}},
		{"INSERT INTO perm VALUES ('FROM t')", []tableRef{{name: "perm"}}},
		{"/* FROM t */ INSERT INTO perm VALUES (1)", []tableRef{{name: "perm"}}},
	}
	for _, c := range cases {
		got := tableRefs(c.sql)
		if len(got) != len(c.want) {
			t.Errorf("tableRefs(%q) = %+v, want %+v", c.sql, got, c.want)
			continue
		}
		for i := range c.want {
			if got[i] != c.want[i] {
				t.Errorf("tableRefs(%q) = %+v, want %+v", c.sql, got, c.want)
			}
		}
	}
}

func TestTempTableMatchIsPrecise(t *testing.T) {
	s := newSession(roleAdmin)
	s.addTempTable("t")

	for _, sql := range []string{
		"INSERT INTO t VALUES (1)",
		"UPDATE t SET a = 1",
		"DELETE FROM t WHERE id = 1",
		"INSERT INTO perm SELECT * FROM t",
	} {
		if !s.referencesTempTable(sql) {
			t.Errorf("%q should be recognised as session-local", sql)
		}
	}

	// A schema-qualified reference is the permanent table, and a column that happens to
	// share the name is not a table at all. Replicating those is mandatory: skipping
	// them would silently diverge from the local server.
	for _, sql := range []string{
		"INSERT INTO app.t VALUES (1)",
		"UPDATE app.t SET a = 1",
		"UPDATE perm SET t = 5 WHERE id = 1",
		"INSERT INTO perm (t) VALUES (1)",
		"INSERT INTO perm VALUES ('FROM t')",
	} {
		if s.referencesTempTable(sql) {
			t.Errorf("%q was wrongly treated as session-local", sql)
		}
	}
}
