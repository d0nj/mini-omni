package store_test

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/d0nj/mini-omni/internal/store"
)

func loadDDL(t *testing.T, path string) []string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	clean := store.StripComments(string(b))
	var stmts []string
	for _, s := range strings.Split(clean, ";") {
		if s = strings.TrimSpace(s); s != "" {
			stmts = append(stmts, s)
		}
	}
	return stmts
}

func openGraphDB(t *testing.T) (*store.Manager, *store.Database) {
	t.Helper()
	mgr, err := store.NewManager(t.TempDir())
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	ddl := loadDDL(t, `../server/testdata/schema.spanner.sql`)
	db, err := mgr.CreateDatabase(context.Background(), "projects/default/instances/default/databases/test-opt", ddl)
	if err != nil {
		t.Fatalf("create db: %v", err)
	}
	return mgr, db
}

func TestFTS5SearchSpecialCharsAndFallback(t *testing.T) {
	_, db := openGraphDB(t)
	ctx := context.Background()

	rows := [][]any{
		{"n1", "function", "handlePayment", "payments::handlePayment", "src/pay.ts", "typescript", 1, 10, 0, 1, "Processes foo.bar requests", "fn handlePayment()", 1, 0, 1, 1700000000},
		{"n2", "method", "foo.bar", "pkg/a/b-c::foo.bar", "src/pkg.ts", "go", 5, 15, 0, 1, "Handles a*b^c and (baz) 'q' \"dq\"", "func foo.bar()", 1, 0, 2, 1700000001},
		{"n3", "variable", "literal_100%", "mod::literal_100%", "src/lit.ts", "typescript", 2, 4, 0, 1, "exact \\ match", "const literal_100%", 0, 0, 3, 1700000002},
	}
	for _, r := range rows {
		if _, err := db.SQL.ExecContext(ctx, `INSERT INTO nodes (id, kind, name, qualified_name, file_path, language, start_line, end_line, start_column, end_column, docstring, signature, is_exported, is_async, file_seq, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`, r...); err != nil {
			t.Fatalf("insert node: %v", err)
		}
	}

	nonNodesSQL, _ := store.TranslateQuery(`SELECT id FROM other_table WHERE SEARCH(name_tokens, @rq)`, map[string]any{"rq": "foo.bar"})
	if strings.Contains(nonNodesSQL, "nodes_fts") || !strings.Contains(nonNodesSQL, "LIKE") {
		t.Fatalf("expected non-nodes SEARCH fallback to LIKE, got: %s", nonNodesSQL)
	}

	ftsSQL, _ := store.TranslateQuery(`SELECT id FROM nodes WHERE SEARCH(name_tokens, @rq)`, map[string]any{"rq": "payments::handle"})
	if !strings.Contains(ftsSQL, "nodes_fts MATCH") {
		t.Fatalf("expected nodes SEARCH to use FTS5 MATCH, got: %s", ftsSQL)
	}

	cases := []struct {
		name  string
		query string
		param string
		want  string
	}{
		{"dot_in_name", "SELECT id FROM nodes WHERE SEARCH(name_tokens, @rq)", "foo.bar", "n2"},
		{"dot_in_doc", "SELECT id FROM nodes WHERE SEARCH(doc_tokens, @rq)", "foo.bar", "n1"},
		{"double_colon_qname", "SELECT id FROM nodes WHERE SEARCH(qname_tokens, @rq)", "payments::handle", "n1"},
		{"slash_dash_qname", "SELECT id FROM nodes WHERE SEARCH(qname_tokens, @rq)", "a/b-c", "n2"},
		{"parens_in_doc", "SELECT id FROM nodes WHERE SEARCH(doc_tokens, @rq)", "(baz)", "n2"},
		{"star_caret_in_doc", "SELECT id FROM nodes WHERE SEARCH(doc_tokens, @rq)", "a*b^c", "n2"},
		{"double_quote", "SELECT id FROM nodes WHERE SEARCH(doc_tokens, @rq)", `foo"bar`, ""},
		{"single_quote", "SELECT id FROM nodes WHERE SEARCH(doc_tokens, @rq)", `foo'bar`, ""},
		{"only_punctuation_dash", "SELECT id FROM nodes WHERE SEARCH(name_tokens, @rq)", "---", ""},
		{"only_punctuation_star", "SELECT id FROM nodes WHERE SEARCH(name_tokens, @rq)", "***", ""},
		{"only_quotes", "SELECT id FROM nodes WHERE SEARCH(name_tokens, @rq)", `"'()`, ""},
		{"prefix_match", "SELECT id FROM nodes WHERE SEARCH(name_tokens, @rq)", "handlePay", "n1"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sqlText, args := store.TranslateQuery(tc.query, map[string]any{"rq": tc.param})
			qr, err := db.ReadSQL.QueryContext(ctx, sqlText, args...)
			if err != nil {
				t.Fatalf("query failed (%s): %v", sqlText, err)
			}
			defer qr.Close()
			var got []string
			for qr.Next() {
				var id string
				if err := qr.Scan(&id); err != nil {
					t.Fatalf("scan: %v", err)
				}
				got = append(got, id)
			}
			if err := qr.Err(); err != nil {
				t.Fatalf("rows err: %v", err)
			}
			if tc.want != "" {
				found := false
				for _, id := range got {
					if id == tc.want {
						found = true
						break
					}
				}
				if !found {
					t.Fatalf("expected %q in %v (sql=%s)", tc.want, got, sqlText)
				}
			}
		})
	}

	subSQL, subArgs := store.TranslateQuery(`SELECT id FROM nodes WHERE SEARCH_SUBSTRING(name_prefix_tokens, @sub)`, map[string]any{"sub": "100%"})
	if !strings.Contains(subSQL, "nodes_trigram MATCH") {
		t.Fatalf("expected nodes SEARCH_SUBSTRING >=3 chars to use nodes_trigram MATCH, got: %s", subSQL)
	}
	var subIDs []string
	sr, err := db.ReadSQL.QueryContext(ctx, subSQL, subArgs...)
	if err != nil {
		t.Fatalf("substring query failed (%s): %v", subSQL, err)
	}
	defer sr.Close()
	for sr.Next() {
		var id string
		if err := sr.Scan(&id); err != nil {
			t.Fatalf("scan: %v", err)
		}
		subIDs = append(subIDs, id)
	}
	if len(subIDs) != 1 || subIDs[0] != "n3" {
		t.Fatalf("expected exact substring match [n3], got %v", subIDs)
	}

	dotSubSQL, dotSubArgs := store.TranslateQuery(`SELECT id FROM nodes WHERE SEARCH_SUBSTRING(name_prefix_tokens, @sub)`, map[string]any{"sub": "foo.bar"})
	if !strings.Contains(dotSubSQL, "nodes_trigram MATCH") {
		t.Fatalf("expected foo.bar SEARCH_SUBSTRING to use nodes_trigram MATCH, got: %s", dotSubSQL)
	}
	var dotSubIDs []string
	dsr, err := db.ReadSQL.QueryContext(ctx, dotSubSQL, dotSubArgs...)
	if err != nil {
		t.Fatalf("foo.bar substring query failed (%s): %v", dotSubSQL, err)
	}
	defer dsr.Close()
	for dsr.Next() {
		var id string
		if err := dsr.Scan(&id); err != nil {
			t.Fatalf("scan: %v", err)
		}
		dotSubIDs = append(dotSubIDs, id)
	}
	if len(dotSubIDs) != 1 || dotSubIDs[0] != "n2" {
		t.Fatalf("expected exact substring match [n2], got %v", dotSubIDs)
	}

	for _, sc := range []string{`foo"bar`, `foo'bar`, `a:b-c*d`, `_%_`} {
		scSQL, scArgs := store.TranslateQuery(`SELECT id FROM nodes WHERE SEARCH_SUBSTRING(name_prefix_tokens, @sub)`, map[string]any{"sub": sc})
		if !strings.Contains(scSQL, "nodes_trigram MATCH") {
			t.Fatalf("expected %q to use nodes_trigram MATCH, got: %s", sc, scSQL)
		}
		scr, err := db.ReadSQL.QueryContext(ctx, scSQL, scArgs...)
		if err != nil {
			t.Fatalf("special char trigram query %q failed (%s): %v", sc, scSQL, err)
		}
		_ = scr.Close()
	}

	shortSubSQL, shortSubArgs := store.TranslateQuery(`SELECT id FROM nodes WHERE SEARCH_SUBSTRING(name_prefix_tokens, @sub)`, map[string]any{"sub": "oo"})
	if strings.Contains(shortSubSQL, "nodes_trigram") || !strings.Contains(shortSubSQL, "LIKE") {
		t.Fatalf("expected 2-char SEARCH_SUBSTRING fallback to LIKE, got: %s", shortSubSQL)
	}
	var shortIDs []string
	shsr, err := db.ReadSQL.QueryContext(ctx, shortSubSQL, shortSubArgs...)
	if err != nil {
		t.Fatalf("short substring query failed (%s): %v", shortSubSQL, err)
	}
	defer shsr.Close()
	for shsr.Next() {
		var id string
		if err := shsr.Scan(&id); err != nil {
			t.Fatalf("scan: %v", err)
		}
		shortIDs = append(shortIDs, id)
	}
	if len(shortIDs) != 1 || shortIDs[0] != "n2" {
		t.Fatalf("expected short substring match [n2], got %v", shortIDs)
	}
}

func TestInUnnestUsesIndex(t *testing.T) {
	_, db := openGraphDB(t)
	ctx := context.Background()

	params := map[string]any{"paths": []string{"src/a.ts", "src/b.ts", "src/c.ts"}}
	sqlText, args := store.TranslateQuery(`SELECT id, kind, name, file_path, start_line FROM nodes WHERE file_path IN UNNEST(@paths)`, params)
	rows, err := db.ReadSQL.QueryContext(ctx, "EXPLAIN QUERY PLAN "+sqlText, args...)
	if err != nil {
		t.Fatalf("explain failed: %v", err)
	}
	defer rows.Close()
	var details []string
	for rows.Next() {
		var id, parent, notused int
		var detail string
		if err := rows.Scan(&id, &parent, &notused, &detail); err != nil {
			t.Fatalf("scan explain: %v", err)
		}
		details = append(details, detail)
	}
	joined := strings.Join(details, " | ")
	if !strings.Contains(joined, "idx_nodes_file_line") {
		t.Fatalf("expected idx_nodes_file_line in query plan, got: %s", joined)
	}
}

func TestSplitPoolConcurrentReadDuringWrite(t *testing.T) {
	_, db := openGraphDB(t)
	ctx := context.Background()

	if _, err := db.SQL.ExecContext(ctx, `INSERT INTO nodes (id, kind, name, qualified_name, file_path, language, start_line, end_line, start_column, end_column, is_exported, is_async, file_seq, updated_at) VALUES ('n1','function','initial','pkg::initial','src/a.ts','go',1,2,0,1,1,0,1,1)`); err != nil {
		t.Fatalf("seed insert: %v", err)
	}

	if _, err := db.ReadSQL.ExecContext(ctx, `UPDATE nodes SET name='nope' WHERE id='n1'`); err == nil {
		t.Fatalf("expected ReadSQL to reject write due to query_only(ON)")
	}

	tx, err := db.SQL.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin write tx: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE nodes SET name='uncommitted' WHERE id='n1'`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("update in tx: %v", err)
	}

	readCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var name string
	if err := db.ReadSQL.QueryRowContext(readCtx, `SELECT name FROM nodes WHERE id='n1'`).Scan(&name); err != nil {
		_ = tx.Rollback()
		t.Fatalf("concurrent read during write tx failed: %v", err)
	}
	if name != "initial" {
		_ = tx.Rollback()
		t.Fatalf("expected committed snapshot 'initial', got %q", name)
	}

	if err := tx.Commit(); err != nil {
		t.Fatalf("commit tx: %v", err)
	}

	if err := db.ReadSQL.QueryRowContext(ctx, `SELECT name FROM nodes WHERE id='n1'`).Scan(&name); err != nil {
		t.Fatalf("post-commit read failed: %v", err)
	}
	if name != "uncommitted" {
		t.Fatalf("expected 'uncommitted' after commit, got %q", name)
	}
}
