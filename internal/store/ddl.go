package store

import (
	"fmt"
	"regexp"
	"strings"

	"github.com/d0nj/mini-omni/internal/codec"
)

type ColumnMeta struct {
	Name        string
	SpannerType string
	Type        codec.ColumnType
	Generated   bool
	NotNull     bool
	IsPK        bool
}

type TableMeta struct {
	Name          string
	Columns       []ColumnMeta
	PK            []string
	ParentTable   string
	CascadeDelete bool
}

type TranslatedDDL struct {
	SQLStatements []string
	Tables        []TableMeta
}

var (
	reLineComment     = regexp.MustCompile(`--[^\n]*`)
	reBlockComment    = regexp.MustCompile(`(?s)/\*.*?\*/`)
	reCreateTable     = regexp.MustCompile(`(?is)^CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?(\w+)\s*\((.*)\)\s*PRIMARY\s+KEY\s*\(([^)]*)\)(.*)$`)
	reCreateIndex     = regexp.MustCompile(`(?is)^CREATE\s+(?:UNIQUE\s+)?(?:NULL_FILTERED\s+)?INDEX\s+(?:IF\s+NOT\s+EXISTS\s+)?(\w+)\s+ON\s+(\w+)\s*\(([^)]*)\)(.*)$`)
	reCreateSearchIdx = regexp.MustCompile(`(?is)^CREATE\s+SEARCH\s+INDEX\s+(\w+)\s+ON\s+(\w+)\s*\(([^)]*)\)`)
	reInterleave      = regexp.MustCompile(`(?is)INTERLEAVE\s+IN\s+PARENT\s+(\w+)(?:\s+ON\s+DELETE\s+(CASCADE|NO\s+ACTION))?`)
	reOptions         = regexp.MustCompile(`(?is)\s+OPTIONS\s*\([^)]*\)`)
	reColDef          = regexp.MustCompile(`(?is)^(\w+)\s+(ARRAY<[^>]+>|\w+(?:\s*\([^)]*\))?)(.*)$`)
	reStoredAs        = regexp.MustCompile(`(?is)\bAS\s*\((.+)\)\s+STORED\b`)
	reDefault         = regexp.MustCompile(`(?is)\bDEFAULT\s*\((.+)\)`)
	reDropTable       = regexp.MustCompile(`(?is)^DROP\s+TABLE\s+(?:IF\s+EXISTS\s+)?(\w+)`)
	reDropIndex       = regexp.MustCompile(`(?is)^DROP\s+INDEX\s+(?:IF\s+EXISTS\s+)?(\w+)`)
	reDropSearchIdx   = regexp.MustCompile(`(?is)^DROP\s+SEARCH\s+INDEX\s+(?:IF\s+EXISTS\s+)?(\w+)`)
)

func StripComments(s string) string {
	s = reBlockComment.ReplaceAllString(s, " ")
	s = reLineComment.ReplaceAllString(s, "")
	return strings.TrimSpace(s)
}

func splitTopLevelComma(s string) []string {
	var parts []string
	depth := 0
	angle := 0
	inStr := false
	var strCh byte
	start := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if inStr {
			if c == strCh && (i == 0 || s[i-1] != '\\') {
				inStr = false
			}
			continue
		}
		switch c {
		case '\'', '"':
			inStr = true
			strCh = c
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		case '<':
			angle++
		case '>':
			if angle > 0 {
				angle--
			}
		case ',':
			if depth == 0 && angle == 0 {
				p := strings.TrimSpace(s[start:i])
				if p != "" {
					parts = append(parts, p)
				}
				start = i + 1
			}
		}
	}
	if tail := strings.TrimSpace(s[start:]); tail != "" {
		parts = append(parts, tail)
	}
	return parts
}

func TranslateDDL(raw string) TranslatedDDL {
	clean := StripComments(raw)
	clean = strings.TrimSuffix(clean, ";")
	clean = strings.TrimSpace(clean)
	if clean == "" {
		return TranslatedDDL{}
	}

	upper := strings.ToUpper(clean)
	if strings.HasPrefix(upper, "CREATE PROPERTY GRAPH") || strings.HasPrefix(upper, "DROP PROPERTY GRAPH") {
		return TranslatedDDL{}
	}

	if m := reCreateSearchIdx.FindStringSubmatch(clean); m != nil {
		table := m[2]
		if strings.EqualFold(table, "nodes") {
			return TranslatedDDL{SQLStatements: nodesFTSSQL()}
		}
		return TranslatedDDL{}
	}

	if m := reDropSearchIdx.FindStringSubmatch(clean); m != nil {
		return TranslatedDDL{SQLStatements: []string{
			"DROP TRIGGER IF EXISTS nodes_ai",
			"DROP TRIGGER IF EXISTS nodes_au",
			"DROP TRIGGER IF EXISTS nodes_ad",
			"DROP TABLE IF EXISTS nodes_fts",
			"DROP TRIGGER IF EXISTS nodes_tri_ai",
			"DROP TRIGGER IF EXISTS nodes_tri_au",
			"DROP TRIGGER IF EXISTS nodes_tri_ad",
			"DROP TABLE IF EXISTS nodes_trigram",
		}}
	}

	if m := reDropTable.FindStringSubmatch(clean); m != nil {
		return TranslatedDDL{SQLStatements: []string{
			fmt.Sprintf("DROP TABLE IF EXISTS %s", m[1]),
		}}
	}

	if m := reDropIndex.FindStringSubmatch(clean); m != nil {
		return TranslatedDDL{SQLStatements: []string{
			fmt.Sprintf("DROP INDEX IF EXISTS %s", m[1]),
		}}
	}

	if m := reCreateIndex.FindStringSubmatch(clean); m != nil {
		idxName := m[1]
		table := m[2]
		cols := m[3]
		unique := ""
		if strings.Contains(strings.ToUpper(clean[:strings.Index(strings.ToUpper(clean), "INDEX")]), "UNIQUE") {
			unique = "UNIQUE "
		}
		var cleanedCols []string
		for _, c := range splitTopLevelComma(cols) {
			cleanedCols = append(cleanedCols, strings.TrimSpace(c))
		}
		stmt := fmt.Sprintf("CREATE %sINDEX IF NOT EXISTS %s ON %s(%s)", unique, idxName, table, strings.Join(cleanedCols, ", "))
		return TranslatedDDL{SQLStatements: []string{stmt}}
	}

	if m := reCreateTable.FindStringSubmatch(clean); m != nil {
		tableName := m[1]
		body := m[2]
		pkRaw := m[3]
		tail := m[4]

		var pkCols []string
		for _, p := range splitTopLevelComma(pkRaw) {
			p = strings.Fields(p)[0]
			pkCols = append(pkCols, p)
		}
		pkSet := map[string]bool{}
		for _, p := range pkCols {
			pkSet[strings.ToLower(p)] = true
		}

		var meta TableMeta
		meta.Name = tableName
		meta.PK = pkCols

		if im := reInterleave.FindStringSubmatch(tail); im != nil {
			meta.ParentTable = im[1]
			if strings.EqualFold(strings.TrimSpace(im[2]), "CASCADE") {
				meta.CascadeDelete = true
			}
		}

		var colDefs []string
		for _, item := range splitTopLevelComma(body) {
			upperItem := strings.ToUpper(strings.TrimSpace(item))
			if strings.HasPrefix(upperItem, "CONSTRAINT ") ||
				strings.HasPrefix(upperItem, "FOREIGN KEY ") ||
				strings.HasPrefix(upperItem, "CHECK ") {
				continue
			}
			cm := reColDef.FindStringSubmatch(item)
			if cm == nil {
				continue
			}
			colName := cm[1]
			colTypeRaw := strings.TrimSpace(cm[2])
			rest := reOptions.ReplaceAllString(cm[3], "")

			if strings.EqualFold(colTypeRaw, "TOKENLIST") {
				continue
			}

			ct := codec.ParseSpannerType(colTypeRaw)
			sqlType := ct.SQLiteType()
			notNull := strings.Contains(strings.ToUpper(rest), "NOT NULL")
			isGen := false

			def := fmt.Sprintf("%s %s", colName, sqlType)
			if gm := reStoredAs.FindStringSubmatch(rest); gm != nil {
				expr := translateGeneratedExpr(gm[1])
				def += fmt.Sprintf(" GENERATED ALWAYS AS (%s) STORED", expr)
				isGen = true
			} else {
				if notNull {
					def += " NOT NULL"
				}
				if dm := reDefault.FindStringSubmatch(rest); dm != nil {
					def += fmt.Sprintf(" DEFAULT (%s)", strings.TrimSpace(dm[1]))
				}
			}

			colDefs = append(colDefs, def)
			meta.Columns = append(meta.Columns, ColumnMeta{
				Name:        colName,
				SpannerType: strings.ToUpper(colTypeRaw),
				Type:        ct,
				Generated:   isGen,
				NotNull:     notNull,
				IsPK:        pkSet[strings.ToLower(colName)],
			})
		}

		if len(pkCols) > 0 {
			colDefs = append(colDefs, fmt.Sprintf("PRIMARY KEY (%s)", strings.Join(pkCols, ", ")))
		}
		stmt := fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (%s)", tableName, strings.Join(colDefs, ", "))
		return TranslatedDDL{
			SQLStatements: []string{stmt},
			Tables:        []TableMeta{meta},
		}
	}

	return TranslatedDDL{}
}

func translateGeneratedExpr(expr string) string {
	e := strings.TrimSpace(expr)
	e = regexp.MustCompile(`(?is)^IF\s*\((.+)\)$`).ReplaceAllStringFunc(e, func(match string) string {
		inner := match[strings.Index(match, "(")+1 : len(match)-1]
		args := splitTopLevelComma(inner)
		if len(args) == 3 {
			return fmt.Sprintf("CASE WHEN %s THEN %s ELSE %s END", args[0], args[1], args[2])
		}
		return match
	})
	return e
}

func BuildCascadeTriggerSQL(child TableMeta, parentPK []string) string {
	if !child.CascadeDelete || child.ParentTable == "" || len(parentPK) == 0 {
		return ""
	}
	var conds []string
	for _, k := range parentPK {
		conds = append(conds, fmt.Sprintf("%s = OLD.%s", k, k))
	}
	return fmt.Sprintf(
		"CREATE TRIGGER IF NOT EXISTS trg_cascade_%s_%s AFTER DELETE ON %s BEGIN DELETE FROM %s WHERE %s; END",
		child.ParentTable, child.Name, child.ParentTable, child.Name, strings.Join(conds, " AND "),
	)
}

func nodesFTSSQL() []string {
	return []string{
		`CREATE VIRTUAL TABLE IF NOT EXISTS nodes_fts USING fts5(id UNINDEXED, name, qualified_name, docstring, signature, tokenize='unicode61')`,
		`CREATE TRIGGER IF NOT EXISTS nodes_ai AFTER INSERT ON nodes BEGIN
			INSERT INTO nodes_fts(id, name, qualified_name, docstring, signature)
			VALUES (NEW.id, NEW.name, NEW.qualified_name, COALESCE(NEW.docstring, ''), COALESCE(NEW.signature, ''));
		END`,
		`CREATE TRIGGER IF NOT EXISTS nodes_ad AFTER DELETE ON nodes BEGIN
			DELETE FROM nodes_fts WHERE id = OLD.id;
		END`,
		`CREATE TRIGGER IF NOT EXISTS nodes_au AFTER UPDATE OF name, qualified_name, docstring, signature ON nodes BEGIN
			DELETE FROM nodes_fts WHERE id = OLD.id;
			INSERT INTO nodes_fts(id, name, qualified_name, docstring, signature)
			VALUES (NEW.id, NEW.name, NEW.qualified_name, COALESCE(NEW.docstring, ''), COALESCE(NEW.signature, ''));
		END`,
		`INSERT INTO nodes_fts(id, name, qualified_name, docstring, signature)
			SELECT id, name, qualified_name, COALESCE(docstring, ''), COALESCE(signature, '') FROM nodes
			WHERE NOT EXISTS (SELECT 1 FROM nodes_fts LIMIT 1)`,
		`CREATE VIRTUAL TABLE IF NOT EXISTS nodes_trigram USING fts5(id UNINDEXED, name, tokenize='trigram')`,
		`CREATE TRIGGER IF NOT EXISTS nodes_tri_ai AFTER INSERT ON nodes BEGIN
			INSERT INTO nodes_trigram(id, name) VALUES (NEW.id, NEW.name);
		END`,
		`CREATE TRIGGER IF NOT EXISTS nodes_tri_ad AFTER DELETE ON nodes BEGIN
			DELETE FROM nodes_trigram WHERE id = OLD.id;
		END`,
		`CREATE TRIGGER IF NOT EXISTS nodes_tri_au AFTER UPDATE OF name ON nodes BEGIN
			DELETE FROM nodes_trigram WHERE id = OLD.id;
			INSERT INTO nodes_trigram(id, name) VALUES (NEW.id, NEW.name);
		END`,
		`INSERT INTO nodes_trigram(id, name)
			SELECT id, name FROM nodes
			WHERE NOT EXISTS (SELECT 1 FROM nodes_trigram LIMIT 1)`,
	}
}
