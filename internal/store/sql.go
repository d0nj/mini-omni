package store

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"
)

var (
	reHint            = regexp.MustCompile(`(?is)@\{[^}]*\}\s*`)
	reInUnnest        = regexp.MustCompile(`(?is)\bIN\s+UNNEST\s*\(\s*@(\w+)\s*\)`)
	reAllPlaceholders = regexp.MustCompile(`(?is)\bIN\s+UNNEST\s*\(\s*@(\w+)\s*\)|@([A-Za-z_][A-Za-z0-9_]*)`)
	reSearchFn        = regexp.MustCompile(`(?is)\bSEARCH\s*\(\s*(\w+)\s*,\s*@(\w+)\s*\)`)
	reSearchSubFn     = regexp.MustCompile(`(?is)\bSEARCH_SUBSTRING\s*\(\s*(\w+)\s*,\s*@(\w+)\s*\)`)
	reScoreFn         = regexp.MustCompile(`(?is)\bSCORE\s*\(\s*(\w+)\s*,\s*@(\w+)\s*\)`)
	reGreatest        = regexp.MustCompile(`(?is)\bGREATEST\s*\(`)
	reLeast           = regexp.MustCompile(`(?is)\bLEAST\s*\(`)
	reIfNull          = regexp.MustCompile(`(?is)\bIFNULL\s*\(`)
	reStringAgg       = regexp.MustCompile(`(?is)\bSTRING_AGG\s*\(`)
	reCommitTS        = regexp.MustCompile(`(?is)\bPENDING_COMMIT_TIMESTAMP\s*\(\s*\)`)
	reSafeCast        = regexp.MustCompile(`(?is)\bSAFE_CAST\s*\(`)
	reStartsWith      = regexp.MustCompile(`(?is)\bSTARTS_WITH\s*\(([^,]+),\s*([^)]+)\)`)
	reEndsWith        = regexp.MustCompile(`(?is)\bENDS_WITH\s*\(([^,]+),\s*([^)]+)\)`)
	reBoolLit         = regexp.MustCompile(`(?i)\b(TRUE|FALSE)\b`)
	reFromNodes       = regexp.MustCompile(`(?is)\bFROM\s+nodes\b`)
)

func TranslateQuery(sql string, params map[string]any) (string, []any) {
	q := StripComments(sql)
	q = reHint.ReplaceAllString(q, "")
	q = strings.TrimSpace(q)

	q = translateSearchExprs(q, params)
	q = reGreatest.ReplaceAllString(q, "MAX(")
	q = reLeast.ReplaceAllString(q, "MIN(")
	q = reIfNull.ReplaceAllString(q, "COALESCE(")
	q = reStringAgg.ReplaceAllString(q, "GROUP_CONCAT(")
	q = reSafeCast.ReplaceAllString(q, "CAST(")
	q = reCommitTS.ReplaceAllString(q, "strftime('%Y-%m-%dT%H:%M:%fZ','now')")
	q = reStartsWith.ReplaceAllString(q, "($1 LIKE ($2 || '%'))")
	q = reEndsWith.ReplaceAllString(q, "($1 LIKE ('%' || $2))")
	q = reBoolLit.ReplaceAllStringFunc(q, func(s string) string {
		if strings.EqualFold(s, "TRUE") {
			return "1"
		}
		return "0"
	})

	return replacePlaceholders(q, params)
}

func replacePlaceholders(q string, params map[string]any) (string, []any) {
	var args []any
	var b strings.Builder
	b.Grow(len(q))
	replaceSegment := func(seg string) {
		b.WriteString(reAllPlaceholders.ReplaceAllStringFunc(seg, func(match string) string {
			if m := reInUnnest.FindStringSubmatch(match); m != nil {
				slice := toAnySlice(params[m[1]])
				if len(slice) == 0 {
					return "IN (SELECT NULL WHERE 0)"
				}
				ph := make([]string, len(slice))
				for i, item := range slice {
					ph[i] = "?"
					args = append(args, item)
				}
				return fmt.Sprintf("IN (%s)", strings.Join(ph, ","))
			}
			pName := strings.TrimPrefix(match, "@")
			args = append(args, params[pName])
			return "?"
		}))
	}

	start := 0
	for i := 0; i < len(q); i++ {
		if q[i] == '\'' {
			if i > start {
				replaceSegment(q[start:i])
			}
			quoteStart := i
			i++
			for i < len(q) {
				if q[i] == '\'' {
					if i+1 < len(q) && q[i+1] == '\'' {
						i += 2
						continue
					}
					break
				}
				i++
			}
			if i < len(q) {
				b.WriteString(q[quoteStart : i+1])
				start = i + 1
			} else {
				b.WriteString(q[quoteStart:])
				start = len(q)
			}
		}
	}
	if start < len(q) {
		replaceSegment(q[start:])
	}
	return b.String(), args
}

func tokenColToBaseCol(tok string) string {
	switch strings.ToLower(tok) {
	case "name_tokens", "name_prefix_tokens":
		return "name"
	case "qname_tokens":
		return "qualified_name"
	case "doc_tokens":
		return "docstring"
	case "sig_tokens":
		return "signature"
	default:
		return tok
	}
}

func isFTSCol(col string) bool {
	switch col {
	case "name", "qualified_name", "docstring", "signature":
		return true
	default:
		return false
	}
}

func hasAlphaNum(s string) bool {
	for _, r := range s {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			return true
		}
	}
	return false
}

func ftsQuoteTerm(t string) string {
	return `"` + strings.ReplaceAll(t, `"`, `""`) + `"`
}

func ftsMatchExpr(col string, terms []string) (string, bool) {
	var parts []string
	for _, t := range terms {
		if !hasAlphaNum(t) {
			return "", false
		}
		parts = append(parts, fmt.Sprintf(`%s : %s*`, col, ftsQuoteTerm(t)))
	}
	if len(parts) == 0 {
		return "", false
	}
	expr := strings.ReplaceAll(strings.Join(parts, " OR "), `'`, `''`)
	return fmt.Sprintf(`id IN (SELECT id FROM nodes_fts WHERE nodes_fts MATCH '%s')`, expr), true
}

func ftsTrigramMatchExpr(sub string) string {
	expr := strings.ReplaceAll(`name : `+ftsQuoteTerm(sub), `'`, `''`)
	return fmt.Sprintf(`id IN (SELECT id FROM nodes_trigram WHERE nodes_trigram MATCH '%s')`, expr)
}

func escapeLikeLiteral(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `%`, `\%`)
	s = strings.ReplaceAll(s, `_`, `\_`)
	return strings.ReplaceAll(s, `'`, `''`)
}

func translateSearchExprs(q string, params map[string]any) string {
	useFTS := reFromNodes.MatchString(q)
	q = reScoreFn.ReplaceAllStringFunc(q, func(m string) string {
		parts := reScoreFn.FindStringSubmatch(m)
		col := tokenColToBaseCol(parts[1])
		terms := extractTerms(params[parts[2]])
		if len(terms) == 0 {
			return "0"
		}
		var checks []string
		for _, t := range terms {
			escaped := escapeLikeLiteral(strings.ToLower(t))
			checks = append(checks, fmt.Sprintf(`(CASE WHEN LOWER(COALESCE(%s,'')) LIKE '%%%s%%' ESCAPE '\' THEN 1 ELSE 0 END)`, col, escaped))
		}
		return "(" + strings.Join(checks, " + ") + ")"
	})
	q = reSearchFn.ReplaceAllStringFunc(q, func(m string) string {
		parts := reSearchFn.FindStringSubmatch(m)
		col := tokenColToBaseCol(parts[1])
		terms := extractTerms(params[parts[2]])
		if len(terms) == 0 {
			return "0"
		}
		if useFTS && isFTSCol(col) {
			if clause, ok := ftsMatchExpr(col, terms); ok {
				return clause
			}
		}
		var checks []string
		for _, t := range terms {
			escaped := escapeLikeLiteral(strings.ToLower(t))
			checks = append(checks, fmt.Sprintf(`LOWER(COALESCE(%s,'')) LIKE '%%%s%%' ESCAPE '\'`, col, escaped))
		}
		return "(" + strings.Join(checks, " OR ") + ")"
	})
	q = reSearchSubFn.ReplaceAllStringFunc(q, func(m string) string {
		parts := reSearchSubFn.FindStringSubmatch(m)
		col := tokenColToBaseCol(parts[1])
		if useFTS && col == "name" {
			if sub, ok := params[parts[2]].(string); ok && utf8.RuneCountInString(sub) >= 3 {
				return ftsTrigramMatchExpr(sub)
			}
		}
		return fmt.Sprintf(`LOWER(COALESCE(%s,'')) LIKE ('%%' || REPLACE(REPLACE(REPLACE(LOWER(@%s), '\', '\\'), '%%', '\%%'), '_', '\_') || '%%') ESCAPE '\'`, col, parts[2])
	})
	return q
}

func extractTerms(raw any) []string {
	s, ok := raw.(string)
	if !ok {
		return nil
	}
	var out []string
	for _, tok := range strings.Fields(s) {
		u := strings.ToUpper(tok)
		if u == "OR" || u == "AND" || u == "NOT" || u == "NEAR" {
			continue
		}
		tok = strings.Trim(tok, `"'()`)
		if tok != "" {
			out = append(out, tok)
		}
	}
	return out
}

func toAnySlice(raw any) []any {
	if raw == nil {
		return nil
	}
	switch s := raw.(type) {
	case []any:
		return s
	case []string:
		out := make([]any, len(s))
		for i, v := range s {
			out[i] = v
		}
		return out
	case []int64:
		out := make([]any, len(s))
		for i, v := range s {
			out[i] = v
		}
		return out
	case string:
		if strings.HasPrefix(s, "[") {
			var arr []any
			if err := json.Unmarshal([]byte(s), &arr); err == nil {
				return arr
			}
		}
		return []any{s}
	default:
		return []any{raw}
	}
}
