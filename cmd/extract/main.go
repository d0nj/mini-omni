package main

import (
	"bufio"
	"compress/gzip"
	"encoding/json"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"
)

type FileRecord struct {
	Path      string `json:"path"`
	Language  string `json:"language"`
	Size      int64  `json:"size"`
	NodeCount int64  `json:"node_count"`
}

type NodeRecord struct {
	ID            string `json:"id"`
	Kind          string `json:"kind"`
	Name          string `json:"name"`
	QualifiedName string `json:"qualified_name"`
	FilePath      string `json:"file_path"`
	Language      string `json:"language"`
	StartLine     int64  `json:"start_line"`
	EndLine       int64  `json:"end_line"`
	StartColumn   int64  `json:"start_column"`
	EndColumn     int64  `json:"end_column"`
	Docstring     string `json:"docstring"`
	Signature     string `json:"signature"`
	Visibility    string `json:"visibility"`
	IsExported    bool   `json:"is_exported"`
	FileSeq       int64  `json:"file_seq"`
	UpdatedAt     int64  `json:"updated_at"`
}

type EdgeRecord struct {
	ID             string `json:"id"`
	Target         string `json:"target"`
	Kind           string `json:"kind"`
	LineKey        int64  `json:"line_key"`
	ColKey         int64  `json:"col_key"`
	Line           int64  `json:"line"`
	Col            int64  `json:"col"`
	Provenance     string `json:"provenance"`
	SourceFilePath string `json:"source_file_path"`
}

type Envelope struct {
	Type string      `json:"type"`
	File *FileRecord `json:"file,omitempty"`
	Node *NodeRecord `json:"node,omitempty"`
	Edge *EdgeRecord `json:"edge,omitempty"`
}

type rawCall struct {
	fromID   string
	name     string
	recvName string
	line     int64
	col      int64
	filePath string
	pkgDir   string
	kind     string
}

type edgeKey struct {
	id      string
	target  string
	kind    string
	lineKey int64
	colKey  int64
}

func truncate(s string, max int) string {
	s = strings.TrimSpace(s)
	if len(s) <= max {
		return s
	}
	return s[:max]
}

func exprName(expr ast.Expr) string {
	switch e := expr.(type) {
	case *ast.Ident:
		return e.Name
	case *ast.StarExpr:
		return exprName(e.X)
	case *ast.SelectorExpr:
		return exprName(e.X) + "." + e.Sel.Name
	case *ast.IndexExpr:
		return exprName(e.X)
	case *ast.IndexListExpr:
		return exprName(e.X)
	default:
		return ""
	}
}

func funcSignature(decl *ast.FuncDecl) string {
	var b strings.Builder
	b.WriteString("func ")
	if decl.Recv != nil && len(decl.Recv.List) > 0 {
		b.WriteByte('(')
		b.WriteString(exprName(decl.Recv.List[0].Type))
		b.WriteString(") ")
	}
	b.WriteString(decl.Name.Name)
	b.WriteByte('(')
	if decl.Type.Params != nil {
		for i, p := range decl.Type.Params.List {
			if i > 0 {
				b.WriteString(", ")
			}
			t := exprName(p.Type)
			if len(p.Names) == 0 {
				b.WriteString(t)
			} else {
				for j, n := range p.Names {
					if j > 0 {
						b.WriteString(", ")
					}
					b.WriteString(n.Name)
				}
				if t != "" {
					b.WriteByte(' ')
					b.WriteString(t)
				}
			}
		}
	}
	b.WriteByte(')')
	if decl.Type.Results != nil && len(decl.Type.Results.List) > 0 {
		b.WriteByte(' ')
		if len(decl.Type.Results.List) > 1 {
			b.WriteByte('(')
		}
		for i, r := range decl.Type.Results.List {
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString(exprName(r.Type))
		}
		if len(decl.Type.Results.List) > 1 {
			b.WriteByte(')')
		}
	}
	return truncate(b.String(), 240)
}

func visibilityOf(exported bool) string {
	if exported {
		return "public"
	}
	return "private"
}

func main() {
	root := flag.String("root", "./src", "Go source tree root")
	outPath := flag.String("out", "golang-graph.jsonl.gz", "output gzipped JSONL snapshot path")
	flag.Parse()

	now := time.Now().UnixMilli()
	var files []FileRecord
	var nodes []NodeRecord
	var rawCalls []rawCall

	fileByName := make(map[string]map[string]string)
	pkgByName := make(map[string]map[string]string)
	globalByName := make(map[string]string)
	globalCounts := make(map[string]int)
	uniqueSymbols := make(map[string]struct{})
	seenNodeID := make(map[string]struct{})

	parseErrors := 0
	var goFileCount int

	err := filepath.WalkDir(*root, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return nil
		}
		if d.IsDir() {
			name := d.Name()
			if name == ".git" || name == "testdata" {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(d.Name(), ".go") {
			return nil
		}
		goFileCount++
		info, err := d.Info()
		if err != nil {
			return nil
		}
		rel, err := filepath.Rel(*root, path)
		if err != nil {
			return nil
		}
		rel = filepath.ToSlash(rel)
		pkgDir := filepath.ToSlash(filepath.Dir(rel))

		fset := token.NewFileSet()
		astFile, err := parser.ParseFile(fset, path, nil, parser.ParseComments)
		if err != nil || astFile == nil {
			parseErrors++
			return nil
		}

		pkgName := astFile.Name.Name
		if fileByName[rel] == nil {
			fileByName[rel] = make(map[string]string)
		}
		if pkgByName[pkgDir] == nil {
			pkgByName[pkgDir] = make(map[string]string)
		}

		var fileSeq int64
		addNode := func(n NodeRecord) string {
			if _, exists := seenNodeID[n.ID]; exists {
				n.ID = fmt.Sprintf("%s#%d", n.ID, fileSeq)
			}
			seenNodeID[n.ID] = struct{}{}
			nodes = append(nodes, n)
			uniqueSymbols[n.Name] = struct{}{}
			fileByName[rel][n.Name] = n.ID
			if _, exists := pkgByName[pkgDir][n.Name]; !exists {
				pkgByName[pkgDir][n.Name] = n.ID
			}
			globalCounts[n.Name]++
			if globalCounts[n.Name] == 1 {
				globalByName[n.Name] = n.ID
			} else {
				delete(globalByName, n.Name)
			}
			fileSeq++
			return n.ID
		}

		var fileNodeIDs []string
		for _, decl := range astFile.Decls {
			switch dt := decl.(type) {
			case *ast.FuncDecl:
				if dt.Name == nil || dt.Name.Name == "_" {
					continue
				}
				start := fset.Position(dt.Pos())
				end := fset.Position(dt.End())
				kind := "function"
				qname := pkgName + "." + dt.Name.Name
				recvType := ""
				if dt.Recv != nil && len(dt.Recv.List) > 0 {
					kind = "method"
					recvType = exprName(dt.Recv.List[0].Type)
					qname = pkgName + "." + recvType + "." + dt.Name.Name
				}
				exported := ast.IsExported(dt.Name.Name)
				doc := ""
				if dt.Doc != nil {
					doc = truncate(dt.Doc.Text(), 240)
				}
				id := fmt.Sprintf("%s::%s:%s:%d", rel, kind, dt.Name.Name, start.Line)
				nid := addNode(NodeRecord{
					ID:            id,
					Kind:          kind,
					Name:          dt.Name.Name,
					QualifiedName: qname,
					FilePath:      rel,
					Language:      "go",
					StartLine:     int64(start.Line),
					EndLine:       int64(end.Line),
					StartColumn:   int64(start.Column),
					EndColumn:     int64(end.Column),
					Docstring:     doc,
					Signature:     funcSignature(dt),
					Visibility:    visibilityOf(exported),
					IsExported:    exported,
					FileSeq:       fileSeq,
					UpdatedAt:     now,
				})
				fileNodeIDs = append(fileNodeIDs, nid)
				if recvType != "" {
					rawCalls = append(rawCalls, rawCall{
						fromID:   nid,
						name:     recvType,
						line:     int64(start.Line),
						col:      int64(start.Column),
						filePath: rel,
						pkgDir:   pkgDir,
						kind:     "references",
					})
				}
				if dt.Body != nil {
					ast.Inspect(dt.Body, func(n ast.Node) bool {
						call, ok := n.(*ast.CallExpr)
						if !ok {
							return true
						}
						pos := fset.Position(call.Pos())
						switch fun := call.Fun.(type) {
						case *ast.Ident:
							if fun.Name != "" && fun.Name != "_" {
								rawCalls = append(rawCalls, rawCall{
									fromID:   nid,
									name:     fun.Name,
									line:     int64(pos.Line),
									col:      int64(pos.Column),
									filePath: rel,
									pkgDir:   pkgDir,
									kind:     "calls",
								})
							}
						case *ast.SelectorExpr:
							if fun.Sel != nil && fun.Sel.Name != "" {
								rawCalls = append(rawCalls, rawCall{
									fromID:   nid,
									name:     fun.Sel.Name,
									recvName: exprName(fun.X),
									line:     int64(pos.Line),
									col:      int64(pos.Column),
									filePath: rel,
									pkgDir:   pkgDir,
									kind:     "calls",
								})
							}
						}
						return true
					})
				}
			case *ast.GenDecl:
				if dt.Tok != token.TYPE {
					continue
				}
				groupDoc := ""
				if dt.Doc != nil {
					groupDoc = truncate(dt.Doc.Text(), 240)
				}
				for _, spec := range dt.Specs {
					ts, ok := spec.(*ast.TypeSpec)
					if !ok || ts.Name == nil || ts.Name.Name == "_" {
						continue
					}
					start := fset.Position(ts.Pos())
					end := fset.Position(ts.End())
					kind := "type"
					sig := "type " + ts.Name.Name
					switch ts.Type.(type) {
					case *ast.StructType:
						kind = "struct"
						sig = "type " + ts.Name.Name + " struct"
					case *ast.InterfaceType:
						kind = "interface"
						sig = "type " + ts.Name.Name + " interface"
					default:
						if rhs := exprName(ts.Type); rhs != "" {
							sig = "type " + ts.Name.Name + " " + rhs
						}
					}
					doc := groupDoc
					if ts.Doc != nil {
						doc = truncate(ts.Doc.Text(), 240)
					}
					exported := ast.IsExported(ts.Name.Name)
					id := fmt.Sprintf("%s::%s:%s:%d", rel, kind, ts.Name.Name, start.Line)
					nid := addNode(NodeRecord{
						ID:            id,
						Kind:          kind,
						Name:          ts.Name.Name,
						QualifiedName: pkgName + "." + ts.Name.Name,
						FilePath:      rel,
						Language:      "go",
						StartLine:     int64(start.Line),
						EndLine:       int64(end.Line),
						StartColumn:   int64(start.Column),
						EndColumn:     int64(end.Column),
						Docstring:     doc,
						Signature:     truncate(sig, 240),
						Visibility:    visibilityOf(exported),
						IsExported:    exported,
						FileSeq:       fileSeq,
						UpdatedAt:     now,
					})
					fileNodeIDs = append(fileNodeIDs, nid)
				}
			}
		}

		for _, imp := range astFile.Imports {
			if imp.Path == nil || len(fileNodeIDs) == 0 {
				continue
			}
			impPath := strings.Trim(imp.Path.Value, `"`)
			if pkgMap, ok := pkgByName[impPath]; ok {
				for _, targetID := range pkgMap {
					pos := fset.Position(imp.Pos())
					rawCalls = append(rawCalls, rawCall{
						fromID:   fileNodeIDs[0],
						name:     targetID,
						line:     int64(pos.Line),
						col:      int64(pos.Column),
						filePath: rel,
						pkgDir:   impPath,
						kind:     "references_direct",
					})
					break
				}
			}
		}

		files = append(files, FileRecord{
			Path:      rel,
			Language:  "go",
			Size:      info.Size(),
			NodeCount: fileSeq,
		})
		return nil
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "walk error: %v\n", err)
		os.Exit(1)
	}

	seenEdge := make(map[edgeKey]struct{}, len(rawCalls))
	var edges []EdgeRecord
	for _, rc := range rawCalls {
		var target string
		kind := rc.kind
		if kind == "references_direct" {
			target = rc.name
			kind = "references"
		} else {
			if fm, ok := fileByName[rc.filePath]; ok {
				target = fm[rc.name]
			}
			if target == "" {
				if pm, ok := pkgByName[rc.pkgDir]; ok {
					target = pm[rc.name]
				}
			}
			if target == "" {
				target = globalByName[rc.name]
			}
		}
		if target == "" || target == rc.fromID {
			continue
		}
		if _, ok := seenNodeID[target]; !ok {
			continue
		}
		k := edgeKey{
			id:      rc.fromID,
			target:  target,
			kind:    kind,
			lineKey: rc.line,
			colKey:  rc.col,
		}
		if _, dup := seenEdge[k]; dup {
			continue
		}
		seenEdge[k] = struct{}{}
		edges = append(edges, EdgeRecord{
			ID:             rc.fromID,
			Target:         target,
			Kind:           kind,
			LineKey:        rc.line,
			ColKey:         rc.col,
			Line:           rc.line,
			Col:            rc.col,
			Provenance:     "ast",
			SourceFilePath: rc.filePath,
		})
	}

	outFile, err := os.Create(*outPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "create output: %v\n", err)
		os.Exit(1)
	}
	gz := gzip.NewWriter(outFile)
	bw := bufio.NewWriterSize(gz, 256*1024)
	enc := json.NewEncoder(bw)

	for i := range files {
		if err := enc.Encode(Envelope{Type: "file", File: &files[i]}); err != nil {
			fmt.Fprintf(os.Stderr, "encode file: %v\n", err)
			os.Exit(1)
		}
	}
	for i := range nodes {
		if err := enc.Encode(Envelope{Type: "node", Node: &nodes[i]}); err != nil {
			fmt.Fprintf(os.Stderr, "encode node: %v\n", err)
			os.Exit(1)
		}
	}
	for i := range edges {
		if err := enc.Encode(Envelope{Type: "edge", Edge: &edges[i]}); err != nil {
			fmt.Fprintf(os.Stderr, "encode edge: %v\n", err)
			os.Exit(1)
		}
	}
	if err := bw.Flush(); err != nil {
		fmt.Fprintf(os.Stderr, "flush buffer: %v\n", err)
		os.Exit(1)
	}
	if err := gz.Close(); err != nil {
		fmt.Fprintf(os.Stderr, "close gzip: %v\n", err)
		os.Exit(1)
	}
	if err := outFile.Close(); err != nil {
		fmt.Fprintf(os.Stderr, "close file: %v\n", err)
		os.Exit(1)
	}
	stat, _ := os.Stat(*outPath)
	var sizeBytes int64
	if stat != nil {
		sizeBytes = stat.Size()
	}
	fmt.Printf(
		"EXTRACT_DONE go_files=%d parsed_files=%d parse_errors=%d nodes=%d edges=%d unique_symbols=%d snapshot_bytes=%d out=%s\n",
		goFileCount, len(files), parseErrors, len(nodes), len(edges), len(uniqueSymbols), sizeBytes, *outPath,
	)
}
