package main

import (
	"bufio"
	"compress/gzip"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	dbadminpb "cloud.google.com/go/spanner/admin/database/apiv1/databasepb"
	sppb "cloud.google.com/go/spanner/apiv1/spannerpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
)

const (
	batchGroupRows = 200
	engineerCount  = 12
	ciSyncCount    = 2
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

type snapshotData struct {
	files       []FileRecord
	nodes       []NodeRecord
	edges       []EdgeRecord
	nodeIDs     []string
	filePaths   []string
	nodesByFile map[string][]NodeRecord
	edgesByFile map[string][]EdgeRecord
	ciFiles     []string
	searchTerms []string
	edgeNodeIDs []string
}

type metrics struct {
	name      string
	conc      int
	ops       int
	rows      int
	errors    int64
	timeouts  int64
	sampleErr string
	wall      time.Duration
	latencies []time.Duration
}

type bucketCollector struct {
	mu        sync.Mutex
	errors    int64
	timeouts  int64
	sampleErr string
	latencies []time.Duration
}

func (b *bucketCollector) add(d time.Duration, err error) {
	b.mu.Lock()
	b.latencies = append(b.latencies, d)
	if err != nil {
		b.errors++
		if status.Code(err) == codes.DeadlineExceeded || strings.Contains(err.Error(), "deadline exceeded") {
			b.timeouts++
		}
		if b.sampleErr == "" {
			b.sampleErr = err.Error()
		}
	}
	b.mu.Unlock()
}

func (b *bucketCollector) toMetrics(name string, conc int, wall time.Duration) metrics {
	b.mu.Lock()
	defer b.mu.Unlock()
	cp := make([]time.Duration, len(b.latencies))
	copy(cp, b.latencies)
	return metrics{
		name:      name,
		conc:      conc,
		ops:       len(cp),
		errors:    b.errors,
		timeouts:  b.timeouts,
		sampleErr: b.sampleErr,
		wall:      wall,
		latencies: cp,
	}
}

func (m metrics) print() {
	rate := 0.0
	if m.wall > 0 {
		rate = float64(m.ops) / m.wall.Seconds()
	}
	p50, p95, p99, maxL := percentiles(m.latencies)
	if m.rows > 0 {
		rowRate := float64(m.rows) / m.wall.Seconds()
		fmt.Printf(
			"RESULT name=%s conc=%d ops=%d rows=%d errors=%d timeouts=%d wall_ms=%.2f ops_per_s=%.2f rows_per_s=%.2f p50_ms=%.2f p95_ms=%.2f p99_ms=%.2f max_ms=%.2f\n",
			m.name, m.conc, m.ops, m.rows, m.errors, m.timeouts,
			ms(m.wall), rate, rowRate, ms(p50), ms(p95), ms(p99), ms(maxL),
		)
	} else {
		fmt.Printf(
			"RESULT name=%s conc=%d ops=%d errors=%d timeouts=%d wall_ms=%.2f qps=%.2f p50_ms=%.2f p95_ms=%.2f p99_ms=%.2f max_ms=%.2f\n",
			m.name, m.conc, m.ops, m.errors, m.timeouts,
			ms(m.wall), rate, ms(p50), ms(p95), ms(p99), ms(maxL),
		)
	}
	if m.sampleErr != "" {
		fmt.Printf("SAMPLE_ERROR name=%s err=%q\n", m.name, m.sampleErr)
	}
}

func ms(d time.Duration) float64 {
	return float64(d.Microseconds()) / 1000.0
}

func percentiles(lats []time.Duration) (p50, p95, p99, maxL time.Duration) {
	if len(lats) == 0 {
		return 0, 0, 0, 0
	}
	cp := make([]time.Duration, len(lats))
	copy(cp, lats)
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	pick := func(pct float64) time.Duration {
		idx := int(float64(len(cp)-1) * pct)
		if idx < 0 {
			idx = 0
		}
		if idx >= len(cp) {
			idx = len(cp) - 1
		}
		return cp[idx]
	}
	return pick(0.50), pick(0.95), pick(0.99), cp[len(cp)-1]
}

func parseDDL(path string) ([]string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var cleaned strings.Builder
	for _, line := range strings.Split(string(raw), "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "--") {
			continue
		}
		if idx := strings.Index(line, "--"); idx >= 0 {
			line = line[:idx]
		}
		cleaned.WriteString(line)
		cleaned.WriteByte('\n')
	}
	var stmts []string
	for _, part := range strings.Split(cleaned.String(), ";") {
		s := strings.TrimSpace(part)
		if s != "" {
			stmts = append(stmts, s)
		}
	}
	return stmts, nil
}

func loadSnapshot(path string) (*snapshotData, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		return nil, err
	}
	defer gz.Close()

	snap := &snapshotData{
		nodesByFile: make(map[string][]NodeRecord),
		edgesByFile: make(map[string][]EdgeRecord),
	}
	edgeSources := make(map[string]struct{})
	termSet := make(map[string]struct{})
	preferredTerms := []string{
		"Marshal", "Unmarshal", "ListenAndServe", "NewRequest", "Compile",
		"Execute", "Decode", "Encode", "Parse", "Write", "Read", "Close",
		"ServeHTTP", "HandleFunc", "Dial", "Format", "Sprint", "Match",
	}

	sc := bufio.NewScanner(gz)
	sc.Buffer(make([]byte, 64*1024), 4*1024*1024)
	for sc.Scan() {
		var env Envelope
		if err := json.Unmarshal(sc.Bytes(), &env); err != nil {
			return nil, err
		}
		switch env.Type {
		case "file":
			if env.File != nil {
				snap.files = append(snap.files, *env.File)
				snap.filePaths = append(snap.filePaths, env.File.Path)
			}
		case "node":
			if env.Node != nil {
				n := *env.Node
				snap.nodes = append(snap.nodes, n)
				snap.nodeIDs = append(snap.nodeIDs, n.ID)
				snap.nodesByFile[n.FilePath] = append(snap.nodesByFile[n.FilePath], n)
				if len(n.Name) >= 6 && n.IsExported {
					termSet[n.Name] = struct{}{}
				}
			}
		case "edge":
			if env.Edge != nil {
				e := *env.Edge
				snap.edges = append(snap.edges, e)
				snap.edgesByFile[e.SourceFilePath] = append(snap.edgesByFile[e.SourceFilePath], e)
				edgeSources[e.ID] = struct{}{}
			}
		}
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}

	for id := range edgeSources {
		snap.edgeNodeIDs = append(snap.edgeNodeIDs, id)
	}
	sort.Strings(snap.edgeNodeIDs)

	for _, fp := range snap.filePaths {
		if len(snap.nodesByFile[fp]) > 0 && len(snap.nodesByFile[fp]) <= 40 {
			snap.ciFiles = append(snap.ciFiles, fp)
		}
	}

	for _, pt := range preferredTerms {
		if _, ok := termSet[pt]; ok {
			snap.searchTerms = append(snap.searchTerms, pt)
		}
	}
	for term := range termSet {
		if len(snap.searchTerms) >= 64 {
			break
		}
		if len(term) >= 8 && isASCIIAlphaNum(term) {
			snap.searchTerms = append(snap.searchTerms, term)
		}
	}
	return snap, nil
}

func isASCIIAlphaNum(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		ok := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
		if !ok {
			return false
		}
	}
	return len(s) > 0
}

func strVal(s string) *structpb.Value {
	return structpb.NewStringValue(s)
}

func intVal(n int64) *structpb.Value {
	return structpb.NewStringValue(fmt.Sprintf("%d", n))
}

func boolVal(b bool) *structpb.Value {
	return structpb.NewBoolValue(b)
}

func strType() *sppb.Type {
	return &sppb.Type{Code: sppb.TypeCode_STRING}
}

func arrStrType() *sppb.Type {
	return &sppb.Type{
		Code:             sppb.TypeCode_ARRAY,
		ArrayElementType: strType(),
	}
}

func strListVal(items []string) *structpb.Value {
	vals := make([]*structpb.Value, len(items))
	for i, s := range items {
		vals[i] = strVal(s)
	}
	return structpb.NewListValue(&structpb.ListValue{Values: vals})
}

func createSession(ctx context.Context, client sppb.SpannerClient, dbName string) (string, error) {
	sess, err := client.CreateSession(ctx, &sppb.CreateSessionRequest{Database: dbName})
	if err != nil {
		return "", err
	}
	return sess.GetName(), nil
}

func sendBatchGroup(ctx context.Context, client sppb.SpannerClient, session string, g *sppb.BatchWriteRequest_MutationGroup) error {
	stream, err := client.BatchWrite(ctx, &sppb.BatchWriteRequest{
		Session:        session,
		MutationGroups: []*sppb.BatchWriteRequest_MutationGroup{g},
	})
	if err != nil {
		return err
	}
	var groupErr error
	for {
		resp, rerr := stream.Recv()
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			groupErr = rerr
			break
		}
		if st := resp.GetStatus(); st != nil && st.GetCode() != int32(codes.OK) {
			groupErr = fmt.Errorf("code=%d msg=%s", st.GetCode(), st.GetMessage())
		}
	}
	return groupErr
}

func buildFileGroups(files []FileRecord, now int64) []*sppb.BatchWriteRequest_MutationGroup {
	cols := []string{"path", "content_hash", "language", "size", "modified_at", "indexed_at", "node_count"}
	var groups []*sppb.BatchWriteRequest_MutationGroup
	for start := 0; start < len(files); start += batchGroupRows {
		end := start + batchGroupRows
		if end > len(files) {
			end = len(files)
		}
		vals := make([]*structpb.ListValue, 0, end-start)
		for i := start; i < end; i++ {
			f := files[i]
			vals = append(vals, &structpb.ListValue{Values: []*structpb.Value{
				strVal(f.Path),
				strVal(fmt.Sprintf("hash-%d", i)),
				strVal(f.Language),
				intVal(f.Size),
				intVal(now),
				intVal(now),
				intVal(f.NodeCount),
			}})
		}
		groups = append(groups, &sppb.BatchWriteRequest_MutationGroup{
			Mutations: []*sppb.Mutation{{
				Operation: &sppb.Mutation_InsertOrUpdate{
					InsertOrUpdate: &sppb.Mutation_Write{
						Table:   "files",
						Columns: cols,
						Values:  vals,
					},
				},
			}},
		})
	}
	return groups
}

var nodeCols = []string{
	"id", "kind", "name", "qualified_name", "file_path", "language",
	"start_line", "end_line", "start_column", "end_column",
	"docstring", "signature", "visibility",
	"is_exported", "is_async", "is_static", "is_abstract",
	"file_seq", "updated_at",
}

var edgeCols = []string{
	"id", "target", "kind", "line_key", "col_key",
	"line", "col", "provenance", "source_file_path",
}

func buildNodeGroups(nodes []NodeRecord, ts int64) []*sppb.BatchWriteRequest_MutationGroup {
	var groups []*sppb.BatchWriteRequest_MutationGroup
	for start := 0; start < len(nodes); start += batchGroupRows {
		end := start + batchGroupRows
		if end > len(nodes) {
			end = len(nodes)
		}
		vals := make([]*structpb.ListValue, 0, end-start)
		for i := start; i < end; i++ {
			n := nodes[i]
			vals = append(vals, &structpb.ListValue{Values: []*structpb.Value{
				strVal(n.ID),
				strVal(n.Kind),
				strVal(n.Name),
				strVal(n.QualifiedName),
				strVal(n.FilePath),
				strVal(n.Language),
				intVal(n.StartLine),
				intVal(n.EndLine),
				intVal(n.StartColumn),
				intVal(n.EndColumn),
				strVal(n.Docstring),
				strVal(n.Signature),
				strVal(n.Visibility),
				boolVal(n.IsExported),
				boolVal(false),
				boolVal(false),
				boolVal(false),
				intVal(n.FileSeq),
				intVal(ts),
			}})
		}
		groups = append(groups, &sppb.BatchWriteRequest_MutationGroup{
			Mutations: []*sppb.Mutation{{
				Operation: &sppb.Mutation_InsertOrUpdate{
					InsertOrUpdate: &sppb.Mutation_Write{
						Table:   "nodes",
						Columns: nodeCols,
						Values:  vals,
					},
				},
			}},
		})
	}
	return groups
}

func buildEdgeGroups(edges []EdgeRecord) []*sppb.BatchWriteRequest_MutationGroup {
	var groups []*sppb.BatchWriteRequest_MutationGroup
	for start := 0; start < len(edges); start += batchGroupRows {
		end := start + batchGroupRows
		if end > len(edges) {
			end = len(edges)
		}
		vals := make([]*structpb.ListValue, 0, end-start)
		for i := start; i < end; i++ {
			e := edges[i]
			vals = append(vals, &structpb.ListValue{Values: []*structpb.Value{
				strVal(e.ID),
				strVal(e.Target),
				strVal(e.Kind),
				intVal(e.LineKey),
				intVal(e.ColKey),
				intVal(e.Line),
				intVal(e.Col),
				strVal(e.Provenance),
				strVal(e.SourceFilePath),
			}})
		}
		groups = append(groups, &sppb.BatchWriteRequest_MutationGroup{
			Mutations: []*sppb.Mutation{{
				Operation: &sppb.Mutation_InsertOrUpdate{
					InsertOrUpdate: &sppb.Mutation_Write{
						Table:   "edges",
						Columns: edgeCols,
						Values:  vals,
					},
				},
			}},
		})
	}
	return groups
}

func runBulkIngest(ctx context.Context, client sppb.SpannerClient, session string, snap *snapshotData) metrics {
	now := time.Now().UnixMilli()
	var groups []*sppb.BatchWriteRequest_MutationGroup
	groups = append(groups, buildFileGroups(snap.files, now)...)
	groups = append(groups, buildNodeGroups(snap.nodes, now)...)
	groups = append(groups, buildEdgeGroups(snap.edges)...)

	totalRows := len(snap.files) + len(snap.nodes) + len(snap.edges)
	m := metrics{
		name:      "bulk_ingest_golang",
		conc:      1,
		ops:       len(groups),
		rows:      totalRows,
		latencies: make([]time.Duration, 0, len(groups)),
	}
	tStart := time.Now()
	for _, g := range groups {
		t0 := time.Now()
		err := sendBatchGroup(ctx, client, session, g)
		m.latencies = append(m.latencies, time.Since(t0))
		if err != nil {
			m.errors++
			if m.sampleErr == "" {
				m.sampleErr = err.Error()
			}
		}
	}
	m.wall = time.Since(tStart)
	return m
}

func runConcurrent(name string, conc, ops int, fn func(workerIdx, opIdx int) error) metrics {
	lats := make([]time.Duration, ops)
	var errCount atomic.Int64
	var timeoutCount atomic.Int64
	var errOnce sync.Once
	var sampleErr string
	var wg sync.WaitGroup
	var nextOp atomic.Int64
	startWall := time.Now()
	for w := 0; w < conc; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for {
				idx := int(nextOp.Add(1) - 1)
				if idx >= ops {
					return
				}
				t0 := time.Now()
				err := fn(worker, idx)
				lats[idx] = time.Since(t0)
				if err != nil {
					errCount.Add(1)
					if status.Code(err) == codes.DeadlineExceeded || strings.Contains(err.Error(), "deadline exceeded") {
						timeoutCount.Add(1)
					}
					errOnce.Do(func() {
						sampleErr = err.Error()
					})
				}
			}
		}(w)
	}
	wg.Wait()
	return metrics{
		name:      name,
		conc:      conc,
		ops:       ops,
		errors:    errCount.Load(),
		timeouts:  timeoutCount.Load(),
		sampleErr: sampleErr,
		wall:      time.Since(startWall),
		latencies: lats,
	}
}

const searchSQL = `@{optimizer_version=6}
SELECT id, kind, name, qualified_name, file_path,
  (SCORE(name_tokens, @rq) * 20 + SCORE(qname_tokens, @rq) * 5 +
   SCORE(sig_tokens, @rq) * 2 + SCORE(doc_tokens, @rq)) AS score
FROM nodes
WHERE (SEARCH(name_tokens, @rq) OR SEARCH(qname_tokens, @rq)
   OR SEARCH(doc_tokens, @rq) OR SEARCH(sig_tokens, @rq)
   OR SEARCH_SUBSTRING(name_prefix_tokens, @sub))
ORDER BY score DESC LIMIT 50`

const searchFTSOnlySQL = `@{optimizer_version=6}
SELECT id, kind, name, qualified_name, file_path,
  (SCORE(name_tokens, @rq) * 20 + SCORE(qname_tokens, @rq) * 5 +
   SCORE(sig_tokens, @rq) * 2 + SCORE(doc_tokens, @rq)) AS score
FROM nodes
WHERE (SEARCH(name_tokens, @rq) OR SEARCH(qname_tokens, @rq)
   OR SEARCH(doc_tokens, @rq) OR SEARCH(sig_tokens, @rq))
ORDER BY score DESC LIMIT 50`

const pointLookupSQL = "SELECT id, kind, name, qualified_name, file_path, language, start_line, end_line, is_exported FROM nodes WHERE id = @id"

const neighborSQL = `SELECT e.id, e.target, e.kind, e.line, n.name AS n_name, n.kind AS n_kind, n.file_path AS n_file_path, n.is_exported AS n_is_exported
FROM edges e
JOIN nodes n ON n.id = e.target
WHERE e.id = @id
LIMIT 50`

const fileListingSQL = "SELECT id, kind, name, qualified_name, start_line, end_line, is_exported FROM nodes WHERE file_path = @path ORDER BY start_line"

const batchUnnestSQL = "SELECT id, kind, name, file_path, start_line FROM nodes WHERE file_path IN UNNEST(@paths)"

func runSearchStandalone(ctx context.Context, client sppb.SpannerClient, sessions []string, snap *snapshotData, name, sql string, withSub bool, conc, ops int) metrics {
	return runConcurrent(name, conc, ops, func(w, opIdx int) error {
		term := snap.searchTerms[(opIdx+w)%len(snap.searchTerms)]
		params := map[string]*structpb.Value{"rq": strVal(term)}
		types := map[string]*sppb.Type{"rq": strType()}
		if withSub {
			sub := term
			if len(sub) > 6 {
				sub = sub[:6]
			}
			params["sub"] = strVal(sub)
			types["sub"] = strType()
		}
		reqCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		_, err := client.ExecuteSql(reqCtx, &sppb.ExecuteSqlRequest{
			Session:    sessions[w%len(sessions)],
			Sql:        sql,
			Params:     &structpb.Struct{Fields: params},
			ParamTypes: types,
		})
		return err
	})
}

func runCISync(ctx context.Context, client sppb.SpannerClient, session string, snap *snapshotData, workerID int, fp string, ts int64) error {
	fileNodes := snap.nodesByFile[fp]
	fileEdges := snap.edgesByFile[fp]
	if len(fileNodes) == 0 {
		return nil
	}

	reqCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	var delKeys []*structpb.ListValue
	for _, n := range fileNodes {
		delKeys = append(delKeys, &structpb.ListValue{Values: []*structpb.Value{strVal(n.ID)}})
	}
	delGroup := &sppb.BatchWriteRequest_MutationGroup{
		Mutations: []*sppb.Mutation{{
			Operation: &sppb.Mutation_Delete_{
				Delete: &sppb.Mutation_Delete{
					Table:  "nodes",
					KeySet: &sppb.KeySet{Keys: delKeys},
				},
			},
		}},
	}
	if err := sendBatchGroup(reqCtx, client, session, delGroup); err != nil {
		return fmt.Errorf("ci delete: %w", err)
	}

	for _, g := range buildNodeGroups(fileNodes, ts) {
		if err := sendBatchGroup(reqCtx, client, session, g); err != nil {
			return fmt.Errorf("ci upsert nodes: %w", err)
		}
	}
	for _, g := range buildEdgeGroups(fileEdges) {
		if err := sendBatchGroup(reqCtx, client, session, g); err != nil {
			return fmt.Errorf("ci upsert edges: %w", err)
		}
	}

	metaKey := fmt.Sprintf("ci_sync_worker_%d", workerID)
	metaVal := fmt.Sprintf("%s@%d", fp, ts)
	rs, err := client.ExecuteSql(reqCtx, &sppb.ExecuteSqlRequest{
		Session: session,
		Transaction: &sppb.TransactionSelector{
			Selector: &sppb.TransactionSelector_Begin{
				Begin: &sppb.TransactionOptions{
					Mode: &sppb.TransactionOptions_ReadWrite_{ReadWrite: &sppb.TransactionOptions_ReadWrite{}},
				},
			},
		},
		Sql: "INSERT INTO project_metadata (key, value, updated_at) VALUES (@k, @v, @ts) ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at",
		Params: &structpb.Struct{Fields: map[string]*structpb.Value{
			"k":  strVal(metaKey),
			"v":  strVal(metaVal),
			"ts": intVal(ts),
		}},
		ParamTypes: map[string]*sppb.Type{
			"k":  strType(),
			"v":  strType(),
			"ts": &sppb.Type{Code: sppb.TypeCode_INT64},
		},
	})
	if err != nil {
		return fmt.Errorf("ci metadata inline begin: %w", err)
	}
	txID := rs.GetMetadata().GetTransaction().GetId()
	if len(txID) == 0 {
		return fmt.Errorf("ci metadata empty tx id")
	}
	_, err = client.Commit(reqCtx, &sppb.CommitRequest{
		Session:     session,
		Transaction: &sppb.CommitRequest_TransactionId{TransactionId: txID},
	})
	if err != nil {
		_, _ = client.Rollback(ctx, &sppb.RollbackRequest{Session: session, TransactionId: txID})
		return fmt.Errorf("ci metadata commit: %w", err)
	}
	return nil
}

func main() {
	addr := flag.String("addr", "127.0.0.1:15000", "mini-omni gRPC address")
	snapshotPath := flag.String("snapshot", "golang-graph.jsonl.gz", "path to gzipped JSONL snapshot")
	schemaPath := flag.String("schema", "schema.spanner.sql", "path to schema.spanner.sql")
	dbID := flag.String("db", "cg-golang", "temporary database id")
	duration := flag.Duration("duration", 30*time.Second, "team workload duration")
	pauseBeforeDrop := flag.Duration("pause-before-drop", 0, "sleep before dropping db to allow footprint capture")
	flag.Parse()

	tLoad := time.Now()
	snap, err := loadSnapshot(*snapshotPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "load snapshot: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf(
		"INFO snapshot_loaded_ms=%.2f files=%d nodes=%d edges=%d ci_files=%d search_terms=%d\n",
		ms(time.Since(tLoad)), len(snap.files), len(snap.nodes), len(snap.edges), len(snap.ciFiles), len(snap.searchTerms),
	)

	ddl, err := parseDDL(*schemaPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "parse ddl: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("INFO ddl_statements=%d addr=%s db=%s duration=%s\n", len(ddl), *addr, *dbID, duration.String())

	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		fmt.Fprintf(os.Stderr, "dial: %v\n", err)
		os.Exit(1)
	}
	defer conn.Close()

	ctx := context.Background()
	healthClient := healthpb.NewHealthClient(conn)
	adminClient := dbadminpb.NewDatabaseAdminClient(conn)
	spannerClient := sppb.NewSpannerClient(conn)

	hResp, err := healthClient.Check(ctx, &healthpb.HealthCheckRequest{})
	if err != nil {
		fmt.Fprintf(os.Stderr, "initial health check: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("INFO initial_health=%s\n", hResp.GetStatus().String())

	parent := "projects/default/instances/default"
	fullDB := parent + "/databases/" + *dbID
	_, _ = adminClient.DropDatabase(ctx, &dbadminpb.DropDatabaseRequest{Database: fullDB})

	tCreate := time.Now()
	_, err = adminClient.CreateDatabase(ctx, &dbadminpb.CreateDatabaseRequest{
		Parent:          parent,
		CreateStatement: "CREATE DATABASE `" + *dbID + "`",
		ExtraStatements: ddl,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "create database: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("INFO create_db_ms=%.2f\n", ms(time.Since(tCreate)))

	engSessions := make([]string, engineerCount)
	for i := range engSessions {
		s, err := createSession(ctx, spannerClient, fullDB)
		if err != nil {
			fmt.Fprintf(os.Stderr, "create eng session %d: %v\n", i, err)
			os.Exit(1)
		}
		engSessions[i] = s
	}
	ciSessions := make([]string, ciSyncCount)
	for i := range ciSessions {
		s, err := createSession(ctx, spannerClient, fullDB)
		if err != nil {
			fmt.Fprintf(os.Stderr, "create ci session %d: %v\n", i, err)
			os.Exit(1)
		}
		ciSessions[i] = s
	}

	ingest := runBulkIngest(ctx, spannerClient, ciSessions[0], snap)
	ingest.print()

	runSearchStandalone(ctx, spannerClient, engSessions, snap, "search_fts_only_c1", searchFTSOnlySQL, false, 1, 200).print()
	runSearchStandalone(ctx, spannerClient, engSessions, snap, "search_fts_only_c4", searchFTSOnlySQL, false, 4, 200).print()
	runSearchStandalone(ctx, spannerClient, engSessions, snap, "search_with_sub_c1", searchSQL, true, 1, 200).print()
	runSearchStandalone(ctx, spannerClient, engSessions, snap, "search_with_sub_c4", searchSQL, true, 4, 200).print()

	var (
		bAll      bucketCollector
		bSearch   bucketCollector
		bPoint    bucketCollector
		bNeighbor bucketCollector
		bFileList bucketCollector
		bUnnest   bucketCollector
		bCISync   bucketCollector
	)

	deadline := time.Now().Add(*duration)
	teamStart := time.Now()
	var wg sync.WaitGroup

	for e := 0; e < engineerCount; e++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(1000 + worker)))
			sess := engSessions[worker]
			for time.Now().Before(deadline) {
				roll := rng.Intn(100)
				reqCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
				t0 := time.Now()
				var err error
				var bucket *bucketCollector
				switch {
				case roll < 35:
					bucket = &bSearch
					term := snap.searchTerms[rng.Intn(len(snap.searchTerms))]
					sub := term
					if len(sub) > 6 {
						sub = sub[:6]
					}
					_, err = spannerClient.ExecuteSql(reqCtx, &sppb.ExecuteSqlRequest{
						Session: sess,
						Sql:     searchFTSOnlySQL,
						Params:  &structpb.Struct{Fields: map[string]*structpb.Value{"rq": strVal(term)}},
						ParamTypes: map[string]*sppb.Type{
							"rq": strType(),
						},
					})
					_ = sub
				case roll < 60:
					bucket = &bPoint
					id := snap.nodeIDs[rng.Intn(len(snap.nodeIDs))]
					_, err = spannerClient.ExecuteSql(reqCtx, &sppb.ExecuteSqlRequest{
						Session:    sess,
						Sql:        pointLookupSQL,
						Params:     &structpb.Struct{Fields: map[string]*structpb.Value{"id": strVal(id)}},
						ParamTypes: map[string]*sppb.Type{"id": strType()},
					})
				case roll < 80:
					bucket = &bNeighbor
					id := snap.edgeNodeIDs[rng.Intn(len(snap.edgeNodeIDs))]
					_, err = spannerClient.ExecuteSql(reqCtx, &sppb.ExecuteSqlRequest{
						Session:    sess,
						Sql:        neighborSQL,
						Params:     &structpb.Struct{Fields: map[string]*structpb.Value{"id": strVal(id)}},
						ParamTypes: map[string]*sppb.Type{"id": strType()},
					})
				case roll < 95:
					bucket = &bFileList
					fp := snap.filePaths[rng.Intn(len(snap.filePaths))]
					_, err = spannerClient.ExecuteSql(reqCtx, &sppb.ExecuteSqlRequest{
						Session:    sess,
						Sql:        fileListingSQL,
						Params:     &structpb.Struct{Fields: map[string]*structpb.Value{"path": strVal(fp)}},
						ParamTypes: map[string]*sppb.Type{"path": strType()},
					})
				default:
					bucket = &bUnnest
					paths := make([]string, 50)
					base := rng.Intn(len(snap.filePaths))
					for i := 0; i < 50; i++ {
						paths[i] = snap.filePaths[(base+i)%len(snap.filePaths)]
					}
					_, err = spannerClient.ExecuteSql(reqCtx, &sppb.ExecuteSqlRequest{
						Session:    sess,
						Sql:        batchUnnestSQL,
						Params:     &structpb.Struct{Fields: map[string]*structpb.Value{"paths": strListVal(paths)}},
						ParamTypes: map[string]*sppb.Type{"paths": arrStrType()},
					})
				}
				d := time.Since(t0)
				cancel()
				bucket.add(d, err)
				bAll.add(d, err)
			}
		}(e)
	}

	for c := 0; c < ciSyncCount; c++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(2000 + worker)))
			sess := ciSessions[worker]
			for time.Now().Before(deadline) {
				fp := snap.ciFiles[rng.Intn(len(snap.ciFiles))]
				t0 := time.Now()
				err := runCISync(ctx, spannerClient, sess, snap, worker, fp, time.Now().UnixMilli())
				d := time.Since(t0)
				bCISync.add(d, err)
			}
		}(c)
	}

	wg.Wait()
	teamWall := time.Since(teamStart)
	fmt.Printf("INFO team_wall_ms=%.2f engineers=%d ci_workers=%d\n", ms(teamWall), engineerCount, ciSyncCount)
	bAll.toMetrics("team_engineers_total", engineerCount, teamWall).print()
	bSearch.toMetrics("team_search_35pct", engineerCount, teamWall).print()
	bPoint.toMetrics("team_point_25pct", engineerCount, teamWall).print()
	bNeighbor.toMetrics("team_neighbor_20pct", engineerCount, teamWall).print()
	bFileList.toMetrics("team_file_list_15pct", engineerCount, teamWall).print()
	bUnnest.toMetrics("team_unnest50_5pct", engineerCount, teamWall).print()
	bCISync.toMetrics("team_ci_sync", ciSyncCount, teamWall).print()

	fmt.Println("READY_FOR_SNAPSHOT")
	if *pauseBeforeDrop > 0 {
		time.Sleep(*pauseBeforeDrop)
	}

	for _, s := range append(engSessions, ciSessions...) {
		_, _ = spannerClient.DeleteSession(ctx, &sppb.DeleteSessionRequest{Name: s})
	}

	if _, err := adminClient.DropDatabase(ctx, &dbadminpb.DropDatabaseRequest{Database: fullDB}); err != nil {
		fmt.Fprintf(os.Stderr, "drop database: %v\n", err)
		os.Exit(1)
	}
	fmt.Println("INFO dropped_db=true")

	hResp, err = healthClient.Check(ctx, &healthpb.HealthCheckRequest{})
	if err != nil {
		fmt.Fprintf(os.Stderr, "final health check: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("INFO final_health=%s\n", hResp.GetStatus().String())
}
