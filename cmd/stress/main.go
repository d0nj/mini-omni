package main

import (
	"context"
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
	totalNodes     = 10000
	edgesPerNode   = 2
	totalEdges     = totalNodes * edgesPerNode
	totalFiles     = 500
	batchGroupRows = 200
)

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

func (m metrics) print() {
	rate := float64(m.ops) / m.wall.Seconds()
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

func intType() *sppb.Type {
	return &sppb.Type{Code: sppb.TypeCode_INT64}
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

func nodeID(i int) string {
	return fmt.Sprintf("node-%06d", i)
}

func filePath(i int) string {
	return fmt.Sprintf("src/pkg_%02d/module_%03d.ts", i%20, i)
}

func nodeName(i int) string {
	prefixes := []string{"handle", "resolve", "compute", "dispatch", "validate", "parse", "render", "index", "query", "build"}
	nouns := []string{"Request", "Symbol", "Graph", "Transaction", "Session", "Schema", "Index", "Token", "Node", "Edge"}
	return fmt.Sprintf("%s%s%d", prefixes[i%len(prefixes)], nouns[(i/len(prefixes))%len(nouns)], i)
}

func nodeKind(i int) string {
	kinds := []string{"function", "method", "class", "interface", "type", "variable"}
	return kinds[i%len(kinds)]
}

func nodeLang(i int) string {
	langs := []string{"typescript", "go", "python", "rust"}
	return langs[i%len(langs)]
}

func createSession(ctx context.Context, client sppb.SpannerClient, dbName string) (string, error) {
	sess, err := client.CreateSession(ctx, &sppb.CreateSessionRequest{Database: dbName})
	if err != nil {
		return "", err
	}
	return sess.GetName(), nil
}

func runBatchWrite(ctx context.Context, client sppb.SpannerClient, session string) metrics {
	nodeCols := []string{
		"id", "kind", "name", "qualified_name", "file_path", "language",
		"start_line", "end_line", "start_column", "end_column",
		"docstring", "signature", "visibility",
		"is_exported", "is_async", "is_static", "is_abstract",
		"file_seq", "updated_at",
	}
	edgeCols := []string{
		"id", "target", "kind", "line_key", "col_key",
		"line", "col", "provenance", "source_file_path",
	}
	now := time.Now().UnixMilli()

	var nodeGroups []*sppb.BatchWriteRequest_MutationGroup
	for start := 0; start < totalNodes; start += batchGroupRows {
		end := start + batchGroupRows
		if end > totalNodes {
			end = totalNodes
		}
		vals := make([]*structpb.ListValue, 0, end-start)
		for i := start; i < end; i++ {
			name := nodeName(i)
			fp := filePath(i % totalFiles)
			lang := nodeLang(i)
			kind := nodeKind(i)
			line := int64((i%200)*5 + 1)
			doc := fmt.Sprintf("Performs %s operations for %s in %s.", name, kind, fp)
			sig := fmt.Sprintf("export function %s(id: string, ctx: Context): Promise<Result>", name)
			vals = append(vals, &structpb.ListValue{Values: []*structpb.Value{
				strVal(nodeID(i)),
				strVal(kind),
				strVal(name),
				strVal(fp + "::" + name),
				strVal(fp),
				strVal(lang),
				intVal(line),
				intVal(line + 12),
				intVal(0),
				intVal(42),
				strVal(doc),
				strVal(sig),
				strVal("public"),
				boolVal(i%2 == 0),
				boolVal(i%3 == 0),
				boolVal(false),
				boolVal(false),
				intVal(int64(i % 20)),
				intVal(now),
			}})
		}
		nodeGroups = append(nodeGroups, &sppb.BatchWriteRequest_MutationGroup{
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

	var edgeGroups []*sppb.BatchWriteRequest_MutationGroup
	edgeCount := 0
	var curVals []*structpb.ListValue
	for i := 0; i < totalNodes; i++ {
		srcFP := filePath(i % totalFiles)
		for e := 0; e < edgesPerNode; e++ {
			targetIdx := (i + (e+1)*137) % totalNodes
			line := int64((i%200)*5 + e + 2)
			col := int64(4 + e*3)
			curVals = append(curVals, &structpb.ListValue{Values: []*structpb.Value{
				strVal(nodeID(i)),
				strVal(nodeID(targetIdx)),
				strVal("calls"),
				intVal(line),
				intVal(col),
				intVal(line),
				intVal(col),
				strVal("scip"),
				strVal(srcFP),
			}})
			edgeCount++
			if len(curVals) == batchGroupRows {
				edgeGroups = append(edgeGroups, &sppb.BatchWriteRequest_MutationGroup{
					Mutations: []*sppb.Mutation{{
						Operation: &sppb.Mutation_InsertOrUpdate{
							InsertOrUpdate: &sppb.Mutation_Write{
								Table:   "edges",
								Columns: edgeCols,
								Values:  curVals,
							},
						},
					}},
				})
				curVals = nil
			}
		}
	}
	if len(curVals) > 0 {
		edgeGroups = append(edgeGroups, &sppb.BatchWriteRequest_MutationGroup{
			Mutations: []*sppb.Mutation{{
				Operation: &sppb.Mutation_InsertOrUpdate{
					InsertOrUpdate: &sppb.Mutation_Write{
						Table:   "edges",
						Columns: edgeCols,
						Values:  curVals,
					},
				},
			}},
		})
	}

	allGroups := append(nodeGroups, edgeGroups...)
	m := metrics{
		name:      "batch_write_nodes_edges",
		conc:      1,
		ops:       len(allGroups),
		rows:      totalNodes + edgeCount,
		latencies: make([]time.Duration, 0, len(allGroups)),
	}
	startWall := time.Now()
	for _, g := range allGroups {
		t0 := time.Now()
		stream, err := client.BatchWrite(ctx, &sppb.BatchWriteRequest{
			Session:        session,
			MutationGroups: []*sppb.BatchWriteRequest_MutationGroup{g},
		})
		if err != nil {
			m.errors++
			if m.sampleErr == "" {
				m.sampleErr = err.Error()
			}
			m.latencies = append(m.latencies, time.Since(t0))
			continue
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
		m.latencies = append(m.latencies, time.Since(t0))
		if groupErr != nil {
			m.errors++
			if m.sampleErr == "" {
				m.sampleErr = groupErr.Error()
			}
		}
	}
	m.wall = time.Since(startWall)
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

func runPointLookups(ctx context.Context, client sppb.SpannerClient, sessions []string, conc, ops int) metrics {
	query := "SELECT id, kind, name, qualified_name, file_path, language, start_line, end_line FROM nodes WHERE id = @id"
	return runConcurrent(fmt.Sprintf("point_lookup_c%d", conc), conc, ops, func(w, opIdx int) error {
		id := nodeID((opIdx*7919 + w*104729) % totalNodes)
		reqCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		rs, err := client.ExecuteSql(reqCtx, &sppb.ExecuteSqlRequest{
			Session: sessions[w%len(sessions)],
			Sql:     query,
			Params: &structpb.Struct{Fields: map[string]*structpb.Value{
				"id": strVal(id),
			}},
			ParamTypes: map[string]*sppb.Type{"id": strType()},
		})
		if err != nil {
			return err
		}
		if len(rs.GetRows()) != 1 {
			return fmt.Errorf("expected 1 row for %s, got %d", id, len(rs.GetRows()))
		}
		return nil
	})
}

func runBatchUnnest(ctx context.Context, client sppb.SpannerClient, sessions []string, conc, ops int) metrics {
	query := "SELECT id, kind, name, file_path, start_line FROM nodes WHERE file_path IN UNNEST(@paths)"
	return runConcurrent(fmt.Sprintf("batch_unnest_50_c%d", conc), conc, ops, func(w, opIdx int) error {
		paths := make([]string, 50)
		base := (opIdx*17 + w*31) % totalFiles
		for i := 0; i < 50; i++ {
			paths[i] = filePath((base + i) % totalFiles)
		}
		reqCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		rs, err := client.ExecuteSql(reqCtx, &sppb.ExecuteSqlRequest{
			Session: sessions[w%len(sessions)],
			Sql:     query,
			Params: &structpb.Struct{Fields: map[string]*structpb.Value{
				"paths": strListVal(paths),
			}},
			ParamTypes: map[string]*sppb.Type{"paths": arrStrType()},
		})
		if err != nil {
			return err
		}
		if len(rs.GetRows()) == 0 {
			return fmt.Errorf("expected rows for UNNEST batch %d, got 0", opIdx)
		}
		return nil
	})
}

func runSearch(ctx context.Context, client sppb.SpannerClient, sessions []string, conc, ops int) metrics {
	terms := []string{"handleRequest", "resolveSymbol", "computeGraph", "dispatchTransaction", "validateSchema", "parseToken", "renderNode", "queryIndex"}
	query := `@{optimizer_version=6}
SELECT id, kind, name, qualified_name, file_path,
  (SCORE(name_tokens, @rq) * 20 + SCORE(qname_tokens, @rq) * 5 +
   SCORE(sig_tokens, @rq) * 2 + SCORE(doc_tokens, @rq)) AS score
FROM nodes
WHERE (SEARCH(name_tokens, @rq) OR SEARCH(qname_tokens, @rq)
   OR SEARCH(doc_tokens, @rq) OR SEARCH(sig_tokens, @rq)
   OR SEARCH_SUBSTRING(name_prefix_tokens, @sub))
ORDER BY score DESC LIMIT 50`
	return runConcurrent(fmt.Sprintf("search_c%d", conc), conc, ops, func(w, opIdx int) error {
		term := terms[(opIdx+w)%len(terms)]
		reqCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		rs, err := client.ExecuteSql(reqCtx, &sppb.ExecuteSqlRequest{
			Session: sessions[w%len(sessions)],
			Sql:     query,
			Params: &structpb.Struct{Fields: map[string]*structpb.Value{
				"rq":  strVal(term),
				"sub": strVal(term[:6]),
			}},
			ParamTypes: map[string]*sppb.Type{
				"rq":  strType(),
				"sub": strType(),
			},
		})
		if err != nil {
			return err
		}
		if len(rs.GetRows()) == 0 {
			return fmt.Errorf("expected search rows for %q, got 0", term)
		}
		return nil
	})
}

func runMixedRW(ctx context.Context, client sppb.SpannerClient, sessions, readerSessions []string, conc, ops int) (metrics, int64, int64) {
	stopReaders := make(chan struct{})
	var bgReads atomic.Int64
	var bgReadErrs atomic.Int64
	var rwg sync.WaitGroup
	readSQL := "SELECT id, name, updated_at FROM nodes WHERE id = @id"
	for r := 0; r < 4; r++ {
		rwg.Add(1)
		go func(idx int) {
			defer rwg.Done()
			rng := rand.New(rand.NewSource(int64(idx + 1)))
			for {
				select {
				case <-stopReaders:
					return
				default:
					id := nodeID(rng.Intn(totalNodes))
					reqCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
					_, err := client.ExecuteSql(reqCtx, &sppb.ExecuteSqlRequest{
						Session: readerSessions[idx%len(readerSessions)],
						Sql:     readSQL,
						Params:  &structpb.Struct{Fields: map[string]*structpb.Value{"id": strVal(id)}},
						ParamTypes: map[string]*sppb.Type{
							"id": strType(),
						},
					})
					cancel()
					if err != nil {
						bgReadErrs.Add(1)
					} else {
						bgReads.Add(1)
					}
				}
			}
		}(r)
	}

	updateSQL := "UPDATE nodes SET updated_at = @ts WHERE id = @id"
	rwMetrics := runConcurrent(fmt.Sprintf("mixed_rw_c%d", conc), conc, ops, func(w, opIdx int) error {
		sess := sessions[w%len(sessions)]
		id := nodeID((opIdx*3571 + w*1013) % totalNodes)
		ts := time.Now().UnixMilli()
		reqCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()

		var txID []byte
		if opIdx%2 == 0 {
			tx, err := client.BeginTransaction(reqCtx, &sppb.BeginTransactionRequest{
				Session: sess,
				Options: &sppb.TransactionOptions{
					Mode: &sppb.TransactionOptions_ReadWrite_{ReadWrite: &sppb.TransactionOptions_ReadWrite{}},
				},
			})
			if err != nil {
				return err
			}
			txID = tx.GetId()
			_, err = client.ExecuteSql(reqCtx, &sppb.ExecuteSqlRequest{
				Session:     sess,
				Transaction: &sppb.TransactionSelector{Selector: &sppb.TransactionSelector_Id{Id: txID}},
				Sql:         updateSQL,
				Params: &structpb.Struct{Fields: map[string]*structpb.Value{
					"id": strVal(id),
					"ts": intVal(ts),
				}},
				ParamTypes: map[string]*sppb.Type{"id": strType(), "ts": intType()},
			})
			if err != nil {
				_, _ = client.Rollback(ctx, &sppb.RollbackRequest{Session: sess, TransactionId: txID})
				return err
			}
		} else {
			rs, err := client.ExecuteSql(reqCtx, &sppb.ExecuteSqlRequest{
				Session: sess,
				Transaction: &sppb.TransactionSelector{
					Selector: &sppb.TransactionSelector_Begin{
						Begin: &sppb.TransactionOptions{
							Mode: &sppb.TransactionOptions_ReadWrite_{ReadWrite: &sppb.TransactionOptions_ReadWrite{}},
						},
					},
				},
				Sql: updateSQL,
				Params: &structpb.Struct{Fields: map[string]*structpb.Value{
					"id": strVal(id),
					"ts": intVal(ts),
				}},
				ParamTypes: map[string]*sppb.Type{"id": strType(), "ts": intType()},
			})
			if err != nil {
				return err
			}
			txID = rs.GetMetadata().GetTransaction().GetId()
			if len(txID) == 0 {
				return fmt.Errorf("inline begin returned empty tx id")
			}
		}

		_, err := client.Commit(reqCtx, &sppb.CommitRequest{
			Session:     sess,
			Transaction: &sppb.CommitRequest_TransactionId{TransactionId: txID},
		})
		if err != nil {
			_, _ = client.Rollback(ctx, &sppb.RollbackRequest{Session: sess, TransactionId: txID})
			return err
		}
		return nil
	})

	close(stopReaders)
	rwg.Wait()
	return rwMetrics, bgReads.Load(), bgReadErrs.Load()
}

func main() {
	addr := flag.String("addr", "127.0.0.1:15000", "mini-omni gRPC address")
	schemaPath := flag.String("schema", "", "path to schema.spanner.sql")
	dbID := flag.String("db", "cg-stress", "temporary database id")
	pauseBeforeDrop := flag.Duration("pause-before-drop", 0, "sleep before dropping db to allow external footprint capture")
	flag.Parse()

	if *schemaPath == "" {
		fmt.Fprintln(os.Stderr, "missing --schema")
		os.Exit(1)
	}

	ddl, err := parseDDL(*schemaPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "parse ddl: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("INFO ddl_statements=%d addr=%s db=%s\n", len(ddl), *addr, *dbID)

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
	_ = func() error {
		_, derr := adminClient.DropDatabase(ctx, &dbadminpb.DropDatabaseRequest{Database: fullDB})
		return derr
	}()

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

	sessions := make([]string, 16)
	for i := range sessions {
		s, err := createSession(ctx, spannerClient, fullDB)
		if err != nil {
			fmt.Fprintf(os.Stderr, "create session %d: %v\n", i, err)
			os.Exit(1)
		}
		sessions[i] = s
	}
	readerSessions := make([]string, 4)
	for i := range readerSessions {
		s, err := createSession(ctx, spannerClient, fullDB)
		if err != nil {
			fmt.Fprintf(os.Stderr, "create reader session %d: %v\n", i, err)
			os.Exit(1)
		}
		readerSessions[i] = s
	}

	bw := runBatchWrite(ctx, spannerClient, sessions[0])
	bw.print()

	runPointLookups(ctx, spannerClient, sessions, 1, 2000).print()
	runPointLookups(ctx, spannerClient, sessions, 8, 2000).print()
	runPointLookups(ctx, spannerClient, sessions, 16, 2000).print()

	runBatchUnnest(ctx, spannerClient, sessions, 8, 400).print()

	runSearch(ctx, spannerClient, sessions, 1, 200).print()
	runSearch(ctx, spannerClient, sessions, 4, 200).print()

	rw, bgReads, bgReadErrs := runMixedRW(ctx, spannerClient, sessions, readerSessions, 8, 400)
	rw.print()
	fmt.Printf("INFO mixed_rw_bg_reads=%d mixed_rw_bg_read_errors=%d\n", bgReads, bgReadErrs)

	fmt.Println("READY_FOR_SNAPSHOT")
	if *pauseBeforeDrop > 0 {
		time.Sleep(*pauseBeforeDrop)
	}

	for _, s := range append(sessions, readerSessions...) {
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
