package server_test

import (
	"context"
	"net"
	"os"
	"strings"
	"testing"

	"cloud.google.com/go/longrunning/autogen/longrunningpb"
	dbadminpb "cloud.google.com/go/spanner/admin/database/apiv1/databasepb"
	instadminpb "cloud.google.com/go/spanner/admin/instance/apiv1/instancepb"
	sppb "cloud.google.com/go/spanner/apiv1/spannerpb"
	"github.com/d0nj/mini-omni/internal/server"
	"github.com/d0nj/mini-omni/internal/store"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
)

func loadDDLStatements(t *testing.T, path string) []string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	clean := store.StripComments(string(b))
	var stmts []string
	for _, s := range strings.Split(clean, ";") {
		s = strings.TrimSpace(s)
		if s != "" {
			stmts = append(stmts, s)
		}
	}
	return stmts
}

func startTestServer(t *testing.T) (string, func()) {
	t.Helper()
	mgr, err := store.NewManager(t.TempDir())
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	gs := grpc.NewServer()
	healthpb.RegisterHealthServer(gs, &server.HealthServer{})
	instadminpb.RegisterInstanceAdminServer(gs, &server.InstanceAdminServer{})
	dbadminpb.RegisterDatabaseAdminServer(gs, server.NewDatabaseAdminServer(mgr))
	longrunningpb.RegisterOperationsServer(gs, &server.OperationsServer{})
	sppb.RegisterSpannerServer(gs, server.NewSpannerServer(mgr))
	go func() { _ = gs.Serve(lis) }()
	return lis.Addr().String(), func() {
		gs.Stop()
		_ = mgr.Close()
	}
}

func TestSpannerCGEndToEnd(t *testing.T) {
	addr := os.Getenv("MINI_OMNI_ADDR")
	if addr == "" {
		var cleanup func()
		addr, cleanup = startTestServer(t)
		defer cleanup()
	}

	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	ctx := context.Background()

	hc := healthpb.NewHealthClient(conn)
	hResp, err := hc.Check(ctx, &healthpb.HealthCheckRequest{})
	if err != nil || hResp.Status != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("health check failed: resp=%v err=%v", hResp, err)
	}

	dbAdmin := dbadminpb.NewDatabaseAdminClient(conn)
	sp := sppb.NewSpannerClient(conn)

	regDDL := loadDDLStatements(t, `testdata/schema.registry.sql`)
	if _, err := dbAdmin.CreateDatabase(ctx, &dbadminpb.CreateDatabaseRequest{
		Parent:          "projects/default/instances/default",
		CreateStatement: "CREATE DATABASE `spannercg-reg`",
		ExtraStatements: regDDL,
	}); err != nil {
		t.Fatalf("create registry db: %v", err)
	}

	graphDDL := loadDDLStatements(t, `testdata/schema.spanner.sql`)
	graphDB := "projects/default/instances/default/databases/cg-demo"
	if _, err := dbAdmin.CreateDatabase(ctx, &dbadminpb.CreateDatabaseRequest{
		Parent:          "projects/default/instances/default",
		CreateStatement: "CREATE DATABASE `cg-demo`",
		ExtraStatements: graphDDL,
	}); err != nil {
		t.Fatalf("create graph db: %v", err)
	}

	sess, err := sp.CreateSession(ctx, &sppb.CreateSessionRequest{
		Database: graphDB,
		Session:  &sppb.Session{Multiplexed: true},
	})
	if err != nil || !sess.Multiplexed {
		t.Fatalf("create session failed: sess=%v err=%v", sess, err)
	}

	bwStream, err := sp.BatchWrite(ctx, &sppb.BatchWriteRequest{
		Session: sess.Name,
		MutationGroups: []*sppb.BatchWriteRequest_MutationGroup{
			{
				Mutations: []*sppb.Mutation{
					{Operation: &sppb.Mutation_InsertOrUpdate{InsertOrUpdate: &sppb.Mutation_Write{
						Table:   "nodes",
						Columns: []string{"id", "kind", "name", "qualified_name", "file_path", "language", "start_line", "end_line", "start_column", "end_column", "docstring", "signature", "is_exported", "is_async", "file_seq", "updated_at"},
						Values: []*structpb.ListValue{
							{Values: []*structpb.Value{
								structpb.NewStringValue("n1"),
								structpb.NewStringValue("function"),
								structpb.NewStringValue("handlePayment"),
								structpb.NewStringValue("payments.handlePayment"),
								structpb.NewStringValue("src/pay.ts"),
								structpb.NewStringValue("typescript"),
								structpb.NewStringValue("1"),
								structpb.NewStringValue("10"),
								structpb.NewStringValue("0"),
								structpb.NewStringValue("1"),
								structpb.NewStringValue("Processes payment requests"),
								structpb.NewStringValue("function handlePayment()"),
								structpb.NewBoolValue(true),
								structpb.NewBoolValue(false),
								structpb.NewStringValue("1"),
								structpb.NewStringValue("1700000000"),
							}},
						},
					}}},
					{Operation: &sppb.Mutation_InsertOrUpdate{InsertOrUpdate: &sppb.Mutation_Write{
						Table:   "edges",
						Columns: []string{"id", "target", "kind", "line_key", "col_key", "source_file_path"},
						Values: []*structpb.ListValue{
							{Values: []*structpb.Value{
								structpb.NewStringValue("n1"),
								structpb.NewStringValue("n2"),
								structpb.NewStringValue("calls"),
								structpb.NewStringValue("5"),
								structpb.NewStringValue("2"),
								structpb.NewStringValue("src/pay.ts"),
							}},
						},
					}}},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("batchwrite: %v", err)
	}
	bwResp, err := bwStream.Recv()
	if err != nil || bwResp.Status.Code != 0 {
		t.Fatalf("batchwrite recv: resp=%v err=%v", bwResp, err)
	}

	params, _ := structpb.NewStruct(map[string]any{"rq": "payment", "sub": "handle"})
	rs, err := sp.ExecuteSql(ctx, &sppb.ExecuteSqlRequest{
		Session: sess.Name,
		Sql: `@{optimizer_version=6}
			SELECT id, name, (SCORE(name_tokens, @rq) * 20 + SCORE(doc_tokens, @rq)) AS score
			FROM nodes
			WHERE (SEARCH(name_tokens, @rq) OR SEARCH(doc_tokens, @rq) OR SEARCH_SUBSTRING(name_prefix_tokens, @sub))
			ORDER BY score DESC LIMIT 10`,
		Params: params,
	})
	if err != nil {
		t.Fatalf("search sql: %v", err)
	}
	if len(rs.Rows) != 1 || rs.Rows[0].Values[0].GetStringValue() != "n1" {
		t.Fatalf("unexpected search result: %v", rs.Rows)
	}

	uParams, _ := structpb.NewStruct(map[string]any{"paths": []any{"src/pay.ts", "src/missing.ts"}})
	uRS, err := sp.ExecuteSql(ctx, &sppb.ExecuteSqlRequest{
		Session: sess.Name,
		Sql:     `SELECT id FROM nodes WHERE file_path IN UNNEST(@paths)`,
		Params:  uParams,
	})
	if err != nil || len(uRS.Rows) != 1 {
		t.Fatalf("unnest sql: rows=%v err=%v", uRS.Rows, err)
	}

	aliasRS, err := sp.ExecuteSql(ctx, &sppb.ExecuteSqlRequest{
		Session: sess.Name,
		Transaction: &sppb.TransactionSelector{
			Selector: &sppb.TransactionSelector_Begin{
				Begin: &sppb.TransactionOptions{
					Mode: &sppb.TransactionOptions_ReadWrite_{ReadWrite: &sppb.TransactionOptions_ReadWrite{}},
				},
			},
		},
		Sql: `SELECT n.id AS n_id, n.is_exported AS n_is_exported, n.is_async AS n_is_async FROM nodes n WHERE n.id = 'n1'`,
	})
	if err != nil {
		t.Fatalf("inline begin alias sql: %v", err)
	}
	if aliasRS.GetMetadata().GetTransaction() == nil || len(aliasRS.GetMetadata().GetTransaction().GetId()) == 0 {
		t.Fatalf("expected inline begin to return transaction id, got %v", aliasRS.GetMetadata().GetTransaction())
	}
	if len(aliasRS.Rows) != 1 {
		t.Fatalf("expected 1 row from alias sql, got %d", len(aliasRS.Rows))
	}
	expVal, isBool := aliasRS.Rows[0].Values[1].Kind.(*structpb.Value_BoolValue)
	if !isBool || !expVal.BoolValue {
		t.Fatalf("expected BoolValue(true) for n_is_exported, got %T (%v)", aliasRS.Rows[0].Values[1].Kind, aliasRS.Rows[0].Values[1])
	}
	asyncVal, isBool := aliasRS.Rows[0].Values[2].Kind.(*structpb.Value_BoolValue)
	if !isBool || asyncVal.BoolValue {
		t.Fatalf("expected BoolValue(false) for n_is_async, got %T (%v)", aliasRS.Rows[0].Values[2].Kind, aliasRS.Rows[0].Values[2])
	}
	if _, err := sp.Rollback(ctx, &sppb.RollbackRequest{
		Session:       sess.Name,
		TransactionId: aliasRS.Metadata.Transaction.Id,
	}); err != nil {
		t.Fatalf("rollback inline tx: %v", err)
	}

	danglingSess, err := sp.CreateSession(ctx, &sppb.CreateSessionRequest{Database: graphDB})
	if err != nil {
		t.Fatalf("create dangling session: %v", err)
	}
	if _, err := sp.BeginTransaction(ctx, &sppb.BeginTransactionRequest{
		Session: danglingSess.Name,
		Options: &sppb.TransactionOptions{Mode: &sppb.TransactionOptions_ReadWrite_{ReadWrite: &sppb.TransactionOptions_ReadWrite{}}},
	}); err != nil {
		t.Fatalf("begin dangling tx: %v", err)
	}
	if _, err := sp.DeleteSession(ctx, &sppb.DeleteSessionRequest{Name: danglingSess.Name}); err != nil {
		t.Fatalf("delete dangling session: %v", err)
	}

	_, err = sp.Commit(ctx, &sppb.CommitRequest{
		Session: sess.Name,
		Transaction: &sppb.CommitRequest_SingleUseTransaction{
			SingleUseTransaction: &sppb.TransactionOptions{Mode: &sppb.TransactionOptions_ReadWrite_{ReadWrite: &sppb.TransactionOptions_ReadWrite{}}},
		},
		Mutations: []*sppb.Mutation{
			{Operation: &sppb.Mutation_Update{Update: &sppb.Mutation_Write{
				Table:   "nodes",
				Columns: []string{"id", "name"},
				Values: []*structpb.ListValue{
					{Values: []*structpb.Value{
						structpb.NewStringValue("missing-id"),
						structpb.NewStringValue("nope"),
					}},
				},
			}}},
		},
	})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("expected NotFound updating missing row, got %v", err)
	}

	tx, err := sp.BeginTransaction(ctx, &sppb.BeginTransactionRequest{
		Session: sess.Name,
		Options: &sppb.TransactionOptions{Mode: &sppb.TransactionOptions_ReadWrite_{ReadWrite: &sppb.TransactionOptions_ReadWrite{}}},
	})
	if err != nil {
		t.Fatalf("begin tx: %v", err)
	}
	if _, err := sp.Commit(ctx, &sppb.CommitRequest{
		Session:     sess.Name,
		Transaction: &sppb.CommitRequest_TransactionId{TransactionId: tx.Id},
		Mutations: []*sppb.Mutation{
			{Operation: &sppb.Mutation_Delete_{Delete: &sppb.Mutation_Delete{
				Table:  "nodes",
				KeySet: &sppb.KeySet{Keys: []*structpb.ListValue{{Values: []*structpb.Value{structpb.NewStringValue("n1")}}}},
			}}},
		},
	}); err != nil {
		t.Fatalf("commit delete: %v", err)
	}
	edgeRS, err := sp.ExecuteSql(ctx, &sppb.ExecuteSqlRequest{
		Session: sess.Name,
		Sql:     `SELECT id FROM edges`,
	})
	if err != nil || len(edgeRS.Rows) != 0 {
		t.Fatalf("expected cascade delete of edges, got rows=%v err=%v", edgeRS.Rows, err)
	}

	if _, err := dbAdmin.AddSplitPoints(ctx, &dbadminpb.AddSplitPointsRequest{Database: graphDB}); err != nil {
		t.Fatalf("add split points: %v", err)
	}
	if _, err := dbAdmin.DropDatabase(ctx, &dbadminpb.DropDatabaseRequest{Database: graphDB}); err != nil {
		t.Fatalf("drop db: %v", err)
	}
}
