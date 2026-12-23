package server

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"cloud.google.com/go/longrunning/autogen/longrunningpb"
	dbadminpb "cloud.google.com/go/spanner/admin/database/apiv1/databasepb"
	instadminpb "cloud.google.com/go/spanner/admin/instance/apiv1/instancepb"
	"github.com/d0nj/mini-omni/internal/store"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var reCreateDBName = regexp.MustCompile(`(?i)CREATE\s+DATABASE\s+` + "`?" + `([A-Za-z0-9_-]+)` + "`?")

type InstanceAdminServer struct {
	instadminpb.UnimplementedInstanceAdminServer
}

func (s *InstanceAdminServer) GetInstance(_ context.Context, req *instadminpb.GetInstanceRequest) (*instadminpb.Instance, error) {
	name := req.GetName()
	if name == "" {
		name = "projects/default/instances/default"
	}
	return &instadminpb.Instance{
		Name:        name,
		DisplayName: "mini-omni",
		Config:      "projects/default/instanceConfigs/local",
		State:       instadminpb.Instance_READY,
		NodeCount:   1,
	}, nil
}

func (s *InstanceAdminServer) ListInstances(_ context.Context, req *instadminpb.ListInstancesRequest) (*instadminpb.ListInstancesResponse, error) {
	parent := req.GetParent()
	if parent == "" {
		parent = "projects/default"
	}
	return &instadminpb.ListInstancesResponse{
		Instances: []*instadminpb.Instance{{
			Name:        parent + "/instances/default",
			DisplayName: "mini-omni",
			Config:      parent + "/instanceConfigs/local",
			State:       instadminpb.Instance_READY,
			NodeCount:   1,
		}},
	}, nil
}

type DatabaseAdminServer struct {
	dbadminpb.UnimplementedDatabaseAdminServer
	mgr *store.Manager
}

func NewDatabaseAdminServer(mgr *store.Manager) *DatabaseAdminServer {
	return &DatabaseAdminServer{mgr: mgr}
}

func doneOp(name string, msg *anypb.Any, meta *anypb.Any) *longrunningpb.Operation {
	return &longrunningpb.Operation{
		Name:     name,
		Done:     true,
		Metadata: meta,
		Result:   &longrunningpb.Operation_Response{Response: msg},
	}
}

func (s *DatabaseAdminServer) CreateDatabase(ctx context.Context, req *dbadminpb.CreateDatabaseRequest) (*longrunningpb.Operation, error) {
	m := reCreateDBName.FindStringSubmatch(req.GetCreateStatement())
	if m == nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid create_statement: %q", req.GetCreateStatement())
	}
	dbID := m[1]
	fullName := strings.TrimSuffix(req.GetParent(), "/") + "/databases/" + dbID

	_, err := s.mgr.CreateDatabase(ctx, fullName, req.GetExtraStatements())
	if errors.Is(err, store.ErrDatabaseExists) {
		return nil, status.Errorf(codes.AlreadyExists, "database already exists: %s", fullName)
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "create database %s: %v", fullName, err)
	}

	dbResp := &dbadminpb.Database{
		Name:            fullName,
		State:           dbadminpb.Database_READY,
		CreateTime:      timestamppb.New(time.Now().UTC()),
		DatabaseDialect: dbadminpb.DatabaseDialect_GOOGLE_STANDARD_SQL,
	}
	respAny, _ := anypb.New(dbResp)
	metaAny, _ := anypb.New(&dbadminpb.CreateDatabaseMetadata{Database: fullName})
	return doneOp(fullName+"/operations/create-"+fmt.Sprint(time.Now().UnixNano()), respAny, metaAny), nil
}

func (s *DatabaseAdminServer) GetDatabase(_ context.Context, req *dbadminpb.GetDatabaseRequest) (*dbadminpb.Database, error) {
	db, err := s.mgr.GetDatabase(req.GetName())
	if errors.Is(err, store.ErrDatabaseNotFound) {
		return nil, status.Errorf(codes.NotFound, "database not found: %s", req.GetName())
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "%v", err)
	}
	return &dbadminpb.Database{
		Name:            db.Name,
		State:           dbadminpb.Database_READY,
		DatabaseDialect: dbadminpb.DatabaseDialect_GOOGLE_STANDARD_SQL,
	}, nil
}

func (s *DatabaseAdminServer) ListDatabases(_ context.Context, req *dbadminpb.ListDatabasesRequest) (*dbadminpb.ListDatabasesResponse, error) {
	dbs := s.mgr.ListDatabases(req.GetParent())
	out := make([]*dbadminpb.Database, 0, len(dbs))
	for _, db := range dbs {
		out = append(out, &dbadminpb.Database{
			Name:            db.Name,
			State:           dbadminpb.Database_READY,
			DatabaseDialect: dbadminpb.DatabaseDialect_GOOGLE_STANDARD_SQL,
		})
	}
	return &dbadminpb.ListDatabasesResponse{Databases: out}, nil
}

func (s *DatabaseAdminServer) DropDatabase(_ context.Context, req *dbadminpb.DropDatabaseRequest) (*emptypb.Empty, error) {
	if err := s.mgr.DropDatabase(req.GetDatabase()); err != nil {
		return nil, status.Errorf(codes.Internal, "%v", err)
	}
	return &emptypb.Empty{}, nil
}

func (s *DatabaseAdminServer) UpdateDatabaseDdl(ctx context.Context, req *dbadminpb.UpdateDatabaseDdlRequest) (*longrunningpb.Operation, error) {
	db, err := s.mgr.GetDatabase(req.GetDatabase())
	if errors.Is(err, store.ErrDatabaseNotFound) {
		return nil, status.Errorf(codes.NotFound, "database not found: %s", req.GetDatabase())
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "%v", err)
	}
	if err := db.ApplyDDL(ctx, req.GetStatements()); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%v", err)
	}
	emptyAny, _ := anypb.New(&emptypb.Empty{})
	metaAny, _ := anypb.New(&dbadminpb.UpdateDatabaseDdlMetadata{
		Database:   db.Name,
		Statements: req.GetStatements(),
	})
	return doneOp(db.Name+"/operations/ddl-"+fmt.Sprint(time.Now().UnixNano()), emptyAny, metaAny), nil
}

func (s *DatabaseAdminServer) AddSplitPoints(_ context.Context, _ *dbadminpb.AddSplitPointsRequest) (*dbadminpb.AddSplitPointsResponse, error) {
	return &dbadminpb.AddSplitPointsResponse{}, nil
}

type OperationsServer struct {
	longrunningpb.UnimplementedOperationsServer
}

func (s *OperationsServer) GetOperation(_ context.Context, req *longrunningpb.GetOperationRequest) (*longrunningpb.Operation, error) {
	emptyAny, _ := anypb.New(&emptypb.Empty{})
	return doneOp(req.GetName(), emptyAny, nil), nil
}
