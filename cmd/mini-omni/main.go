package main

import (
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"

	"cloud.google.com/go/longrunning/autogen/longrunningpb"
	dbadminpb "cloud.google.com/go/spanner/admin/database/apiv1/databasepb"
	instadminpb "cloud.google.com/go/spanner/admin/instance/apiv1/instancepb"
	sppb "cloud.google.com/go/spanner/apiv1/spannerpb"
	"github.com/d0nj/mini-omni/internal/server"
	"github.com/d0nj/mini-omni/internal/store"
	"google.golang.org/grpc"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

func main() {
	listen := flag.String("listen", "127.0.0.1:15000", "gRPC listen address")
	dataDir := flag.String("data-dir", "./data", "directory for persistent SQLite databases")
	flag.Parse()

	mgr, err := store.NewManager(*dataDir)
	if err != nil {
		log.Fatalf("init store: %v", err)
	}
	defer func() { _ = mgr.Close() }()

	lis, err := net.Listen("tcp", *listen)
	if err != nil {
		log.Fatalf("listen %s: %v", *listen, err)
	}

	grpcServer := grpc.NewServer(
		grpc.MaxRecvMsgSize(64<<20),
		grpc.MaxSendMsgSize(64<<20),
	)
	healthpb.RegisterHealthServer(grpcServer, &server.HealthServer{})
	instadminpb.RegisterInstanceAdminServer(grpcServer, &server.InstanceAdminServer{})
	dbadminpb.RegisterDatabaseAdminServer(grpcServer, server.NewDatabaseAdminServer(mgr))
	longrunningpb.RegisterOperationsServer(grpcServer, &server.OperationsServer{})
	sppb.RegisterSpannerServer(grpcServer, server.NewSpannerServer(mgr))

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		grpcServer.GracefulStop()
	}()

	log.Printf("mini-omni listening on %s (data-dir=%s)", *listen, *dataDir)
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("serve: %v", err)
	}
}
