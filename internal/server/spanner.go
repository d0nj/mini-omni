package server

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	sppb "cloud.google.com/go/spanner/apiv1/spannerpb"
	"github.com/d0nj/mini-omni/internal/codec"
	"github.com/d0nj/mini-omni/internal/store"
	"github.com/google/uuid"
	rpcstatus "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type sessionInfo struct {
	name        string
	database    string
	multiplexed bool
	createdAt   time.Time
}

type txInfo struct {
	id        []byte
	session   string
	database  string
	readWrite bool
	tx        *sql.Tx
}

type SpannerServer struct {
	sppb.UnimplementedSpannerServer
	mgr *store.Manager

	mu       sync.RWMutex
	sessions map[string]*sessionInfo
	txs      map[string]*txInfo
}

func NewSpannerServer(mgr *store.Manager) *SpannerServer {
	return &SpannerServer{
		mgr:      mgr,
		sessions: make(map[string]*sessionInfo),
		txs:      make(map[string]*txInfo),
	}
}

func (s *SpannerServer) CreateSession(_ context.Context, req *sppb.CreateSessionRequest) (*sppb.Session, error) {
	if _, err := s.mgr.GetDatabase(req.GetDatabase()); errors.Is(err, store.ErrDatabaseNotFound) {
		return nil, status.Errorf(codes.NotFound, "database not found: %s", req.GetDatabase())
	}
	id := uuid.NewString()
	name := strings.TrimSuffix(req.GetDatabase(), "/") + "/sessions/" + id
	info := &sessionInfo{
		name:        name,
		database:    req.GetDatabase(),
		multiplexed: req.GetSession().GetMultiplexed(),
		createdAt:   time.Now().UTC(),
	}
	s.mu.Lock()
	s.sessions[name] = info
	s.mu.Unlock()
	return &sppb.Session{
		Name:        info.name,
		CreateTime:  timestamppb.New(info.createdAt),
		Multiplexed: info.multiplexed,
	}, nil
}

func (s *SpannerServer) BatchCreateSessions(ctx context.Context, req *sppb.BatchCreateSessionsRequest) (*sppb.BatchCreateSessionsResponse, error) {
	count := req.GetSessionCount()
	if count <= 0 {
		count = 1
	}
	out := make([]*sppb.Session, 0, count)
	for range count {
		sess, err := s.CreateSession(ctx, &sppb.CreateSessionRequest{
			Database: req.GetDatabase(),
			Session:  req.GetSessionTemplate(),
		})
		if err != nil {
			return nil, err
		}
		out = append(out, sess)
	}
	return &sppb.BatchCreateSessionsResponse{Session: out}, nil
}

func (s *SpannerServer) GetSession(_ context.Context, req *sppb.GetSessionRequest) (*sppb.Session, error) {
	s.mu.RLock()
	info, ok := s.sessions[req.GetName()]
	s.mu.RUnlock()
	if !ok {
		return nil, status.Errorf(codes.NotFound, "session not found: %s", req.GetName())
	}
	return &sppb.Session{
		Name:        info.name,
		CreateTime:  timestamppb.New(info.createdAt),
		Multiplexed: info.multiplexed,
	}, nil
}

func (s *SpannerServer) ListSessions(_ context.Context, req *sppb.ListSessionsRequest) (*sppb.ListSessionsResponse, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []*sppb.Session
	for _, info := range s.sessions {
		if req.GetDatabase() == "" || info.database == req.GetDatabase() {
			out = append(out, &sppb.Session{
				Name:        info.name,
				CreateTime:  timestamppb.New(info.createdAt),
				Multiplexed: info.multiplexed,
			})
		}
	}
	return &sppb.ListSessionsResponse{Sessions: out}, nil
}

func (s *SpannerServer) DeleteSession(_ context.Context, req *sppb.DeleteSessionRequest) (*emptypb.Empty, error) {
	sessionName := req.GetName()
	var toRollback []*sql.Tx
	s.mu.Lock()
	delete(s.sessions, sessionName)
	for id, ti := range s.txs {
		if ti.session == sessionName {
			delete(s.txs, id)
			if ti.tx != nil {
				toRollback = append(toRollback, ti.tx)
			}
		}
	}
	s.mu.Unlock()
	for _, tx := range toRollback {
		_ = tx.Rollback()
	}
	return &emptypb.Empty{}, nil
}

func (s *SpannerServer) sessionDB(sessionName string) (*store.Database, error) {
	s.mu.RLock()
	info, ok := s.sessions[sessionName]
	s.mu.RUnlock()
	if !ok {
		return nil, status.Errorf(codes.NotFound, "session not found: %s", sessionName)
	}
	db, err := s.mgr.GetDatabase(info.database)
	if errors.Is(err, store.ErrDatabaseNotFound) {
		return nil, status.Errorf(codes.NotFound, "database not found: %s", info.database)
	}
	return db, err
}

func (s *SpannerServer) beginTx(session string, db *store.Database, opts *sppb.TransactionOptions) (*txInfo, error) {
	readWrite := opts.GetReadWrite() != nil
	id := []byte(uuid.NewString())
	ti := &txInfo{
		id:        id,
		session:   session,
		database:  db.Name,
		readWrite: readWrite,
	}
	if readWrite {
		tx, err := db.SQL.BeginTx(context.Background(), nil)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "begin tx: %v", err)
		}
		ti.tx = tx
	}
	s.mu.Lock()
	s.txs[string(id)] = ti
	s.mu.Unlock()
	return ti, nil
}

func (s *SpannerServer) BeginTransaction(ctx context.Context, req *sppb.BeginTransactionRequest) (*sppb.Transaction, error) {
	db, err := s.sessionDB(req.GetSession())
	if err != nil {
		return nil, err
	}
	ti, err := s.beginTx(req.GetSession(), db, req.GetOptions())
	if err != nil {
		return nil, err
	}
	return &sppb.Transaction{Id: ti.id}, nil
}

func (s *SpannerServer) Commit(ctx context.Context, req *sppb.CommitRequest) (*sppb.CommitResponse, error) {
	db, err := s.sessionDB(req.GetSession())
	if err != nil {
		return nil, err
	}

	var tx *sql.Tx
	var txID string
	if rawID := req.GetTransactionId(); len(rawID) > 0 {
		txID = string(rawID)
		s.mu.Lock()
		ti, ok := s.txs[txID]
		if ok {
			delete(s.txs, txID)
			tx = ti.tx
		}
		s.mu.Unlock()
		if !ok {
			return nil, status.Errorf(codes.NotFound, "transaction not found")
		}
	}

	if tx == nil {
		tx, err = db.SQL.BeginTx(ctx, nil)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "begin commit tx: %v", err)
		}
	}

	if err := applyMutations(ctx, db, tx, req.GetMutations()); err != nil {
		_ = tx.Rollback()
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		_ = tx.Rollback()
		return nil, status.Errorf(codes.Internal, "commit: %v", err)
	}
	return &sppb.CommitResponse{
		CommitTimestamp: timestamppb.New(time.Now().UTC()),
	}, nil
}

func (s *SpannerServer) Rollback(_ context.Context, req *sppb.RollbackRequest) (*emptypb.Empty, error) {
	txID := string(req.GetTransactionId())
	s.mu.Lock()
	ti, ok := s.txs[txID]
	if ok {
		delete(s.txs, txID)
	}
	s.mu.Unlock()
	if ok && ti.tx != nil {
		_ = ti.tx.Rollback()
	}
	return &emptypb.Empty{}, nil
}

func (s *SpannerServer) ExecuteSql(ctx context.Context, req *sppb.ExecuteSqlRequest) (*sppb.ResultSet, error) {
	db, tx, begunTxID, err := s.resolveExecutor(req.GetSession(), req.GetTransaction())
	if err != nil {
		return nil, err
	}
	params, err := decodeParams(req.GetParams(), req.GetParamTypes())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "decode params: %v", err)
	}
	sqlText, args := store.TranslateQuery(req.GetSql(), params)

	if isMutationSQL(sqlText) {
		var res sql.Result
		if tx != nil {
			res, err = tx.ExecContext(ctx, sqlText, args...)
		} else {
			res, err = db.SQL.ExecContext(ctx, sqlText, args...)
		}
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "exec sql (%s): %v", sqlText, err)
		}
		affected, _ := res.RowsAffected()
		meta := &sppb.ResultSetMetadata{RowType: &sppb.StructType{}}
		if len(begunTxID) > 0 {
			meta.Transaction = &sppb.Transaction{Id: begunTxID}
		}
		return &sppb.ResultSet{
			Metadata: meta,
			Stats:    &sppb.ResultSetStats{RowCount: &sppb.ResultSetStats_RowCountExact{RowCountExact: affected}},
		}, nil
	}

	var rows *sql.Rows
	if tx != nil {
		rows, err = tx.QueryContext(ctx, sqlText, args...)
	} else {
		rows, err = db.ReadSQL.QueryContext(ctx, sqlText, args...)
	}
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "query sql (%s): %v", sqlText, err)
	}
	defer rows.Close()

	rs, err := scanResultSet(db, rows, req.GetSql())
	if err != nil {
		return nil, err
	}
	if len(begunTxID) > 0 {
		rs.Metadata.Transaction = &sppb.Transaction{Id: begunTxID}
	}
	return rs, nil
}

func (s *SpannerServer) ExecuteStreamingSql(req *sppb.ExecuteSqlRequest, stream sppb.Spanner_ExecuteStreamingSqlServer) error {
	rs, err := s.ExecuteSql(stream.Context(), req)
	if err != nil {
		return err
	}
	const chunkSize = 256
	if len(rs.Rows) == 0 {
		return stream.Send(&sppb.PartialResultSet{
			Metadata: rs.Metadata,
			Stats:    rs.Stats,
		})
	}
	for i := 0; i < len(rs.Rows); i += chunkSize {
		end := i + chunkSize
		if end > len(rs.Rows) {
			end = len(rs.Rows)
		}
		var vals []*structpb.Value
		for _, r := range rs.Rows[i:end] {
			vals = append(vals, r.Values...)
		}
		prs := &sppb.PartialResultSet{Values: vals}
		if i == 0 {
			prs.Metadata = rs.Metadata
		}
		if end == len(rs.Rows) {
			prs.Stats = rs.Stats
		}
		if err := stream.Send(prs); err != nil {
			return err
		}
	}
	return nil
}

func (s *SpannerServer) BatchWrite(req *sppb.BatchWriteRequest, stream sppb.Spanner_BatchWriteServer) error {
	db, err := s.sessionDB(req.GetSession())
	if err != nil {
		return err
	}
	ctx := stream.Context()
	for i, group := range req.GetMutationGroups() {
		tx, err := db.SQL.BeginTx(ctx, nil)
		if err != nil {
			code := sqliteStatusCode(err, codes.Internal)
			return stream.Send(&sppb.BatchWriteResponse{
				Indexes: []int32{int32(i)},
				Status:  &rpcstatus.Status{Code: int32(code), Message: err.Error()},
			})
		}
		if err := applyMutations(ctx, db, tx, group.GetMutations()); err != nil {
			_ = tx.Rollback()
			code := codes.InvalidArgument
			msg := err.Error()
			if st, ok := status.FromError(err); ok {
				if st.Code() != codes.Unknown && st.Code() != codes.Internal {
					code = st.Code()
				} else {
					code = sqliteStatusCode(err, code)
				}
				msg = st.Message()
			} else if strings.Contains(msg, "UNIQUE constraint failed") {
				code = codes.AlreadyExists
			} else {
				code = sqliteStatusCode(err, code)
			}
			if sendErr := stream.Send(&sppb.BatchWriteResponse{
				Indexes: []int32{int32(i)},
				Status:  &rpcstatus.Status{Code: int32(code), Message: msg},
			}); sendErr != nil {
				return sendErr
			}
			continue
		}
		if err := tx.Commit(); err != nil {
			_ = tx.Rollback()
			code := sqliteStatusCode(err, codes.Internal)
			if strings.Contains(err.Error(), "UNIQUE constraint failed") {
				code = codes.AlreadyExists
			} else if strings.Contains(err.Error(), "constraint failed") {
				code = codes.InvalidArgument
			}
			if sendErr := stream.Send(&sppb.BatchWriteResponse{
				Indexes: []int32{int32(i)},
				Status:  &rpcstatus.Status{Code: int32(code), Message: err.Error()},
			}); sendErr != nil {
				return sendErr
			}
			continue
		}
		if sendErr := stream.Send(&sppb.BatchWriteResponse{
			Indexes:         []int32{int32(i)},
			Status:          &rpcstatus.Status{Code: int32(codes.OK)},
			CommitTimestamp: timestamppb.New(time.Now().UTC()),
		}); sendErr != nil {
			return sendErr
		}
	}
	return nil
}

func (s *SpannerServer) resolveExecutor(session string, sel *sppb.TransactionSelector) (*store.Database, *sql.Tx, []byte, error) {
	db, err := s.sessionDB(session)
	if err != nil {
		return nil, nil, nil, err
	}
	if sel == nil {
		return db, nil, nil, nil
	}
	if id := sel.GetId(); len(id) > 0 {
		s.mu.RLock()
		ti, ok := s.txs[string(id)]
		s.mu.RUnlock()
		if ok && ti.tx != nil {
			return db, ti.tx, nil, nil
		}
		return db, nil, nil, nil
	}
	if begin := sel.GetBegin(); begin != nil {
		ti, err := s.beginTx(session, db, begin)
		if err != nil {
			return nil, nil, nil, err
		}
		return db, ti.tx, ti.id, nil
	}
	return db, nil, nil, nil
}

func decodeParams(params *structpb.Struct, types map[string]*sppb.Type) (map[string]any, error) {
	out := make(map[string]any)
	if params == nil {
		return out, nil
	}
	for k, v := range params.Fields {
		dv, err := codec.DecodeProtoValue(v, types[k])
		if err != nil {
			return nil, fmt.Errorf("param %s: %w", k, err)
		}
		out[k] = dv
	}
	return out, nil
}

func isMutationSQL(sqlText string) bool {
	u := strings.ToUpper(strings.TrimSpace(sqlText))
	return strings.HasPrefix(u, "INSERT ") ||
		strings.HasPrefix(u, "UPDATE ") ||
		strings.HasPrefix(u, "DELETE ")
}

func inferTableFromSQL(sqlText string) string {
	u := strings.ToUpper(sqlText)
	idx := strings.Index(u, " FROM ")
	if idx == -1 {
		return ""
	}
	fields := strings.Fields(sqlText[idx+6:])
	if len(fields) == 0 {
		return ""
	}
	return strings.Trim(fields[0], ",;()")
}

func inferTableAliases(sqlText string) map[string]string {
	aliases := make(map[string]string)
	tokens := strings.Fields(sqlText)
	for i := 0; i < len(tokens)-1; i++ {
		kw := strings.ToUpper(strings.Trim(tokens[i], "();,"))
		if kw != "FROM" && kw != "JOIN" {
			continue
		}
		tbl := strings.Trim(tokens[i+1], ",;()")
		if tbl == "" || strings.HasPrefix(tbl, "(") {
			continue
		}
		aliases[strings.ToLower(tbl)] = tbl
		if i+2 >= len(tokens) {
			continue
		}
		next := strings.Trim(tokens[i+2], ",;()")
		if strings.EqualFold(next, "AS") && i+3 < len(tokens) {
			alias := strings.Trim(tokens[i+3], ",;()")
			if alias != "" {
				aliases[strings.ToLower(alias)] = tbl
			}
			continue
		}
		upperNext := strings.ToUpper(next)
		if next != "" && !isSQLClauseKeyword(upperNext) {
			aliases[strings.ToLower(next)] = tbl
		}
	}
	return aliases
}

func isSQLClauseKeyword(u string) bool {
	switch u {
	case "ON", "WHERE", "JOIN", "INNER", "LEFT", "RIGHT", "FULL", "CROSS", "OUTER", "GROUP", "ORDER", "LIMIT", "OFFSET", "UNION", "HAVING", "SET", "VALUES":
		return true
	}
	return false
}

type colRef struct {
	table string
	col   string
}

func parseSelectAliases(sqlText string, tableAliases map[string]string) map[string]colRef {
	out := make(map[string]colRef)
	u := strings.ToUpper(sqlText)
	selIdx := strings.Index(u, "SELECT ")
	if selIdx == -1 {
		return out
	}
	fromIdx := findTopLevelFrom(u, selIdx+7)
	if fromIdx == -1 {
		return out
	}
	proj := sqlText[selIdx+7 : fromIdx]
	for _, item := range splitTopLevelCommas(proj) {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		parts := strings.Fields(item)
		if len(parts) >= 3 && strings.EqualFold(parts[len(parts)-2], "AS") {
			alias := strings.ToLower(strings.Trim(parts[len(parts)-1], "`\""))
			expr := strings.TrimSpace(strings.Join(parts[:len(parts)-2], " "))
			if strings.EqualFold(parts[0], "DISTINCT") && len(parts) >= 4 {
				expr = strings.TrimSpace(strings.Join(parts[1:len(parts)-2], " "))
			}
			if ref, ok := parseColumnRef(expr, tableAliases); ok {
				out[alias] = ref
			}
		} else if len(parts) == 1 {
			if ref, ok := parseColumnRef(parts[0], tableAliases); ok {
				out[strings.ToLower(ref.col)] = ref
			}
		}
	}
	return out
}

func findTopLevelFrom(upperSQL string, start int) int {
	depth := 0
	for i := start; i < len(upperSQL); i++ {
		switch upperSQL[i] {
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		}
		if depth == 0 && strings.HasPrefix(upperSQL[i:], " FROM ") {
			return i
		}
	}
	return -1
}

func splitTopLevelCommas(s string) []string {
	var parts []string
	depth := 0
	start := 0
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		case ',':
			if depth == 0 {
				parts = append(parts, s[start:i])
				start = i + 1
			}
		}
	}
	parts = append(parts, s[start:])
	return parts
}

func parseColumnRef(expr string, tableAliases map[string]string) (colRef, bool) {
	expr = strings.Trim(expr, "`\" ")
	if strings.ContainsAny(expr, "()+-*/ ") {
		return colRef{}, false
	}
	if dot := strings.LastIndexByte(expr, '.'); dot != -1 {
		prefix := strings.ToLower(strings.Trim(expr[:dot], "`\""))
		col := strings.Trim(expr[dot+1:], "`\"")
		if col == "" || col == "*" {
			return colRef{}, false
		}
		if tbl, ok := tableAliases[prefix]; ok {
			return colRef{table: tbl, col: col}, true
		}
		return colRef{col: col}, true
	}
	if expr == "" || expr == "*" {
		return colRef{}, false
	}
	return colRef{col: expr}, true
}

func scanResultSet(db *store.Database, rows *sql.Rows, origSQL string) (*sppb.ResultSet, error) {
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	tableName := inferTableFromSQL(origSQL)
	tableAliases := inferTableAliases(origSQL)
	selectAliases := parseSelectAliases(origSQL, tableAliases)
	colTypes := make([]codec.ColumnType, len(cols))
	fields := make([]*sppb.StructType_Field, len(cols))
	known := make([]bool, len(cols))
	for i, c := range cols {
		if ref, ok := selectAliases[strings.ToLower(c)]; ok {
			if ct, ok := db.ColumnType(ref.table, ref.col); ok {
				colTypes[i] = ct
				known[i] = true
			} else if ct, ok := db.ColumnType("", ref.col); ok {
				colTypes[i] = ct
				known[i] = true
			}
		} else if ct, ok := db.ColumnType(tableName, c); ok {
			colTypes[i] = ct
			known[i] = true
		} else if ct, ok := db.ColumnType("", c); ok {
			colTypes[i] = ct
			known[i] = true
		}
		if !known[i] {
			colTypes[i] = codec.ColumnType{Code: sppb.TypeCode_STRING}
		}
		fields[i] = &sppb.StructType_Field{
			Name: c,
			Type: colTypes[i].ToProto(),
		}
	}

	var resultRows []*structpb.ListValue
	scanArgs := make([]any, len(cols))
	rawVals := make([]any, len(cols))
	for i := range rawVals {
		scanArgs[i] = &rawVals[i]
	}

	for rows.Next() {
		if err := rows.Scan(scanArgs...); err != nil {
			return nil, err
		}
		rowVals := make([]*structpb.Value, len(cols))
		for i, v := range rawVals {
			if !known[i] && v != nil {
				colTypes[i] = codec.InferColumnType(v)
				fields[i].Type = colTypes[i].ToProto()
				known[i] = true
			}
			rowVals[i] = codec.EncodeSQLiteValue(v, colTypes[i])
		}
		resultRows = append(resultRows, &structpb.ListValue{Values: rowVals})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return &sppb.ResultSet{
		Metadata: &sppb.ResultSetMetadata{
			RowType: &sppb.StructType{Fields: fields},
		},
		Rows: resultRows,
	}, nil
}

func applyMutations(ctx context.Context, db *store.Database, tx *sql.Tx, mutations []*sppb.Mutation) error {
	for _, mut := range mutations {
		switch op := mut.GetOperation().(type) {
		case *sppb.Mutation_Insert:
			if err := applyWrite(ctx, db, tx, op.Insert, "INSERT"); err != nil {
				return err
			}
		case *sppb.Mutation_InsertOrUpdate:
			if err := applyWrite(ctx, db, tx, op.InsertOrUpdate, "UPSERT"); err != nil {
				return err
			}
		case *sppb.Mutation_Replace:
			if err := applyWrite(ctx, db, tx, op.Replace, "REPLACE"); err != nil {
				return err
			}
		case *sppb.Mutation_Update:
			if err := applyWrite(ctx, db, tx, op.Update, "UPDATE"); err != nil {
				return err
			}
		case *sppb.Mutation_Delete_:
			if err := applyDelete(ctx, db, tx, op.Delete); err != nil {
				return err
			}
		}
	}
	return nil
}

func applyWrite(ctx context.Context, db *store.Database, tx *sql.Tx, w *sppb.Mutation_Write, mode string) error {
	table := w.GetTable()
	cols := w.GetColumns()
	tm, hasMeta := db.Table(table)
	if len(cols) == 0 || len(w.GetValues()) == 0 {
		return nil
	}

	colTypes := make([]*sppb.Type, len(cols))
	if hasMeta {
		for i, c := range cols {
			for _, cm := range tm.Columns {
				if strings.EqualFold(cm.Name, c) {
					colTypes[i] = cm.Type.ToProto()
					break
				}
			}
		}
	}

	placeholders := make([]string, len(cols))
	for i := range placeholders {
		placeholders[i] = "?"
	}

	var stmtSQL string
	switch mode {
	case "INSERT":
		stmtSQL = fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s)", table, strings.Join(cols, ", "), strings.Join(placeholders, ", "))
	case "REPLACE":
		stmtSQL = fmt.Sprintf("INSERT OR REPLACE INTO %s (%s) VALUES (%s)", table, strings.Join(cols, ", "), strings.Join(placeholders, ", "))
	case "UPSERT":
		if hasMeta && len(tm.PK) > 0 {
			var sets []string
			for _, c := range cols {
				if !containsFold(tm.PK, c) {
					sets = append(sets, fmt.Sprintf("%s = excluded.%s", c, c))
				}
			}
			if len(sets) > 0 {
				stmtSQL = fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s) ON CONFLICT(%s) DO UPDATE SET %s",
					table, strings.Join(cols, ", "), strings.Join(placeholders, ", "),
					strings.Join(tm.PK, ", "), strings.Join(sets, ", "))
			} else {
				stmtSQL = fmt.Sprintf("INSERT OR IGNORE INTO %s (%s) VALUES (%s)",
					table, strings.Join(cols, ", "), strings.Join(placeholders, ", "))
			}
		} else {
			stmtSQL = fmt.Sprintf("INSERT OR REPLACE INTO %s (%s) VALUES (%s)", table, strings.Join(cols, ", "), strings.Join(placeholders, ", "))
		}
	case "UPDATE":
		if !hasMeta || len(tm.PK) == 0 {
			return status.Errorf(codes.InvalidArgument, "cannot UPDATE unknown table %s", table)
		}
		var sets []string
		var wheres []string
		for _, c := range cols {
			if containsFold(tm.PK, c) {
				wheres = append(wheres, fmt.Sprintf("%s = ?", c))
			} else {
				sets = append(sets, fmt.Sprintf("%s = ?", c))
			}
		}
		if len(sets) == 0 || len(wheres) == 0 {
			return nil
		}
		stmtSQL = fmt.Sprintf("UPDATE %s SET %s WHERE %s", table, strings.Join(sets, ", "), strings.Join(wheres, " AND "))
	}

	stmt, err := tx.PrepareContext(ctx, stmtSQL)
	if err != nil {
		return status.Errorf(codes.InvalidArgument, "prepare %s (%s): %v", mode, stmtSQL, err)
	}
	defer stmt.Close()

	isUpdate := mode == "UPDATE"
	var isPK []bool
	if isUpdate {
		isPK = make([]bool, len(cols))
		for i, c := range cols {
			isPK[i] = containsFold(tm.PK, c)
		}
	}
	vals := make([]any, len(cols))
	var ordered []any
	var whereVals []any
	if isUpdate {
		ordered = make([]any, 0, len(cols))
		whereVals = make([]any, 0, len(tm.PK))
	}

	for _, row := range w.GetValues() {
		for i := range cols {
			var pv *structpb.Value
			if i < len(row.Values) {
				pv = row.Values[i]
			}
			dv, err := codec.DecodeProtoValue(pv, colTypes[i])
			if err != nil {
				return status.Errorf(codes.InvalidArgument, "decode %s.%s: %v", table, cols[i], err)
			}
			vals[i] = dv
		}
		execArgs := vals
		if isUpdate {
			ordered = ordered[:0]
			whereVals = whereVals[:0]
			for i := range cols {
				if isPK[i] {
					whereVals = append(whereVals, vals[i])
				} else {
					ordered = append(ordered, vals[i])
				}
			}
			execArgs = append(ordered, whereVals...)
		}
		res, err := stmt.ExecContext(ctx, execArgs...)
		if err != nil {
			if strings.Contains(err.Error(), "UNIQUE constraint failed") && mode == "INSERT" {
				return status.Errorf(codes.AlreadyExists, "%v", err)
			}
			if strings.Contains(err.Error(), "constraint failed") {
				return status.Errorf(codes.InvalidArgument, "exec %s on %s: %v", mode, table, err)
			}
			code := sqliteStatusCode(err, codes.Internal)
			return status.Errorf(code, "exec %s on %s: %v", mode, table, err)
		}
		if isUpdate {
			affected, err := res.RowsAffected()
			if err == nil && affected == 0 {
				return status.Errorf(codes.NotFound, "row not found in %s", table)
			}
		}
	}
	return nil
}

func sqliteStatusCode(err error, fallback codes.Code) codes.Code {
	if errors.Is(err, context.DeadlineExceeded) {
		return codes.DeadlineExceeded
	}
	msg := err.Error()
	if strings.Contains(msg, "SQLITE_BUSY") || strings.Contains(msg, "database is locked") {
		return codes.Aborted
	}
	return fallback
}

func applyDelete(ctx context.Context, db *store.Database, tx *sql.Tx, del *sppb.Mutation_Delete) error {
	table := del.GetTable()
	ks := del.GetKeySet()
	if ks == nil {
		return nil
	}
	if ks.GetAll() {
		_, err := tx.ExecContext(ctx, fmt.Sprintf("DELETE FROM %s", table))
		return err
	}
	tm, hasMeta := db.Table(table)
	if !hasMeta || len(tm.PK) == 0 {
		return nil
	}
	pkTypes := make([]codec.ColumnType, len(tm.PK))
	for i, pk := range tm.PK {
		if ct, ok := db.ColumnType(table, pk); ok {
			pkTypes[i] = ct
		}
	}
	wheres := make([]string, len(tm.PK))
	for i, pk := range tm.PK {
		wheres[i] = fmt.Sprintf("%s = ?", pk)
	}
	delSQL := fmt.Sprintf("DELETE FROM %s WHERE %s", table, strings.Join(wheres, " AND "))
	stmt, err := tx.PrepareContext(ctx, delSQL)
	if err != nil {
		return err
	}
	defer stmt.Close()
	for _, k := range ks.GetKeys() {
		args, err := codec.DecodeKeyValues(k, pkTypes)
		if err != nil {
			return err
		}
		if len(args) != len(tm.PK) {
			continue
		}
		if _, err := stmt.ExecContext(ctx, args...); err != nil {
			return err
		}
	}
	return nil
}

func containsFold(list []string, target string) bool {
	for _, s := range list {
		if strings.EqualFold(s, target) {
			return true
		}
	}
	return false
}
