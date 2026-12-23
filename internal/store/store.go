package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/d0nj/mini-omni/internal/codec"
	_ "modernc.org/sqlite"
)

var (
	ErrDatabaseNotFound = errors.New("database not found")
	ErrDatabaseExists   = errors.New("database already exists")
)

type Database struct {
	Name    string
	Path    string
	SQL     *sql.DB
	ReadSQL *sql.DB
	mu      sync.RWMutex
	tables  map[string]*TableMeta
}

func (d *Database) Close() error {
	var firstErr error
	if d.ReadSQL != nil {
		if err := d.ReadSQL.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if d.SQL != nil {
		if err := d.SQL.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

type Manager struct {
	dataDir string
	mu      sync.RWMutex
	dbs     map[string]*Database
}

func NewManager(dataDir string) (*Manager, error) {
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return nil, err
	}
	m := &Manager{
		dataDir: dataDir,
		dbs:     make(map[string]*Database),
	}
	entries, err := os.ReadDir(dataDir)
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".db") {
			continue
		}
		resourceName := fileToResourceName(strings.TrimSuffix(e.Name(), ".db"))
		if resourceName == "" {
			continue
		}
		db, err := m.openExisting(resourceName, filepath.Join(dataDir, e.Name()))
		if err != nil {
			log.Printf("mini-omni: failed to open existing database %s: %v", resourceName, err)
			continue
		}
		m.dbs[resourceName] = db
	}
	return m, nil
}

func (m *Manager) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	var firstErr error
	for k, db := range m.dbs {
		if err := db.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		delete(m.dbs, k)
	}
	return firstErr
}

func resourceNameToFile(name string) string {
	return url.PathEscape(strings.TrimSpace(name)) + ".db"
}

func fileToResourceName(stem string) string {
	name, err := url.PathUnescape(stem)
	if err != nil {
		return ""
	}
	return name
}

func openSQLite(path string) (*sql.DB, *sql.DB, error) {
	escapedPath := strings.ReplaceAll(path, "%", "%25")
	escapedPath = strings.ReplaceAll(escapedPath, "?", "%3F")
	escapedPath = strings.ReplaceAll(escapedPath, "#", "%23")
	writeDSN := fmt.Sprintf("file:%s?_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=foreign_keys(ON)&_pragma=busy_timeout(15000)&_pragma=temp_store(MEMORY)&_pragma=cache_size(-4000)&_pragma=mmap_size(0)&_pragma=wal_autocheckpoint(500)", escapedPath)
	writeDB, err := sql.Open("sqlite", writeDSN)
	if err != nil {
		return nil, nil, err
	}
	writeDB.SetMaxOpenConns(1)
	writeDB.SetMaxIdleConns(1)
	if err := initMetaTables(writeDB); err != nil {
		_ = writeDB.Close()
		return nil, nil, err
	}
	readDSN := fmt.Sprintf("file:%s?_pragma=query_only(ON)&_pragma=synchronous(NORMAL)&_pragma=busy_timeout(5000)&_pragma=temp_store(MEMORY)&_pragma=cache_size(-4000)&_pragma=mmap_size(0)", escapedPath)
	readDB, err := sql.Open("sqlite", readDSN)
	if err != nil {
		_ = writeDB.Close()
		return nil, nil, err
	}
	readDB.SetMaxOpenConns(4)
	readDB.SetMaxIdleConns(4)
	return writeDB, readDB, nil
}

func initMetaTables(sqldb *sql.DB) error {
	_, err := sqldb.Exec(`
		CREATE TABLE IF NOT EXISTS _mini_omni_tables (
			table_name TEXT PRIMARY KEY,
			meta_json TEXT NOT NULL
		)
	`)
	return err
}

func (m *Manager) openExisting(resourceName, path string) (*Database, error) {
	writeDB, readDB, err := openSQLite(path)
	if err != nil {
		return nil, err
	}
	d := &Database{
		Name:    resourceName,
		Path:    path,
		SQL:     writeDB,
		ReadSQL: readDB,
		tables:  make(map[string]*TableMeta),
	}
	if err := d.loadMeta(); err != nil {
		_ = d.Close()
		return nil, err
	}
	return d, nil
}

func (d *Database) loadMeta() error {
	rows, err := d.SQL.Query(`SELECT table_name, meta_json FROM _mini_omni_tables`)
	if err != nil {
		return err
	}
	defer rows.Close()
	d.mu.Lock()
	defer d.mu.Unlock()
	for rows.Next() {
		var name, raw string
		if err := rows.Scan(&name, &raw); err != nil {
			return err
		}
		var tm TableMeta
		if err := json.Unmarshal([]byte(raw), &tm); err != nil {
			continue
		}
		d.tables[strings.ToLower(name)] = &tm
	}
	return rows.Err()
}

func (d *Database) saveTableMeta(tm TableMeta) error {
	raw, err := json.Marshal(tm)
	if err != nil {
		return err
	}
	_, err = d.SQL.Exec(
		`INSERT INTO _mini_omni_tables(table_name, meta_json) VALUES(?, ?)
		 ON CONFLICT(table_name) DO UPDATE SET meta_json = excluded.meta_json`,
		tm.Name, string(raw),
	)
	if err != nil {
		return err
	}
	d.mu.Lock()
	t := tm
	d.tables[strings.ToLower(tm.Name)] = &t
	d.mu.Unlock()
	return nil
}

func (d *Database) Table(name string) (*TableMeta, bool) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	tm, ok := d.tables[strings.ToLower(name)]
	return tm, ok
}

func (d *Database) ColumnType(table, col string) (codec.ColumnType, bool) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if table != "" {
		if tm, ok := d.tables[strings.ToLower(table)]; ok {
			for _, c := range tm.Columns {
				if strings.EqualFold(c.Name, col) {
					return c.Type, true
				}
			}
		}
		return codec.ColumnType{}, false
	}
	names := make([]string, 0, len(d.tables))
	for name := range d.tables {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		tm := d.tables[name]
		for _, c := range tm.Columns {
			if strings.EqualFold(c.Name, col) {
				return c.Type, true
			}
		}
	}
	return codec.ColumnType{}, false
}

func (d *Database) ApplyDDL(ctx context.Context, statements []string) error {
	for _, raw := range statements {
		tr := TranslateDDL(raw)
		for _, stmt := range tr.SQLStatements {
			if _, err := d.SQL.ExecContext(ctx, stmt); err != nil {
				return fmt.Errorf("apply ddl (%s): %w", stmt, err)
			}
		}
		for _, tm := range tr.Tables {
			if err := d.saveTableMeta(tm); err != nil {
				return err
			}
			if tm.CascadeDelete && tm.ParentTable != "" {
				if parent, ok := d.Table(tm.ParentTable); ok {
					trig := BuildCascadeTriggerSQL(tm, parent.PK)
					if trig != "" {
						if _, err := d.SQL.ExecContext(ctx, trig); err != nil {
							return fmt.Errorf("create cascade trigger: %w", err)
						}
					}
				}
			}
		}
	}
	return nil
}

func (m *Manager) CreateDatabase(ctx context.Context, resourceName string, extraStatements []string) (*Database, error) {
	m.mu.Lock()
	if _, exists := m.dbs[resourceName]; exists {
		m.mu.Unlock()
		return nil, ErrDatabaseExists
	}
	path := filepath.Join(m.dataDir, resourceNameToFile(resourceName))
	writeDB, readDB, err := openSQLite(path)
	if err != nil {
		m.mu.Unlock()
		return nil, err
	}
	d := &Database{
		Name:    resourceName,
		Path:    path,
		SQL:     writeDB,
		ReadSQL: readDB,
		tables:  make(map[string]*TableMeta),
	}
	if len(extraStatements) > 0 {
		if err := d.ApplyDDL(ctx, extraStatements); err != nil {
			m.mu.Unlock()
			_ = d.Close()
			_ = os.Remove(d.Path)
			_ = os.Remove(d.Path + "-wal")
			_ = os.Remove(d.Path + "-shm")
			return nil, err
		}
	}
	m.dbs[resourceName] = d
	m.mu.Unlock()
	return d, nil
}

func (m *Manager) GetDatabase(resourceName string) (*Database, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	d, ok := m.dbs[resourceName]
	if !ok {
		return nil, ErrDatabaseNotFound
	}
	return d, nil
}

func (m *Manager) ListDatabases(instancePrefix string) []*Database {
	m.mu.RLock()
	defer m.mu.RUnlock()
	prefix := strings.TrimSuffix(instancePrefix, "/") + "/databases/"
	var out []*Database
	for name, db := range m.dbs {
		if instancePrefix == "" || strings.HasPrefix(name, prefix) {
			out = append(out, db)
		}
	}
	return out
}

func (m *Manager) DropDatabase(resourceName string) error {
	m.mu.Lock()
	d, ok := m.dbs[resourceName]
	if !ok {
		m.mu.Unlock()
		return nil
	}
	delete(m.dbs, resourceName)
	m.mu.Unlock()

	_ = d.Close()
	_ = os.Remove(d.Path)
	_ = os.Remove(d.Path + "-wal")
	_ = os.Remove(d.Path + "-shm")
	return nil
}
