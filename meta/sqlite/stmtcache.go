package sqlite

import (
	"context"
	"database/sql/driver"
	"errors"
	"reflect"
	"sync"
	"sync/atomic"

	"modernc.org/sqlite"
)

const stmtCacheMax = 512

var errClosed = errors.New("sqlite: the store is closed")

type stmtCache struct {
	driver.Connector
	on atomic.Bool
	// mu guards open and sealed. open counts the connections that are not closed: database/sql closes a connection
	// that was in use or in the middle of its open after DB.Close returns. A sealed connector opens no connection.
	mu     sync.Mutex
	idle   sync.Cond
	open   int
	sealed bool
}

func newStmtCache(dsn string) (*stmtCache, error) {
	base, err := sqlite.NewConnector(dsn)
	if err != nil {
		return nil, err
	}
	c := &stmtCache{Connector: base}
	c.idle.L = &c.mu
	return c, nil
}

func (c *stmtCache) release() {
	c.mu.Lock()
	c.open--
	c.idle.Broadcast()
	c.mu.Unlock()
}

func (c *stmtCache) sealAndWait() {
	c.mu.Lock()
	c.sealed = true
	for c.open > 0 {
		c.idle.Wait()
	}
	c.mu.Unlock()
}

func (c *stmtCache) Connect(ctx context.Context) (driver.Conn, error) {
	c.mu.Lock()
	if c.sealed {
		c.mu.Unlock()
		return nil, errClosed
	}
	c.open++
	c.mu.Unlock()
	inner, err := c.Connector.Connect(ctx)
	if err != nil {
		c.release()
		return nil, err
	}
	return &cachedConn{Conn: inner, cache: c, stmts: map[string]*cachedStmt{}}, nil
}

type cachedStmt struct {
	driver.Stmt
	busy bool
}

type cachedConn struct {
	driver.Conn
	cache *stmtCache
	stmts map[string]*cachedStmt
	once  sync.Once
}

func (c *cachedConn) Unwrap() driver.Conn { return c.Conn }

func (c *cachedConn) dropStatements() {
	for q, s := range c.stmts {
		_ = s.Close()
		delete(c.stmts, q)
	}
}

func (c *cachedConn) Close() error {
	c.dropStatements()
	err := c.Conn.Close()
	c.once.Do(c.cache.release)
	return err
}

func (c *cachedConn) lookup(ctx context.Context, query string) *cachedStmt {
	if !c.cache.on.Load() {
		return nil
	}
	if s := c.stmts[query]; s != nil {
		if s.busy {
			return nil
		}
		return s
	}
	if len(c.stmts) >= stmtCacheMax {
		return nil
	}
	prepared, err := c.Conn.(driver.ConnPrepareContext).PrepareContext(ctx, query)
	if err != nil {
		return nil
	}
	s := &cachedStmt{Stmt: prepared}
	c.stmts[query] = s
	return s
}

func (c *cachedConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if s := c.lookup(ctx, query); s != nil {
		return s.Stmt.(driver.StmtExecContext).ExecContext(ctx, args)
	}
	return c.Conn.(driver.ExecerContext).ExecContext(ctx, query, args)
}

func (c *cachedConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	s := c.lookup(ctx, query)
	if s == nil {
		return c.Conn.(driver.QueryerContext).QueryContext(ctx, query, args)
	}
	s.busy = true
	rows, err := s.Stmt.(driver.StmtQueryContext).QueryContext(ctx, args)
	if err != nil {
		s.busy = false
		return nil, err
	}
	return &cachedRows{Rows: rows, stmt: s}, nil
}

func (c *cachedConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	return c.Conn.(driver.ConnPrepareContext).PrepareContext(ctx, query)
}

func (c *cachedConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	return c.Conn.(driver.ConnBeginTx).BeginTx(ctx, opts)
}

func (c *cachedConn) Ping(ctx context.Context) error {
	return c.Conn.(driver.Pinger).Ping(ctx)
}

func (c *cachedConn) ResetSession(ctx context.Context) error {
	return c.Conn.(driver.SessionResetter).ResetSession(ctx)
}

func (c *cachedConn) IsValid() bool { return c.Conn.(driver.Validator).IsValid() }

func (c *cachedConn) Serialize() ([]byte, error) { return c.Conn.(serializer).Serialize() }

func (c *cachedConn) Deserialize(buf []byte) error {
	c.dropStatements()
	return c.Conn.(serializer).Deserialize(buf)
}

type cachedRows struct {
	driver.Rows
	stmt *cachedStmt
}

func (r *cachedRows) Close() error {
	err := r.Rows.Close()
	r.stmt.busy = false
	return err
}

func (r *cachedRows) ColumnTypeDatabaseTypeName(i int) string {
	return r.Rows.(driver.RowsColumnTypeDatabaseTypeName).ColumnTypeDatabaseTypeName(i)
}

func (r *cachedRows) ColumnTypeScanType(i int) reflect.Type {
	return r.Rows.(driver.RowsColumnTypeScanType).ColumnTypeScanType(i)
}
