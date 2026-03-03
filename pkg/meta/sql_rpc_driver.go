/*
 * JuiceFS, Copyright 2026 Juicedata, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package meta

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"xorm.io/xorm/dialects"
	"xorm.io/xorm/schemas"
)

const (
	sqliteRPCDriverName = "sqlite3_rpc"
)

type sqliteRPCDSN struct {
	Socket    string
	Timeout   time.Duration
	Token     string
	Volume    string
	DBURI     string
	DebugName string
}

func (d sqliteRPCDSN) encode() string {
	query := url.Values{}
	query.Set("socket", d.Socket)
	query.Set("db_uri", d.DBURI)
	if d.Timeout > 0 {
		query.Set("timeout_ms", strconv.FormatInt(d.Timeout.Milliseconds(), 10))
	}
	if d.Token != "" {
		query.Set("token", d.Token)
	}
	if d.Volume != "" {
		query.Set("volume", d.Volume)
	}
	if d.DebugName != "" {
		query.Set("debug_name", d.DebugName)
	}
	return query.Encode()
}

func parseSQLiteRPCDSN(raw string) (sqliteRPCDSN, error) {
	query, err := url.ParseQuery(raw)
	if err != nil {
		return sqliteRPCDSN{}, fmt.Errorf("parse sqlite rpc dsn: %w", err)
	}
	cfg := sqliteRPCDSN{
		Socket:  strings.TrimSpace(query.Get("socket")),
		Token:   query.Get("token"),
		Volume:  query.Get("volume"),
		DBURI:   query.Get("db_uri"),
		Timeout: defaultRPCTimeout,
	}
	if cfg.Socket == "" {
		return cfg, fmt.Errorf("sqlite rpc dsn socket is required")
	}
	if cfg.DBURI == "" {
		return cfg, fmt.Errorf("sqlite rpc dsn db_uri is required")
	}
	if v := query.Get("timeout_ms"); v != "" {
		ms, convErr := strconv.Atoi(v)
		if convErr != nil {
			return cfg, fmt.Errorf("parse sqlite rpc timeout_ms: %w", convErr)
		}
		if ms > 0 {
			cfg.Timeout = time.Duration(ms) * time.Millisecond
		}
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = defaultRPCTimeout
	}
	cfg.DebugName = query.Get("debug_name")
	return cfg, nil
}

type sqliteRPCXormDriver struct{}

func (d *sqliteRPCXormDriver) Parse(driverName, dataSourceName string) (*dialects.URI, error) {
	dbName := dataSourceName
	if strings.Contains(dbName, "?") {
		dbName = dbName[:strings.Index(dbName, "?")]
	}
	return &dialects.URI{DBType: schemas.SQLITE, DBName: dbName}, nil
}

var (
	sqliteRPCRegisterOnce sync.Once
	sqliteRPCRegisterErr  error
)

func registerSQLiteRPCDriver() (string, error) {
	sqliteRPCRegisterOnce.Do(func() {
		if dialects.QueryDriver(sqliteRPCDriverName) == nil {
			dialects.RegisterDriver(sqliteRPCDriverName, &sqliteRPCXormDriver{})
		}
		sql.Register(sqliteRPCDriverName, &sqliteRPCDriver{})
	})
	return sqliteRPCDriverName, sqliteRPCRegisterErr
}

type sqliteRPCDriver struct{}

func (d *sqliteRPCDriver) Open(name string) (driver.Conn, error) {
	cfg, err := parseSQLiteRPCDSN(name)
	if err != nil {
		return nil, err
	}
	return openSQLiteRPCConn(context.Background(), cfg)
}

type sqliteRPCRequest struct {
	Method string      `json:"method"`
	Params interface{} `json:"params,omitempty"`
}

type sqliteRPCError struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	Retryable bool   `json:"retryable"`
}

func (e *sqliteRPCError) Error() string {
	if e == nil {
		return "sqlite rpc error"
	}
	msg := e.Message
	if msg == "" {
		msg = "sqlite rpc error"
	}
	if e.Code == "" {
		return msg
	}
	return fmt.Sprintf("%s: %s", e.Code, msg)
}

func (e *sqliteRPCError) Temporary() bool {
	return e != nil && e.Retryable
}

type sqliteRPCResponse struct {
	OK     bool              `json:"ok"`
	Result json.RawMessage   `json:"result,omitempty"`
	Error  *sqliteRPCError   `json:"error,omitempty"`
	Meta   map[string]string `json:"meta,omitempty"`
}

type sqliteRPCValue struct {
	Type   string `json:"type"`
	Int    string `json:"int,omitempty"`
	Float  string `json:"float,omitempty"`
	String string `json:"string,omitempty"`
	Bool   bool   `json:"bool,omitempty"`
	Bytes  string `json:"bytes,omitempty"`
}

type sqliteRPCExecResult struct {
	RowsAffected int64 `json:"rows_affected"`
	LastInsertID int64 `json:"last_insert_id"`
}

type sqliteRPCQueryResult struct {
	Columns []string           `json:"columns"`
	Rows    [][]sqliteRPCValue `json:"rows"`
}

type sqliteRPCConn struct {
	cfg      sqliteRPCDSN
	conn     net.Conn
	mu       sync.Mutex
	closed   bool
	inTx     bool
	deadline time.Duration
}

func openSQLiteRPCConn(ctx context.Context, cfg sqliteRPCDSN) (*sqliteRPCConn, error) {
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = defaultRPCTimeout
	}
	dialer := &net.Dialer{Timeout: timeout}
	conn, err := dialer.DialContext(ctx, "unix", cfg.Socket)
	if err != nil {
		return nil, fmt.Errorf("connect sqlite rpc socket %s: %w", cfg.Socket, err)
	}
	c := &sqliteRPCConn{
		cfg:      cfg,
		conn:     conn,
		deadline: timeout,
	}
	startup := map[string]string{
		"db_uri": cfg.DBURI,
	}
	if cfg.Token != "" {
		startup["token"] = cfg.Token
	}
	if cfg.Volume != "" {
		startup["volume"] = cfg.Volume
	}
	if _, callErr := c.callLocked(context.Background(), "open_session", startup); callErr != nil {
		_ = conn.Close()
		return nil, callErr
	}
	return c, nil
}

func (c *sqliteRPCConn) Prepare(query string) (driver.Stmt, error) {
	return &sqliteRPCStmt{conn: c, query: query}, nil
}

func (c *sqliteRPCConn) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	_, _ = c.callLockedNoMutex(context.Background(), "close_session", nil)
	c.closed = true
	return c.conn.Close()
}

func (c *sqliteRPCConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *sqliteRPCConn) BeginTx(ctx context.Context, _ driver.TxOptions) (driver.Tx, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, io.ErrClosedPipe
	}
	if _, err := c.callLockedNoMutex(ctx, "begin", nil); err != nil {
		return nil, err
	}
	c.inTx = true
	return &sqliteRPCTx{conn: c}, nil
}

func (c *sqliteRPCConn) Ping(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return io.ErrClosedPipe
	}
	_, err := c.callLockedNoMutex(ctx, "health", nil)
	return err
}

func (c *sqliteRPCConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	encoded, err := encodeRPCArgs(args)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, io.ErrClosedPipe
	}
	raw, callErr := c.callLockedNoMutex(ctx, "exec", map[string]interface{}{
		"sql":  query,
		"args": encoded,
	})
	if callErr != nil {
		return nil, callErr
	}
	var result sqliteRPCExecResult
	if err = json.Unmarshal(raw, &result); err != nil {
		return nil, fmt.Errorf("decode sqlite rpc exec response: %w", err)
	}
	return sqliteRPCResult{
		rowsAffected: result.RowsAffected,
		lastInsertID: result.LastInsertID,
	}, nil
}

func (c *sqliteRPCConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	encoded, err := encodeRPCArgs(args)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, io.ErrClosedPipe
	}
	raw, callErr := c.callLockedNoMutex(ctx, "query", map[string]interface{}{
		"sql":  query,
		"args": encoded,
	})
	if callErr != nil {
		return nil, callErr
	}
	var result sqliteRPCQueryResult
	if err = json.Unmarshal(raw, &result); err != nil {
		return nil, fmt.Errorf("decode sqlite rpc query response: %w", err)
	}
	rows := &sqliteRPCRows{
		columns: result.Columns,
		values:  make([][]driver.Value, 0, len(result.Rows)),
	}
	for _, row := range result.Rows {
		values := make([]driver.Value, len(row))
		for i, rv := range row {
			values[i], err = decodeRPCValue(rv)
			if err != nil {
				return nil, err
			}
		}
		rows.values = append(rows.values, values)
	}
	return rows, nil
}

func (c *sqliteRPCConn) callLocked(ctx context.Context, method string, params interface{}) (json.RawMessage, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.callLockedNoMutex(ctx, method, params)
}

func (c *sqliteRPCConn) callLockedNoMutex(ctx context.Context, method string, params interface{}) (json.RawMessage, error) {
	if c.closed {
		return nil, io.ErrClosedPipe
	}
	deadline := time.Now().Add(c.deadline)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	_ = c.conn.SetDeadline(deadline)
	defer func() { _ = c.conn.SetDeadline(time.Time{}) }()

	req := sqliteRPCRequest{
		Method: method,
		Params: params,
	}
	rawReq, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("encode sqlite rpc request %s: %w", method, err)
	}
	if err = writeRPCFrame(c.conn, rawReq); err != nil {
		return nil, fmt.Errorf("write sqlite rpc request %s: %w", method, err)
	}
	rawResp, err := readRPCFrame(c.conn)
	if err != nil {
		return nil, fmt.Errorf("read sqlite rpc response %s: %w", method, err)
	}
	var resp sqliteRPCResponse
	if err = json.Unmarshal(rawResp, &resp); err != nil {
		return nil, fmt.Errorf("decode sqlite rpc response %s: %w", method, err)
	}
	if !resp.OK {
		if resp.Error != nil {
			return nil, resp.Error
		}
		return nil, &sqliteRPCError{
			Code:      "rpc_error",
			Message:   "sqlite rpc call failed",
			Retryable: false,
		}
	}
	return resp.Result, nil
}

type sqliteRPCTx struct {
	conn *sqliteRPCConn
}

func (tx *sqliteRPCTx) Commit() error {
	tx.conn.mu.Lock()
	defer tx.conn.mu.Unlock()
	if tx.conn.closed {
		return io.ErrClosedPipe
	}
	if !tx.conn.inTx {
		return nil
	}
	_, err := tx.conn.callLockedNoMutex(context.Background(), "commit", nil)
	if err == nil {
		tx.conn.inTx = false
	}
	return err
}

func (tx *sqliteRPCTx) Rollback() error {
	tx.conn.mu.Lock()
	defer tx.conn.mu.Unlock()
	if tx.conn.closed {
		return io.ErrClosedPipe
	}
	if !tx.conn.inTx {
		return nil
	}
	_, err := tx.conn.callLockedNoMutex(context.Background(), "rollback", nil)
	tx.conn.inTx = false
	return err
}

type sqliteRPCStmt struct {
	conn  *sqliteRPCConn
	query string
}

func (s *sqliteRPCStmt) Close() error {
	return nil
}

func (s *sqliteRPCStmt) NumInput() int {
	return -1
}

func (s *sqliteRPCStmt) Exec(args []driver.Value) (driver.Result, error) {
	return s.ExecContext(context.Background(), toNamedValues(args))
}

func (s *sqliteRPCStmt) Query(args []driver.Value) (driver.Rows, error) {
	return s.QueryContext(context.Background(), toNamedValues(args))
}

func (s *sqliteRPCStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	return s.conn.ExecContext(ctx, s.query, args)
}

func (s *sqliteRPCStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	return s.conn.QueryContext(ctx, s.query, args)
}

type sqliteRPCRows struct {
	columns []string
	values  [][]driver.Value
	idx     int
}

func (r *sqliteRPCRows) Columns() []string {
	return r.columns
}

func (r *sqliteRPCRows) Close() error {
	r.values = nil
	return nil
}

func (r *sqliteRPCRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.values) {
		return io.EOF
	}
	row := r.values[r.idx]
	r.idx++
	copy(dest, row)
	return nil
}

type sqliteRPCResult struct {
	rowsAffected int64
	lastInsertID int64
}

func (r sqliteRPCResult) LastInsertId() (int64, error) {
	return r.lastInsertID, nil
}

func (r sqliteRPCResult) RowsAffected() (int64, error) {
	return r.rowsAffected, nil
}

func writeRPCFrame(w io.Writer, payload []byte) error {
	header := make([]byte, 4)
	binary.BigEndian.PutUint32(header, uint32(len(payload)))
	if _, err := w.Write(header); err != nil {
		return err
	}
	_, err := w.Write(payload)
	return err
}

func readRPCFrame(r io.Reader) ([]byte, error) {
	header := make([]byte, 4)
	if _, err := io.ReadFull(r, header); err != nil {
		return nil, err
	}
	size := binary.BigEndian.Uint32(header)
	if size == 0 {
		return nil, errors.New("empty sqlite rpc frame")
	}
	payload := make([]byte, int(size))
	if _, err := io.ReadFull(r, payload); err != nil {
		return nil, err
	}
	return payload, nil
}

func toNamedValues(args []driver.Value) []driver.NamedValue {
	out := make([]driver.NamedValue, len(args))
	for i, v := range args {
		out[i] = driver.NamedValue{
			Ordinal: i + 1,
			Value:   v,
		}
	}
	return out
}

func encodeRPCArgs(args []driver.NamedValue) ([]sqliteRPCValue, error) {
	out := make([]sqliteRPCValue, len(args))
	for i, arg := range args {
		v, err := encodeRPCValue(arg.Value)
		if err != nil {
			return nil, fmt.Errorf("encode sqlite rpc arg %d: %w", i, err)
		}
		out[i] = v
	}
	return out, nil
}

func encodeRPCValue(value interface{}) (sqliteRPCValue, error) {
	switch v := value.(type) {
	case nil:
		return sqliteRPCValue{Type: "null"}, nil
	case int:
		return sqliteRPCValue{Type: "int", Int: strconv.FormatInt(int64(v), 10)}, nil
	case int8:
		return sqliteRPCValue{Type: "int", Int: strconv.FormatInt(int64(v), 10)}, nil
	case int16:
		return sqliteRPCValue{Type: "int", Int: strconv.FormatInt(int64(v), 10)}, nil
	case int32:
		return sqliteRPCValue{Type: "int", Int: strconv.FormatInt(int64(v), 10)}, nil
	case int64:
		return sqliteRPCValue{Type: "int", Int: strconv.FormatInt(v, 10)}, nil
	case uint:
		return sqliteRPCValue{Type: "int", Int: strconv.FormatInt(int64(v), 10)}, nil
	case uint8:
		return sqliteRPCValue{Type: "int", Int: strconv.FormatInt(int64(v), 10)}, nil
	case uint16:
		return sqliteRPCValue{Type: "int", Int: strconv.FormatInt(int64(v), 10)}, nil
	case uint32:
		return sqliteRPCValue{Type: "int", Int: strconv.FormatInt(int64(v), 10)}, nil
	case uint64:
		if v > uint64(1<<63-1) {
			return sqliteRPCValue{}, fmt.Errorf("uint64 overflow for sqlite rpc int")
		}
		return sqliteRPCValue{Type: "int", Int: strconv.FormatInt(int64(v), 10)}, nil
	case float32:
		return sqliteRPCValue{Type: "float", Float: strconv.FormatFloat(float64(v), 'g', -1, 64)}, nil
	case float64:
		return sqliteRPCValue{Type: "float", Float: strconv.FormatFloat(v, 'g', -1, 64)}, nil
	case bool:
		return sqliteRPCValue{Type: "bool", Bool: v}, nil
	case string:
		return sqliteRPCValue{Type: "string", String: v}, nil
	case []byte:
		return sqliteRPCValue{Type: "bytes", Bytes: base64.StdEncoding.EncodeToString(v)}, nil
	case time.Time:
		return sqliteRPCValue{Type: "string", String: v.UTC().Format(time.RFC3339Nano)}, nil
	default:
		return sqliteRPCValue{}, fmt.Errorf("unsupported sqlite rpc value type: %T", value)
	}
}

func decodeRPCValue(value sqliteRPCValue) (driver.Value, error) {
	switch value.Type {
	case "null":
		return nil, nil
	case "int":
		v, err := strconv.ParseInt(value.Int, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("decode sqlite rpc int: %w", err)
		}
		return v, nil
	case "float":
		f, err := strconv.ParseFloat(value.Float, 64)
		if err != nil {
			return nil, fmt.Errorf("decode sqlite rpc float: %w", err)
		}
		return f, nil
	case "string":
		return value.String, nil
	case "bool":
		return value.Bool, nil
	case "bytes":
		raw, err := base64.StdEncoding.DecodeString(value.Bytes)
		if err != nil {
			return nil, fmt.Errorf("decode sqlite rpc bytes: %w", err)
		}
		return raw, nil
	default:
		return nil, fmt.Errorf("unsupported sqlite rpc response value type: %q", value.Type)
	}
}
