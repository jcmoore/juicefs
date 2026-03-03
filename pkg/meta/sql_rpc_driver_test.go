//go:build !nosqlite
// +build !nosqlite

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
	"encoding/json"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestSQLiteRPCDriverExecQueryAndTx(t *testing.T) {
	driverName, err := registerSQLiteRPCDriver()
	if err != nil {
		t.Fatalf("register sqlite rpc driver: %s", err)
	}

	socketPath := shortUnixSocketPath(t, "sqlite-rpc")
	ln, err := net.Listen("unix", socketPath)
	if err != nil {
		t.Fatalf("listen unix socket: %s", err)
	}
	defer func() {
		_ = ln.Close()
		_ = os.Remove(socketPath)
	}()

	done := make(chan struct{})
	go func() {
		defer close(done)
		conn, acceptErr := ln.Accept()
		if acceptErr != nil {
			return
		}
		defer conn.Close()

		inTx := false
		for {
			raw, readErr := readRPCFrame(conn)
			if readErr != nil {
				return
			}
			var req sqliteRPCRequest
			if err := json.Unmarshal(raw, &req); err != nil {
				return
			}

			resp := sqliteRPCResponse{
				OK: true,
			}
			switch req.Method {
			case "open_session", "health", "close_session":
				resp.Result = json.RawMessage(`{"ok":true}`)
			case "begin":
				inTx = true
				resp.Result = json.RawMessage(`{"started":true}`)
			case "commit":
				if !inTx {
					resp.OK = false
					resp.Error = &sqliteRPCError{
						Code:      "state",
						Message:   "no transaction",
						Retryable: false,
					}
					break
				}
				inTx = false
				resp.Result = json.RawMessage(`{"committed":true}`)
			case "rollback":
				inTx = false
				resp.Result = json.RawMessage(`{"rolled_back":true}`)
			case "exec":
				resp.Result = json.RawMessage(`{"rows_affected":1,"last_insert_id":17}`)
			case "query":
				params, _ := req.Params.(map[string]interface{})
				sqlText, _ := params["sql"].(string)
				if strings.Contains(strings.ToUpper(sqlText), "SELECT 1") {
					resp.Result = json.RawMessage(`{"columns":["one"],"rows":[[{"type":"int","int":"1"}]]}`)
				} else {
					resp.Result = json.RawMessage(`{"columns":["v"],"rows":[[{"type":"string","string":"ok"}]]}`)
				}
			default:
				resp.OK = false
				resp.Error = &sqliteRPCError{
					Code:      "unsupported",
					Message:   req.Method,
					Retryable: false,
				}
			}

			rawResp, marshalErr := json.Marshal(resp)
			if marshalErr != nil {
				return
			}
			if writeErr := writeRPCFrame(conn, rawResp); writeErr != nil {
				return
			}
		}
	}()

	dsn := sqliteRPCDSN{
		Socket:  socketPath,
		Timeout: 5 * time.Second,
		DBURI:   "file:rpc-test?vfs=graft",
	}.encode()

	db, err := sql.Open(driverName, dsn)
	if err != nil {
		t.Fatalf("open db: %s", err)
	}
	defer db.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("ping db: %s", err)
	}

	var one int64
	if err := db.QueryRowContext(ctx, "SELECT 1 AS one").Scan(&one); err != nil {
		t.Fatalf("query row: %s", err)
	}
	if one != 1 {
		t.Fatalf("unexpected select result: %d", one)
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin tx: %s", err)
	}
	res, err := tx.ExecContext(ctx, "INSERT INTO t(v) VALUES (?)", 1)
	if err != nil {
		t.Fatalf("exec in tx: %s", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		t.Fatalf("rows affected: %s", err)
	}
	if affected != 1 {
		t.Fatalf("unexpected rows affected: %d", affected)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit tx: %s", err)
	}

	_ = db.Close()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatalf("mock sqlite rpc server did not exit")
	}
}

func TestNewSQLMetaRPCModeSelectsSQLiteName(t *testing.T) {
	socketPath := shortUnixSocketPath(t, "sqlite-rpc-meta")
	ln, err := net.Listen("unix", socketPath)
	if err != nil {
		t.Fatalf("listen unix socket: %s", err)
	}
	defer func() {
		_ = ln.Close()
		_ = os.Remove(socketPath)
	}()

	done := make(chan struct{})
	go func() {
		defer close(done)
		conn, acceptErr := ln.Accept()
		if acceptErr != nil {
			return
		}
		defer conn.Close()
		for {
			raw, readErr := readRPCFrame(conn)
			if readErr != nil {
				return
			}
			var req sqliteRPCRequest
			if err := json.Unmarshal(raw, &req); err != nil {
				return
			}
			resp := sqliteRPCResponse{
				OK:     true,
				Result: json.RawMessage(`{"ok":true}`),
			}
			rawResp, marshalErr := json.Marshal(resp)
			if marshalErr != nil {
				return
			}
			if writeErr := writeRPCFrame(conn, rawResp); writeErr != nil {
				return
			}
		}
	}()

	m, err := newSQLMeta("sqlite3", "meta.db?rpc=1&rpc_socket="+url.QueryEscape(socketPath), testConfig())
	if err != nil {
		t.Fatalf("new sql meta with rpc mode: %s", err)
	}
	defer m.Shutdown()

	if got := m.Name(); got != "sqlite3" {
		t.Fatalf("expected rpc mode meta name to be sqlite3, got %s", got)
	}

	_ = m.Shutdown()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatalf("mock sqlite rpc meta server did not exit")
	}
}

func shortUnixSocketPath(t *testing.T, prefix string) string {
	t.Helper()
	return filepath.Join(os.TempDir(), fmt.Sprintf("%s-%d.sock", prefix, time.Now().UnixNano()))
}
