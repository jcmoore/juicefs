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
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"fmt"
	"io"
	"sync"

	"github.com/mattn/go-sqlite3"
)

var sqliteGraftDriverRegistry sync.Map
var sqliteGraftDriverMu sync.Mutex

func registerSQLiteGraftDriver(cfg graftConfig) (string, error) {
	sum := sha256.Sum256([]byte(cfg.extensionPath))
	name := "sqlite3_graft_" + hex.EncodeToString(sum[:6])

	sqliteGraftDriverMu.Lock()
	defer sqliteGraftDriverMu.Unlock()

	if _, ok := sqliteGraftDriverRegistry.Load(name); ok {
		return name, nil
	}

	sql.Register(name, &sqlite3.SQLiteDriver{
		ConnectHook: func(conn *sqlite3.SQLiteConn) error {
			if cfg.extensionPath != "" {
				if err := conn.LoadExtension(cfg.extensionPath, ""); err != nil {
					if staticErr := trySQLiteGraftStaticInit(); staticErr != nil {
						if probeErr := probeSQLiteGraft(conn); probeErr != nil {
							return fmt.Errorf("load graft extension %q failed (%v), static init unavailable (%v), probe failed (%v)", cfg.extensionPath, err, staticErr, probeErr)
						}
					}
				}
			} else if err := trySQLiteGraftStaticInit(); err != nil {
				if probeErr := probeSQLiteGraft(conn); probeErr != nil {
					return fmt.Errorf("graft mode enabled but extension path not set and static init unavailable (%v): %w", err, probeErr)
				}
			}

			if err := probeSQLiteGraft(conn); err != nil {
				return fmt.Errorf("graft extension is not active after initialization: %w", err)
			}

			return nil
		},
	})
	sqliteGraftDriverRegistry.Store(name, struct{}{})
	return name, nil
}

func probeSQLiteGraft(conn *sqlite3.SQLiteConn) error {
	rows, err := conn.Query("PRAGMA graft_version;", nil)
	if err != nil {
		return err
	}
	if rows != nil {
		_ = rows.Close()
	}
	if rows == nil {
		return fmt.Errorf("graft_version returned no rowset")
	}
	cols := rows.Columns()
	if len(cols) == 0 {
		return fmt.Errorf("graft_version returned zero columns")
	}
	dest := make([]driver.Value, len(cols))
	err = rows.Next(dest)
	if err == io.EOF {
		return fmt.Errorf("graft_version returned no rows")
	}
	if err != nil {
		return err
	}
	if dest[0] == nil {
		return fmt.Errorf("graft_version returned empty version")
	}
	return nil
}
