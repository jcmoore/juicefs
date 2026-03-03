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
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"xorm.io/xorm"
)

func TestTxnPropagatesGraftPushError(t *testing.T) {
	engine, err := xorm.NewEngine("sqlite3", filepath.Join(t.TempDir(), "txn-graft.db"))
	if err != nil {
		t.Fatalf("new sqlite engine: %s", err)
	}
	defer engine.Close()

	m := &dbMeta{
		baseMeta:  newBaseMeta("sqlite3://txn-graft.db", testConfig()),
		db:        engine,
		statement: make(map[string]string),
		graft: graftConfig{
			enabled: true,
		},
		graftPushExec: func(context.Context) error {
			return errors.New("push denied")
		},
	}

	err = m.txn(func(s *xorm.Session) error {
		_, execErr := s.Exec("CREATE TABLE IF NOT EXISTS jfs_txn_graft_test (id INTEGER)")
		return execErr
	})
	if err == nil {
		t.Fatalf("expected transaction to fail when graft push gate fails")
	}
	if !strings.Contains(err.Error(), "push denied") {
		t.Fatalf("unexpected transaction error: %s", err)
	}
}

func TestSimpleTxnRunsGraftPushOnReadPath(t *testing.T) {
	engine, err := xorm.NewEngine("sqlite3", filepath.Join(t.TempDir(), "simple-read-graft.db"))
	if err != nil {
		t.Fatalf("new sqlite engine: %s", err)
	}
	defer engine.Close()

	var gateCalls int32
	m := &dbMeta{
		baseMeta:  newBaseMeta("sqlite3://simple-read-graft.db", testConfig()),
		db:        engine,
		statement: make(map[string]string),
		spool: &sync.Pool{
			New: func() interface{} { return engine.NewSession() },
		},
		graft: graftConfig{
			enabled: true,
		},
		graftPushExec: func(context.Context) error {
			atomic.AddInt32(&gateCalls, 1)
			return nil
		},
	}

	err = m.simpleTxn(context.Background(), func(s *xorm.Session) error {
		_, qErr := s.QueryString("SELECT 1")
		return qErr
	})
	if err != nil {
		t.Fatalf("simpleTxn read path should succeed: %s", err)
	}
	if got := atomic.LoadInt32(&gateCalls); got != 1 {
		t.Fatalf("expected graft push gate once on read path, got %d", got)
	}
}

func TestSimpleTxnPropagatesGraftPushError(t *testing.T) {
	engine, err := xorm.NewEngine("sqlite3", filepath.Join(t.TempDir(), "simple-read-graft-fail.db"))
	if err != nil {
		t.Fatalf("new sqlite engine: %s", err)
	}
	defer engine.Close()

	m := &dbMeta{
		baseMeta:  newBaseMeta("sqlite3://simple-read-graft-fail.db", testConfig()),
		db:        engine,
		statement: make(map[string]string),
		spool: &sync.Pool{
			New: func() interface{} { return engine.NewSession() },
		},
		graft: graftConfig{
			enabled: true,
		},
		graftPushExec: func(context.Context) error {
			return errors.New("push denied")
		},
	}

	err = m.simpleTxn(context.Background(), func(s *xorm.Session) error {
		_, qErr := s.QueryString("SELECT 1")
		return qErr
	})
	if err == nil {
		t.Fatalf("expected simpleTxn to fail when graft push gate fails")
	}
	if !strings.Contains(err.Error(), "push denied") {
		t.Fatalf("unexpected simpleTxn error: %s", err)
	}
}

func TestTxnSkipsGateWhenGraftDisabled(t *testing.T) {
	engine, err := xorm.NewEngine("sqlite3", filepath.Join(t.TempDir(), "txn-graft-disabled.db"))
	if err != nil {
		t.Fatalf("new sqlite engine: %s", err)
	}
	defer engine.Close()

	var gateCalls int32
	m := &dbMeta{
		baseMeta:  newBaseMeta("sqlite3://txn-graft-disabled.db", testConfig()),
		db:        engine,
		statement: make(map[string]string),
		graft: graftConfig{
			enabled: false,
		},
		graftPushExec: func(context.Context) error {
			atomic.AddInt32(&gateCalls, 1)
			return errors.New("gate should not run")
		},
	}

	err = m.txn(func(s *xorm.Session) error {
		_, execErr := s.Exec("CREATE TABLE IF NOT EXISTS jfs_txn_graft_disabled_test (id INTEGER)")
		return execErr
	})
	if err != nil {
		t.Fatalf("txn should succeed when graft mode is disabled: %s", err)
	}
	if got := atomic.LoadInt32(&gateCalls); got != 0 {
		t.Fatalf("expected no graft gate calls when disabled, got %d", got)
	}
}

func TestSimpleTxnSkipsGateWhenGraftDisabled(t *testing.T) {
	engine, err := xorm.NewEngine("sqlite3", filepath.Join(t.TempDir(), "simple-graft-disabled.db"))
	if err != nil {
		t.Fatalf("new sqlite engine: %s", err)
	}
	defer engine.Close()

	var gateCalls int32
	m := &dbMeta{
		baseMeta:  newBaseMeta("sqlite3://simple-graft-disabled.db", testConfig()),
		db:        engine,
		statement: make(map[string]string),
		spool: &sync.Pool{
			New: func() interface{} { return engine.NewSession() },
		},
		graft: graftConfig{
			enabled: false,
		},
		graftPushExec: func(context.Context) error {
			atomic.AddInt32(&gateCalls, 1)
			return errors.New("gate should not run")
		},
	}

	err = m.simpleTxn(context.Background(), func(s *xorm.Session) error {
		_, qErr := s.QueryString("SELECT 1")
		return qErr
	})
	if err != nil {
		t.Fatalf("simpleTxn should succeed when graft mode is disabled: %s", err)
	}
	if got := atomic.LoadInt32(&gateCalls); got != 0 {
		t.Fatalf("expected no graft gate calls when disabled, got %d", got)
	}
}

func TestTxnRunsGateExactlyOnceAfterRetries(t *testing.T) {
	engine, err := xorm.NewEngine("sqlite3", filepath.Join(t.TempDir(), "txn-graft-retry.db"))
	if err != nil {
		t.Fatalf("new sqlite engine: %s", err)
	}
	defer engine.Close()

	var (
		attempts  int32
		gateCalls int32
	)
	m := &dbMeta{
		baseMeta:  newBaseMeta("sqlite3://txn-graft-retry.db", testConfig()),
		db:        engine,
		statement: make(map[string]string),
		graft: graftConfig{
			enabled: true,
		},
		graftPushExec: func(context.Context) error {
			atomic.AddInt32(&gateCalls, 1)
			return nil
		},
	}

	err = m.txn(func(s *xorm.Session) error {
		if n := atomic.AddInt32(&attempts, 1); n <= 2 {
			return errors.New("database is locked")
		}
		_, execErr := s.Exec("CREATE TABLE IF NOT EXISTS jfs_txn_graft_retry_test (id INTEGER)")
		return execErr
	})
	if err != nil {
		t.Fatalf("txn should succeed after retryable failures: %s", err)
	}
	if got := atomic.LoadInt32(&attempts); got != 3 {
		t.Fatalf("expected 3 attempts, got %d", got)
	}
	if got := atomic.LoadInt32(&gateCalls); got != 1 {
		t.Fatalf("expected graft gate to run exactly once, got %d", got)
	}
}

func TestTxnDoesNotRunGateOnFinalFailure(t *testing.T) {
	engine, err := xorm.NewEngine("sqlite3", filepath.Join(t.TempDir(), "txn-graft-final-fail.db"))
	if err != nil {
		t.Fatalf("new sqlite engine: %s", err)
	}
	defer engine.Close()

	var gateCalls int32
	m := &dbMeta{
		baseMeta:  newBaseMeta("sqlite3://txn-graft-final-fail.db", testConfig()),
		db:        engine,
		statement: make(map[string]string),
		graft: graftConfig{
			enabled: true,
		},
		graftPushExec: func(context.Context) error {
			atomic.AddInt32(&gateCalls, 1)
			return nil
		},
	}

	err = m.txn(func(*xorm.Session) error {
		return errors.New("final failure")
	})
	if err == nil {
		t.Fatalf("expected transaction failure")
	}
	if !strings.Contains(err.Error(), "final failure") {
		t.Fatalf("unexpected transaction error: %s", err)
	}
	if got := atomic.LoadInt32(&gateCalls); got != 0 {
		t.Fatalf("expected no graft gate calls on failed transaction, got %d", got)
	}
}
