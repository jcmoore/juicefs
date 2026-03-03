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
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestParseGraftConfigFromURI(t *testing.T) {
	query, err := url.ParseQuery("graft=1&graft_extension_path=/tmp/libgraft.dylib&graft_push_timeout_ms=2500&graft_tag=test-tag&cache=shared")
	if err != nil {
		t.Fatalf("parse query: %s", err)
	}

	cfg, err := parseGraftConfig("sqlite3", &query)
	if err != nil {
		t.Fatalf("parse graft config: %s", err)
	}

	if !cfg.enabled {
		t.Fatalf("expected graft mode enabled")
	}
	if cfg.extensionPath != "/tmp/libgraft.dylib" {
		t.Fatalf("unexpected extension path: %q", cfg.extensionPath)
	}
	if cfg.pushTimeout != 2500*time.Millisecond {
		t.Fatalf("unexpected push timeout: %s", cfg.pushTimeout)
	}
	if cfg.tag != "test-tag" {
		t.Fatalf("unexpected graft tag: %q", cfg.tag)
	}
	for _, key := range []string{"graft", "graft_extension_path", "graft_push_timeout_ms", "graft_tag"} {
		if query.Has(key) {
			t.Fatalf("graft key should be stripped from sqlite DSN query: %s", key)
		}
	}
	if query.Get("cache") != "shared" {
		t.Fatalf("non-graft key should remain in query")
	}
}

func TestParseGraftConfigEnvFallbacks(t *testing.T) {
	t.Setenv(graftExtensionPathEnv, "/env/libgraft.dylib")
	t.Setenv(graftPushTimeoutEnv, "1800")
	query := url.Values{}

	cfg, err := parseGraftConfig("sqlite3", &query)
	if err != nil {
		t.Fatalf("parse graft config from env: %s", err)
	}
	if cfg.extensionPath != "/env/libgraft.dylib" {
		t.Fatalf("unexpected extension path from env: %q", cfg.extensionPath)
	}
	if cfg.pushTimeout != 1800*time.Millisecond {
		t.Fatalf("unexpected push timeout from env: %s", cfg.pushTimeout)
	}
}

func TestParseGraftConfigVFSEnablesGraft(t *testing.T) {
	query := url.Values{
		"vfs": []string{"graft"},
	}
	cfg, err := parseGraftConfig("sqlite3", &query)
	if err != nil {
		t.Fatalf("parse graft config: %s", err)
	}
	if !cfg.enabled {
		t.Fatalf("vfs=graft should enable graft mode")
	}
}

func TestParseGraftConfigNonSQLiteNoop(t *testing.T) {
	query := url.Values{
		"graft": []string{"1"},
	}
	cfg, err := parseGraftConfig("postgres", &query)
	if err != nil {
		t.Fatalf("parse graft config: %s", err)
	}
	if cfg.enabled {
		t.Fatalf("non-sqlite drivers should not enable graft mode")
	}
	if !query.Has("graft") {
		t.Fatalf("query should be unchanged for non-sqlite driver")
	}
}

func TestAcquireGraftProcessLockExclusive(t *testing.T) {
	key := t.Name() + "-" + time.Now().Format("150405.000000000")
	lock1, err := acquireGraftProcessLock(key)
	if err != nil {
		t.Fatalf("acquire first lock: %s", err)
	}
	defer lock1.Unlock()

	lock2, err := acquireGraftProcessLock(key)
	if err == nil {
		lock2.Unlock()
		t.Fatalf("expected second lock acquisition to fail")
	}
}

func TestRunGraftPushGateTimeout(t *testing.T) {
	m := &dbMeta{
		graft: graftConfig{
			enabled:     true,
			pushTimeout: 10 * time.Millisecond,
		},
		graftPushExec: func(ctx context.Context) error {
			<-ctx.Done()
			return ctx.Err()
		},
	}
	err := m.runGraftPushGate()
	if err == nil {
		t.Fatalf("expected timeout error")
	}
	if !strings.Contains(err.Error(), "timed out") {
		t.Fatalf("expected timeout message, got: %s", err)
	}
}

func TestRunGraftPushGateFailure(t *testing.T) {
	m := &dbMeta{
		graft: graftConfig{
			enabled: true,
		},
		graftPushExec: func(context.Context) error {
			return errors.New("push rejected")
		},
	}
	err := m.runGraftPushGate()
	if err == nil {
		t.Fatalf("expected gate failure")
	}
	if !strings.Contains(err.Error(), "graft push gate failed") || !strings.Contains(err.Error(), "push rejected") {
		t.Fatalf("unexpected error: %s", err)
	}
}
