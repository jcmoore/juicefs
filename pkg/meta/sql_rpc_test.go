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
	"net/url"
	"testing"
	"time"
)

func TestParseRPCConfigFromURI(t *testing.T) {
	query, err := url.ParseQuery("rpc=1&rpc_socket=/tmp/jfs.sock&rpc_timeout_ms=2300&rpc_token=t0&rpc_volume=vol-1&cache=shared")
	if err != nil {
		t.Fatalf("parse query: %s", err)
	}

	cfg, err := parseRPCConfig("sqlite3", &query)
	if err != nil {
		t.Fatalf("parse rpc config: %s", err)
	}
	if !cfg.enabled {
		t.Fatalf("expected rpc mode enabled")
	}
	if cfg.socket != "/tmp/jfs.sock" {
		t.Fatalf("unexpected socket: %q", cfg.socket)
	}
	if cfg.timeout != 2300*time.Millisecond {
		t.Fatalf("unexpected timeout: %s", cfg.timeout)
	}
	if cfg.token != "t0" {
		t.Fatalf("unexpected token: %q", cfg.token)
	}
	if cfg.volume != "vol-1" {
		t.Fatalf("unexpected volume: %q", cfg.volume)
	}
	for _, key := range []string{"rpc", "rpc_socket", "rpc_timeout_ms", "rpc_token", "rpc_volume"} {
		if query.Has(key) {
			t.Fatalf("rpc key should be stripped from sqlite query: %s", key)
		}
	}
	if query.Get("cache") != "shared" {
		t.Fatalf("non-rpc key should remain in query")
	}
}

func TestParseRPCConfigEnvFallbacks(t *testing.T) {
	t.Setenv(rpcSocketEnv, "/env/jfs.sock")
	t.Setenv(rpcTimeoutEnv, "1800")
	t.Setenv(rpcTokenEnv, "env-token")
	query := url.Values{
		"rpc": []string{"1"},
	}

	cfg, err := parseRPCConfig("sqlite3", &query)
	if err != nil {
		t.Fatalf("parse rpc config: %s", err)
	}
	if cfg.socket != "/env/jfs.sock" {
		t.Fatalf("unexpected socket: %q", cfg.socket)
	}
	if cfg.timeout != 1800*time.Millisecond {
		t.Fatalf("unexpected timeout: %s", cfg.timeout)
	}
	if cfg.token != "env-token" {
		t.Fatalf("unexpected token: %q", cfg.token)
	}
}

func TestParseRPCConfigNonSQLiteNoop(t *testing.T) {
	query := url.Values{
		"rpc":        []string{"1"},
		"rpc_socket": []string{"/tmp/unused.sock"},
	}
	cfg, err := parseRPCConfig("postgres", &query)
	if err != nil {
		t.Fatalf("parse rpc config: %s", err)
	}
	if cfg.enabled {
		t.Fatalf("non-sqlite should not enable rpc mode")
	}
	if !query.Has("rpc") || !query.Has("rpc_socket") {
		t.Fatalf("query should remain unchanged for non-sqlite driver")
	}
}

func TestParseRPCConfigRequiresSocket(t *testing.T) {
	query := url.Values{
		"rpc": []string{"1"},
	}
	_, err := parseRPCConfig("sqlite3", &query)
	if err == nil {
		t.Fatalf("expected missing socket error")
	}
}
