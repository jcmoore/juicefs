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
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	rpcSocketEnv      = "JUICEFS_RPC_SOCKET"
	rpcTimeoutEnv     = "JUICEFS_RPC_TIMEOUT_MS"
	rpcTokenEnv       = "JUICEFS_RPC_TOKEN"
	defaultRPCTimeout = 15 * time.Second
)

type rpcConfig struct {
	enabled bool
	socket  string
	timeout time.Duration
	token   string
	volume  string
}

func parseRPCConfig(driver string, query *url.Values) (rpcConfig, error) {
	cfg := rpcConfig{timeout: defaultRPCTimeout}
	if driver != "sqlite3" || query == nil {
		return cfg, nil
	}

	rawEnabled := query.Get("rpc")
	if rawEnabled != "" {
		query.Del("rpc")
		v, err := strconv.ParseBool(rawEnabled)
		if err != nil {
			return cfg, fmt.Errorf("parse rpc: %w", err)
		}
		cfg.enabled = v
	}

	cfg.socket = strings.TrimSpace(query.Get("rpc_socket"))
	query.Del("rpc_socket")

	cfg.token = query.Get("rpc_token")
	query.Del("rpc_token")

	cfg.volume = query.Get("rpc_volume")
	query.Del("rpc_volume")

	timeoutValue := query.Get("rpc_timeout_ms")
	query.Del("rpc_timeout_ms")

	if !cfg.enabled {
		return cfg, nil
	}

	if cfg.socket == "" {
		cfg.socket = strings.TrimSpace(os.Getenv(rpcSocketEnv))
	}
	if cfg.socket == "" {
		return cfg, fmt.Errorf("rpc mode enabled but socket is empty; set rpc_socket or %s", rpcSocketEnv)
	}

	if cfg.token == "" {
		cfg.token = os.Getenv(rpcTokenEnv)
	}

	if timeoutValue == "" {
		timeoutValue = os.Getenv(rpcTimeoutEnv)
	}
	if timeoutValue != "" {
		ms, err := strconv.Atoi(timeoutValue)
		if err != nil {
			return cfg, fmt.Errorf("parse rpc timeout: %w", err)
		}
		if ms > 0 {
			cfg.timeout = time.Duration(ms) * time.Millisecond
		}
	}
	if cfg.timeout <= 0 {
		cfg.timeout = defaultRPCTimeout
	}
	return cfg, nil
}

func stripLocalGraftKeys(query *url.Values) {
	if query == nil {
		return
	}
	for _, key := range []string{
		"graft",
		"graft_extension_path",
		"graft_push_timeout_ms",
		"graft_tag",
	} {
		query.Del(key)
	}
}
