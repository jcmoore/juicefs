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
	"crypto/sha256"
	"encoding/hex"
	stderrors "errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	flockpkg "github.com/gofrs/flock"
)

const (
	graftExtensionPathEnv = "JUICEFS_GRAFT_EXTENSION_PATH"
	graftPushTimeoutEnv   = "JUICEFS_GRAFT_PUSH_TIMEOUT_MS"
	defaultGraftPushTTL   = 15 * time.Second
)

type graftConfig struct {
	enabled       bool
	extensionPath string
	pushTimeout   time.Duration
	tag           string
}

type graftProcessLock interface {
	Unlock() error
}

type fileGraftProcessLock struct {
	lock *flockpkg.Flock
}

func (l *fileGraftProcessLock) Unlock() error {
	return l.lock.Unlock()
}

func parseGraftConfig(driver string, query *url.Values) (graftConfig, error) {
	cfg := graftConfig{
		pushTimeout: defaultGraftPushTTL,
	}
	if driver != "sqlite3" || query == nil {
		return cfg, nil
	}

	if raw := query.Get("graft"); raw != "" {
		query.Del("graft")
		v, err := strconv.ParseBool(raw)
		if err != nil {
			return cfg, fmt.Errorf("parse graft: %w", err)
		}
		cfg.enabled = v
	}
	if strings.EqualFold(query.Get("vfs"), "graft") {
		cfg.enabled = true
	}

	if v := query.Get("graft_extension_path"); v != "" {
		query.Del("graft_extension_path")
		cfg.extensionPath = v
	}
	if cfg.extensionPath == "" {
		cfg.extensionPath = os.Getenv(graftExtensionPathEnv)
	}

	if v := query.Get("graft_tag"); v != "" {
		query.Del("graft_tag")
		cfg.tag = v
		cfg.enabled = true
	}

	if v := query.Get("graft_push_timeout_ms"); v != "" {
		query.Del("graft_push_timeout_ms")
		ms, err := strconv.Atoi(v)
		if err != nil {
			return cfg, fmt.Errorf("parse graft_push_timeout_ms: %w", err)
		}
		if ms > 0 {
			cfg.pushTimeout = time.Duration(ms) * time.Millisecond
		}
	} else if v := os.Getenv(graftPushTimeoutEnv); v != "" {
		ms, err := strconv.Atoi(v)
		if err != nil {
			return cfg, fmt.Errorf("parse %s: %w", graftPushTimeoutEnv, err)
		}
		if ms > 0 {
			cfg.pushTimeout = time.Duration(ms) * time.Millisecond
		}
	}
	return cfg, nil
}

func acquireGraftProcessLock(key string) (graftProcessLock, error) {
	sum := sha256.Sum256([]byte(key))
	hexKey := hex.EncodeToString(sum[:8])
	lockPath := filepath.Join(os.TempDir(), "juicefs-graft-"+hexKey+".lock")
	lock := flockpkg.New(lockPath)

	locked, err := lock.TryLock()
	if err != nil {
		return nil, fmt.Errorf("acquire graft process lock %s: %w", lockPath, err)
	}
	if !locked {
		return nil, fmt.Errorf("graft mode requires a single active metadata process, lock busy: %s", lockPath)
	}
	return &fileGraftProcessLock{lock: lock}, nil
}

func (m *dbMeta) releaseGraftProcessLock() {
	if m.graftLock == nil {
		return
	}
	if err := m.graftLock.Unlock(); err != nil {
		logger.Warnf("release graft process lock: %s", err)
	}
	m.graftLock = nil
}

func (m *dbMeta) runGraftPushGate() error {
	if !m.graft.enabled {
		return nil
	}

	timeout := m.graft.pushTimeout
	if timeout <= 0 {
		timeout = defaultGraftPushTTL
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	execPush := m.graftPushExec
	if execPush == nil {
		execPush = func(ctx context.Context) error {
			done := make(chan error, 1)
			go func() {
				rows, err := m.db.Query("PRAGMA graft_push;")
				if err != nil {
					done <- err
					return
				}
				if len(rows) == 0 {
					done <- fmt.Errorf("graft_push returned no rows; graft extension may be unavailable")
					return
				}
				done <- nil
			}()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case err := <-done:
				return err
			}
		}
	}

	err := execPush(ctx)
	if stderrors.Is(err, context.DeadlineExceeded) || stderrors.Is(ctx.Err(), context.DeadlineExceeded) {
		return fmt.Errorf("graft push gate timed out after %s: %w", timeout, context.DeadlineExceeded)
	}
	if err != nil {
		return fmt.Errorf("graft push gate failed: %w", err)
	}
	return nil
}
