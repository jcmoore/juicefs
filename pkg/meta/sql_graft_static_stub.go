//go:build !nosqlite && !graftstatic
// +build !nosqlite,!graftstatic

package meta

import "fmt"

func trySQLiteGraftStaticInit() error {
	return fmt.Errorf("graft static init is not enabled in this build (use -tags graftstatic)")
}
