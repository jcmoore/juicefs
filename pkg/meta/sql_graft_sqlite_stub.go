//go:build nosqlite
// +build nosqlite

package meta

import "fmt"

func registerSQLiteGraftDriver(cfg graftConfig) (string, error) {
	return "", fmt.Errorf("graft mode requires sqlite support")
}
