package migration_test

import (
	"path/filepath"
	"testing"

	"numaweft/service"
)

func checkpointPath(t *testing.T) string {
	t.Helper()
	return filepath.Join(t.TempDir(), "state.json")
}

func serviceReopen(t *testing.T, path string) (*service.Service, error) {
	t.Helper()
	return service.Reopen(path)
}
