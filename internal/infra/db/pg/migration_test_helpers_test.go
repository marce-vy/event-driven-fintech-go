package pg

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

const outboxMigrationBaseName = "0003_outbox_storage_foundation"

func repoRoot(t *testing.T) string {
	t.Helper()

	_, filename, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("failed to resolve test file path")
	}

	return filepath.Clean(filepath.Join(filepath.Dir(filename), "..", "..", "..", ".."))
}

func readMigrationFile(t *testing.T, name string) string {
	t.Helper()

	path := filepath.Join(repoRoot(t), "migrations", name)
	content, err := osReadFile(path)
	if err != nil {
		t.Fatalf("read migration %s: %v", path, err)
	}

	return string(content)
}

func normalizeSQL(sql string) string {
	return strings.Join(strings.Fields(strings.ToLower(sql)), " ")
}

func requireSQLContains(t *testing.T, sql, snippet string) {
	t.Helper()

	if !strings.Contains(normalizeSQL(sql), normalizeSQL(snippet)) {
		t.Fatalf("expected SQL to contain snippet:\n%s\n\nfull SQL:\n%s", snippet, sql)
	}
}

func osReadFile(path string) ([]byte, error) {
	return os.ReadFile(path)
}
