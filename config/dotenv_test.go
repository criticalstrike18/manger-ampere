package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadDotEnv(t *testing.T) {
	dir := t.TempDir()
	envPath := filepath.Join(dir, ".env")
	content := "# comment\nAUTH_TOKEN=\"from-file\"\nexport AMPERE_GRPC_PORT=55051\nDATABASE_URL='postgres://u:p@localhost/db'\n"
	if err := os.WriteFile(envPath, []byte(content), 0600); err != nil {
		t.Fatalf("write .env: %v", err)
	}

	t.Setenv("AMPERE_GRPC_PORT", "60000")
	_ = os.Unsetenv("AUTH_TOKEN")
	_ = os.Unsetenv("DATABASE_URL")
	t.Cleanup(func() {
		_ = os.Unsetenv("AUTH_TOKEN")
		_ = os.Unsetenv("DATABASE_URL")
	})

	loadDotEnv(envPath)

	if got := os.Getenv("AUTH_TOKEN"); got != "from-file" {
		t.Errorf("expected AUTH_TOKEN='from-file', got %q", got)
	}
	if got := os.Getenv("DATABASE_URL"); got != "postgres://u:p@localhost/db" {
		t.Errorf("expected single-quoted DATABASE_URL parsed, got %q", got)
	}
	if got := os.Getenv("AMPERE_GRPC_PORT"); got != "60000" {
		t.Errorf("expected existing OS env var to win (60000), got %q", got)
	}
}
