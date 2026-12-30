package mysqlstore

import (
	"context"
	"strings"
	"testing"
)

func TestMigrateRejectsInvalidTable(t *testing.T) {
	s := New(nil, "cron_jobs; DROP TABLE users")
	if err := s.Migrate(context.Background()); err == nil {
		t.Fatal("invalid table name must be rejected before any SQL runs")
	}
}

func TestDDLHonoursCustomTable(t *testing.T) {
	ddl := strings.Replace(DDL, "cron_jobs", "my_jobs", 1)
	if !strings.Contains(ddl, "CREATE TABLE IF NOT EXISTS my_jobs") {
		t.Fatalf("custom table name not applied: %s", ddl)
	}
	for _, col := range []string{"singleton", "func_param", "shell", "http"} {
		if !strings.Contains(ddl, col) {
			t.Fatalf("DDL missing column %s", col)
		}
	}
}

func TestJobColumnsMatchScannerOrder(t *testing.T) {
	want := []string{"id", "name", "type", "schedule", "with_seconds", "enabled",
		"singleton", "func_name", "func_param", "http", "shell"}
	got := strings.Split(jobColumns, ", ")
	if len(got) != len(want) {
		t.Fatalf("jobColumns has %d columns, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("column %d = %s, want %s", i, got[i], want[i])
		}
	}
}
