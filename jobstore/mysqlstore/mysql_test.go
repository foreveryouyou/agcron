package mysqlstore

import (
	"strings"
	"testing"
)

func TestDDLUsesFixedTableNames(t *testing.T) {
	if !strings.Contains(DDL, "CREATE TABLE IF NOT EXISTS "+jobsTable) {
		t.Fatalf("DDL does not create %s: %s", jobsTable, DDL)
	}
	if !strings.Contains(execDDL, "CREATE TABLE IF NOT EXISTS "+execTable) {
		t.Fatalf("execDDL does not create %s: %s", execTable, execDDL)
	}
	if jobsTable == execTable {
		t.Fatal("job and execution tables must differ")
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
