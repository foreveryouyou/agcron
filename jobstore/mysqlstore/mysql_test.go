package mysqlstore

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

func TestSchemaDefaultPrefix(t *testing.T) {
	jobs, execs, hist, err := Schema("")
	if err != nil {
		t.Fatalf("Schema: %v", err)
	}
	for _, tc := range []struct {
		name, ddl, table string
	}{
		{"jobs", jobs, "ag_cron_jobs"},
		{"executions", execs, "ag_cron_executions"},
		{"history", hist, "ag_cron_execution_history"},
	} {
		if !strings.Contains(tc.ddl, "CREATE TABLE IF NOT EXISTS "+tc.table+" (") {
			t.Fatalf("%s DDL does not create %s", tc.name, tc.table)
		}
		if !strings.Contains(tc.ddl, "COMMENT='"+tc.table+":") {
			t.Fatalf("%s DDL missing table comment with name %s", tc.name, tc.table)
		}
	}
	if !strings.Contains(jobs, "AUTO_INCREMENT") || !strings.Contains(jobs, "UNIQUE KEY uk_job_id (job_id)") {
		t.Fatal("jobs DDL missing surrogate primary key or job_id unique key")
	}
	for _, col := range []string{"created_at", "updated_at"} {
		if !strings.Contains(jobs, col) {
			t.Fatalf("jobs DDL missing column %s", col)
		}
	}
}

func TestSchemaCustomPrefix(t *testing.T) {
	jobs, execs, hist, err := Schema("app_")
	if err != nil {
		t.Fatalf("Schema: %v", err)
	}
	for _, tc := range []struct {
		name, ddl, table string
	}{
		{"jobs", jobs, "app_cron_jobs"},
		{"executions", execs, "app_cron_executions"},
		{"history", hist, "app_cron_execution_history"},
	} {
		if !strings.Contains(tc.ddl, "CREATE TABLE IF NOT EXISTS "+tc.table+" (") {
			t.Fatalf("%s DDL does not create %s", tc.name, tc.table)
		}
		if strings.Contains(tc.ddl, "ag_cron_") {
			t.Fatalf("%s DDL leaked default prefix", tc.name)
		}
	}
}

func TestSchemaRejectsInvalidPrefix(t *testing.T) {
	if _, _, _, err := Schema("bad;DROP TABLE x;"); err == nil {
		t.Fatal("invalid prefix must be rejected")
	}
	if err := New(nil, WithPrefix("bad;DROP TABLE x;")).Migrate(context.Background()); err == nil {
		t.Fatal("invalid prefix must fail before any SQL runs")
	}
}

func TestSchemaHistoryPartitionedByMonth(t *testing.T) {
	_, _, hist, err := Schema("")
	if err != nil {
		t.Fatalf("Schema: %v", err)
	}
	if !strings.Contains(hist, "PARTITION BY RANGE (MONTH(created_at))") {
		t.Fatal("history DDL missing monthly range partitioning")
	}
	for i := 1; i <= 12; i++ {
		p := fmt.Sprintf("PARTITION p%02d VALUES LESS THAN", i)
		if !strings.Contains(hist, p) {
			t.Fatalf("history DDL missing %s", p)
		}
	}
	if !strings.Contains(hist, "PARTITION pmax VALUES LESS THAN MAXVALUE") {
		t.Fatal("history DDL missing pmax catch-all partition")
	}
	if strings.Contains(hist, "PRIMARY KEY") {
		t.Fatal("history table must not define a primary key")
	}
}

func TestJobColumnsMatchScannerOrder(t *testing.T) {
	want := []string{"job_id", "name", "type", "schedule", "with_seconds", "enabled",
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
