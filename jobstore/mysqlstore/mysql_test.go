package mysqlstore

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/foreveryouyou/agcron/jobstore"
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

func TestSchemaHistoryPartitionedByColumns(t *testing.T) {
	now := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
	_, _, hist, err := SchemaAt("ag_", now, 3)
	if err != nil {
		t.Fatalf("SchemaAt: %v", err)
	}
	if !strings.Contains(hist, "PARTITION BY RANGE COLUMNS (created_at)") {
		t.Fatal("history DDL missing RANGE COLUMNS partitioning")
	}
	if strings.Contains(hist, "MONTH(created_at)") {
		t.Fatal("history DDL still uses MONTH() partitioning")
	}
	for _, want := range []string{
		"PARTITION p202610 VALUES LESS THAN ('2026-11-01 00:00:00.000')",
		"PARTITION p202611 VALUES LESS THAN ('2026-12-01 00:00:00.000')",
		"PARTITION p202612 VALUES LESS THAN ('2027-01-01 00:00:00.000')",
		"PARTITION p202701 VALUES LESS THAN ('2027-02-01 00:00:00.000')",
		"PARTITION pmax VALUES LESS THAN MAXVALUE",
	} {
		if !strings.Contains(hist, want) {
			t.Fatalf("history DDL missing %q", want)
		}
	}
	if strings.Contains(hist, "PRIMARY KEY") {
		t.Fatal("history table must not define a primary key")
	}
}

func TestTargetPartitions(t *testing.T) {
	cases := []struct {
		name   string
		now    time.Time
		retain int
		want   []string
	}{
		{
			name:   "cross year",
			now:    time.Date(2027, 1, 5, 0, 0, 0, 0, time.UTC),
			retain: 3,
			want:   []string{"p202611", "p202612", "p202701", "p202702"},
		},
		{
			name:   "single month plus future buffer",
			now:    time.Date(2026, 12, 30, 0, 0, 0, 0, time.UTC),
			retain: 1,
			want:   []string{"p202612", "p202701"},
		},
		{
			name:   "non-positive falls back to default",
			now:    time.Date(2026, 12, 30, 0, 0, 0, 0, time.UTC),
			retain: 0,
			want:   []string{"p202610", "p202611", "p202612", "p202701"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var got []string
			for _, p := range targetPartitions(tc.now, tc.retain) {
				got = append(got, p.name)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("targetPartitions = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestMaintenancePlan(t *testing.T) {
	dec := time.Date(2026, 12, 30, 0, 0, 0, 0, time.UTC)
	jan := time.Date(2027, 1, 5, 0, 0, 0, 0, time.UTC)
	initial := []string{"p202610", "p202611", "p202612", "p202701", "pmax"}

	add, drop, err := maintenancePlan([]string{"pmax"}, dec, 3)
	if err != nil {
		t.Fatalf("empty table: %v", err)
	}
	if len(add) != 4 || len(drop) != 0 {
		t.Fatalf("empty table: add=%v drop=%v", add, drop)
	}

	add, drop, err = maintenancePlan(initial, dec, 3)
	if err != nil || len(add) != 0 || len(drop) != 0 {
		t.Fatalf("idempotent: add=%v drop=%v err=%v", add, drop, err)
	}

	advanced := append([]string{}, initial...)
	add, drop, err = maintenancePlan(advanced, jan, 3)
	if err != nil {
		t.Fatalf("roll forward: %v", err)
	}
	if len(add) != 1 || add[0].name != "p202702" {
		t.Fatalf("roll forward add = %v, want [p202702]", add)
	}
	if !reflect.DeepEqual(drop, []string{"p202610"}) {
		t.Fatalf("roll forward drop = %v, want [p202610]", drop)
	}

	if _, _, err := maintenancePlan([]string{"p202612"}, dec, 3); err == nil {
		t.Fatal("missing pmax must be rejected")
	}

	// A future partition (e.g. from a clock rollback) is preserved.
	withFuture := append(append([]string{}, initial...), "p202702")
	_, drop, err = maintenancePlan(withFuture, dec, 3)
	if err != nil || len(drop) != 0 {
		t.Fatalf("future partition should be kept: drop=%v err=%v", drop, err)
	}
}

func TestWithHistoryRetention(t *testing.T) {
	if got := New(nil).retention; got != DefaultHistoryRetention {
		t.Fatalf("default retention = %d, want %d", got, DefaultHistoryRetention)
	}
	if got := New(nil, WithHistoryRetention(6)).retention; got != 6 {
		t.Fatalf("retention = %d, want 6", got)
	}
	if got := New(nil, WithHistoryRetention(0)).retention; got != DefaultHistoryRetention {
		t.Fatalf("zero retention = %d, want default", got)
	}
	if err := New(nil, WithPrefix("bad;DROP TABLE x;")).MaintainPartitions(context.Background(), time.Now()); err == nil {
		t.Fatal("invalid prefix must fail before any SQL runs")
	}
}

func TestHistoryOptionsNormalize(t *testing.T) {
	if got := (jobstore.HistoryOptions{}).Normalize().Limit; got != jobstore.DefaultHistoryLimit {
		t.Fatalf("zero limit = %d, want %d", got, jobstore.DefaultHistoryLimit)
	}
	if got := (jobstore.HistoryOptions{Limit: -5}).Normalize().Limit; got != jobstore.DefaultHistoryLimit {
		t.Fatalf("negative limit = %d, want %d", got, jobstore.DefaultHistoryLimit)
	}
	if got := (jobstore.HistoryOptions{Limit: 100000}).Normalize().Limit; got != jobstore.MaxHistoryLimit {
		t.Fatalf("huge limit = %d, want %d", got, jobstore.MaxHistoryLimit)
	}
}

func TestExecutionHistoryRejectsInvalidPrefix(t *testing.T) {
	s := New(nil, WithPrefix("bad;DROP TABLE x;"))
	if _, err := s.ExecutionHistory(context.Background(), "job-1", jobstore.HistoryOptions{}); err == nil {
		t.Fatal("invalid prefix must fail before any SQL runs")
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
