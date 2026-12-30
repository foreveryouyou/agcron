// Package mysqlstore provides a MySQL-backed implementation of jobstore.Store.
// It is a drop-in replacement for the default Redis store, for teams that
// prefer keeping job definitions in a relational database.
package mysqlstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"

	// Register the MySQL driver.
	_ "github.com/go-sql-driver/mysql"

	"github.com/foreveryouyou/agcron/jobstore"
)

// Store is a MySQL implementation of jobstore.Store. Job definitions live in
// a single table, one row per job.
type Store struct {
	db    *sql.DB
	table string
}

// New wraps an existing *sql.DB. Caller owns the connection lifecycle.
// Example:
//
//	dsn := "user:pass@tcp(127.0.0.1:3306)/cron?parseTime=true&charset=utf8mb4"
//	db, _ := sql.Open("mysql", dsn)
//	store := mysqlstore.New(db, "cron_jobs")
func New(db *sql.DB, table string) *Store {
	if table == "" {
		table = "cron_jobs"
	}
	return &Store{db: db, table: table}
}

// Open opens a MySQL connection and returns a Store backed by it.
func Open(dsn string, table string) (*Store, error) {
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, fmt.Errorf("mysqlstore: open: %w", err)
	}
	return New(db, table), nil
}

// Ensure Store satisfies the jobstore.Store and jobstore.Pager interfaces at
// compile time.
var (
	_ jobstore.Store = (*Store)(nil)
	_ jobstore.Pager = (*Store)(nil)
)

// jobColumns is the single source of truth for the column order used by every
// SELECT and by scanJobRow.
const jobColumns = "id, name, type, schedule, with_seconds, enabled, singleton, func_name, func_param, http, shell"

// DDL is the recommended table schema for job definitions.
const DDL = `
CREATE TABLE IF NOT EXISTS cron_jobs (
    id           VARCHAR(128) NOT NULL,
    name         VARCHAR(255) NOT NULL DEFAULT '',
    type         VARCHAR(16)  NOT NULL,
    schedule     VARCHAR(128) NOT NULL,
    with_seconds TINYINT(1)   NOT NULL DEFAULT 0,
    enabled      TINYINT(1)   NOT NULL DEFAULT 1,
    singleton    TINYINT(1)   NOT NULL DEFAULT 0,
    func_name    VARCHAR(255) NOT NULL DEFAULT '',
    func_param   JSON         NULL,
    http         JSON         NULL,
    shell        JSON         NULL,
    PRIMARY KEY (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
`

// execDDL is the schema for the last-execution table. It is kept separate from
// cron_jobs so existing deployments are not forced to migrate their job table.
const execDDL = `
CREATE TABLE IF NOT EXISTS cron_executions (
    job_id       VARCHAR(128) NOT NULL,
    job_name     VARCHAR(255) NOT NULL DEFAULT '',
    instance     VARCHAR(255) NOT NULL DEFAULT '',
    started_at   DATETIME(3)  NOT NULL,
    finished_at  DATETIME(3)  NOT NULL,
    success      TINYINT(1)   NOT NULL DEFAULT 0,
    error        TEXT         NULL,
    http_status  INT          NOT NULL DEFAULT 0,
    result       TEXT         NULL,
    PRIMARY KEY (job_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
`

// addColumns lists columns introduced after the first release. Migrate adds
// them to pre-existing tables so older deployments keep working.
var addColumns = []struct {
	name string
	ddl  string
}{
	{"singleton", "singleton TINYINT(1) NOT NULL DEFAULT 0"},
	{"func_param", "func_param JSON NULL"},
	{"shell", "shell JSON NULL"},
}

var tableIdent = regexp.MustCompile(`^[A-Za-z0-9_]+$`)

// Migrate creates the job table (and the executions table) if they do not
// exist, then adds any column missing from an older deployment's job table.
func (s *Store) Migrate(ctx context.Context) error {
	if !tableIdent.MatchString(s.table) {
		return fmt.Errorf("mysqlstore: invalid table name %q", s.table)
	}
	// DDL documents the canonical cron_jobs schema; honour a custom table name
	// by substituting it (the name was validated above).
	ddl := strings.Replace(DDL, "cron_jobs", s.table, 1)
	if _, err := s.db.ExecContext(ctx, ddl); err != nil {
		return fmt.Errorf("mysqlstore: migrate jobs: %w", err)
	}
	if _, err := s.db.ExecContext(ctx, execDDL); err != nil {
		return fmt.Errorf("mysqlstore: migrate executions: %w", err)
	}
	for _, col := range addColumns {
		var n int
		err := s.db.QueryRowContext(ctx,
			"SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND COLUMN_NAME = ?",
			s.table, col.name).Scan(&n)
		if err != nil {
			return fmt.Errorf("mysqlstore: inspect column %s: %w", col.name, err)
		}
		if n == 0 {
			if _, err := s.db.ExecContext(ctx, "ALTER TABLE "+s.table+" ADD COLUMN "+col.ddl); err != nil {
				return fmt.Errorf("mysqlstore: add column %s: %w", col.name, err)
			}
		}
	}
	return nil
}

func (s *Store) List(ctx context.Context) (map[string]jobstore.JobDef, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT "+jobColumns+" FROM "+s.table)
	if err != nil {
		return nil, fmt.Errorf("mysqlstore: list: %w", err)
	}
	defer rows.Close()

	out := make(map[string]jobstore.JobDef)
	for rows.Next() {
		d, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		out[d.ID] = d
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("mysqlstore: list rows: %w", err)
	}
	return out, nil
}

// ListPage implements jobstore.Pager: filtering, sorting and paging are pushed
// down to SQL, so a large job table never has to be read into memory.
//
// The response mirrors the in-memory fallback in jobstore.AsPager: Total counts
// every job matching the query, while Jobs holds only the requested window.
func (s *Store) ListPage(ctx context.Context, opts jobstore.ListOptions) (jobstore.ListResult, error) {
	opts = opts.Normalize()

	// Sort column comes from a whitelist, never straight from user input.
	col := "name"
	if opts.SortBy == jobstore.SortByID {
		col = "id"
	}
	dir := "ASC"
	if opts.Desc {
		dir = "DESC"
	}

	var (
		where string
		args  []any
	)
	if q := strings.TrimSpace(opts.Query); q != "" {
		where = " WHERE (id LIKE ? OR name LIKE ?)"
		like := "%" + escapeLike(q) + "%"
		args = append(args, like, like)
	}

	// Total and the current window are two separate queries: keeping them apart
	// lets each backend choose the best index instead of scanning for the count.
	var total int
	if err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+s.table+where, args...).Scan(&total); err != nil {
		return jobstore.ListResult{}, fmt.Errorf("mysqlstore: count: %w", err)
	}

	// "id ASC" is a stable tie-breaker that matches jobstore.SortJobs, so paging
	// never skips or repeats a row when the primary column has duplicates.
	query := "SELECT " + jobColumns + " FROM " +
		s.table + where + " ORDER BY " + col + " " + dir + ", id ASC"
	pageArgs := args
	if opts.Limit > 0 {
		query += " LIMIT ? OFFSET ?"
		pageArgs = append(append([]any{}, args...), opts.Limit, opts.Offset)
	}

	rows, err := s.db.QueryContext(ctx, query, pageArgs...)
	if err != nil {
		return jobstore.ListResult{}, fmt.Errorf("mysqlstore: list page: %w", err)
	}
	defer rows.Close()

	capHint := opts.Limit
	if capHint < 0 {
		capHint = 0
	}
	out := make([]jobstore.JobDef, 0, capHint)
	for rows.Next() {
		d, err := scanJob(rows)
		if err != nil {
			return jobstore.ListResult{}, err
		}
		out = append(out, d)
	}
	if err := rows.Err(); err != nil {
		return jobstore.ListResult{}, fmt.Errorf("mysqlstore: list page rows: %w", err)
	}
	return jobstore.ListResult{Jobs: out, Total: total}, nil
}

func (s *Store) Get(ctx context.Context, id string) (jobstore.JobDef, bool, error) {
	row := s.db.QueryRowContext(ctx,
		"SELECT "+jobColumns+" FROM "+s.table+" WHERE id = ?", id)

	var d jobstore.JobDef
	err := scanJobRow(row, &d)
	if errors.Is(err, sql.ErrNoRows) {
		return jobstore.JobDef{}, false, nil
	}
	if err != nil {
		return jobstore.JobDef{}, false, err
	}
	return d, true, nil
}

func (s *Store) Put(ctx context.Context, d jobstore.JobDef) error {
	httpRaw, err := json.Marshal(d.HTTP)
	if err != nil {
		return fmt.Errorf("mysqlstore: marshal http: %w", err)
	}
	shellRaw, err := json.Marshal(d.Shell)
	if err != nil {
		return fmt.Errorf("mysqlstore: marshal shell: %w", err)
	}
	paramRaw, err := json.Marshal(d.FuncParam)
	if err != nil {
		return fmt.Errorf("mysqlstore: marshal func_param: %w", err)
	}

	_, err = s.db.ExecContext(ctx,
		`INSERT INTO `+s.table+`
		 (id, name, type, schedule, with_seconds, enabled, singleton, func_name, func_param, http, shell)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		 ON DUPLICATE KEY UPDATE
		 name = VALUES(name), type = VALUES(type), schedule = VALUES(schedule),
		 with_seconds = VALUES(with_seconds), enabled = VALUES(enabled),
		 singleton = VALUES(singleton), func_name = VALUES(func_name),
		 func_param = VALUES(func_param), http = VALUES(http), shell = VALUES(shell)`,
		d.ID, d.Name, string(d.Type), d.Schedule, d.WithSeconds, d.Enabled, d.Singleton,
		d.Func, paramRaw, httpRaw, shellRaw)
	if err != nil {
		return fmt.Errorf("mysqlstore: put %q: %w", d.ID, err)
	}
	return nil
}

func (s *Store) Delete(ctx context.Context, id string) error {
	_, err := s.db.ExecContext(ctx, "DELETE FROM "+s.table+" WHERE id = ?", id)
	if err != nil {
		return fmt.Errorf("mysqlstore: delete %q: %w", id, err)
	}
	return nil
}

func (s *Store) OnExecuted(ctx context.Context, rec jobstore.ExecutionRecord) error {
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO cron_executions
		 (job_id, job_name, instance, started_at, finished_at, success, error, http_status, result)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
		 ON DUPLICATE KEY UPDATE
		 job_name = VALUES(job_name), instance = VALUES(instance),
		 started_at = VALUES(started_at), finished_at = VALUES(finished_at),
		 success = VALUES(success), error = VALUES(error),
		 http_status = VALUES(http_status), result = VALUES(result)`,
		rec.JobID, rec.JobName, rec.Instance,
		rec.StartedAt, rec.FinishedAt, rec.Success, nullString(rec.Error),
		rec.HTTPStatus, nullString(rec.Result))
	if err != nil {
		return fmt.Errorf("mysqlstore: on_executed %q: %w", rec.JobID, err)
	}
	return nil
}

func (s *Store) LastExecution(ctx context.Context, jobID string) (jobstore.ExecutionRecord, bool, error) {
	row := s.db.QueryRowContext(ctx,
		`SELECT job_id, job_name, instance, started_at, finished_at, success, error, http_status, result
		 FROM cron_executions WHERE job_id = ?`, jobID)

	var (
		rec     jobstore.ExecutionRecord
		success bool
		errStr  sql.NullString
		resStr  sql.NullString
	)
	if err := row.Scan(&rec.JobID, &rec.JobName, &rec.Instance,
		&rec.StartedAt, &rec.FinishedAt, &success, &errStr, &rec.HTTPStatus, &resStr); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return jobstore.ExecutionRecord{}, false, nil
		}
		return jobstore.ExecutionRecord{}, false, fmt.Errorf("mysqlstore: last_execution %q: %w", jobID, err)
	}
	rec.Success = success
	rec.Error = errStr.String
	rec.Result = resStr.String
	return rec, true, nil
}

// nullString wraps a Go string into a sql.NullString (empty => NULL).
func nullString(s string) sql.NullString {
	return sql.NullString{String: s, Valid: s != ""}
}

// escapeLike escapes LIKE wildcards so a user-supplied keyword is matched
// literally, which keeps the SQL filter identical to jobstore.MatchJob.
// MySQL treats "\" as the default escape character, so no ESCAPE clause is
// needed.
func escapeLike(s string) string {
	return strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(s)
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanJob(rs rowScanner) (jobstore.JobDef, error) {
	var d jobstore.JobDef
	if err := scanJobRow(rs, &d); err != nil {
		return jobstore.JobDef{}, err
	}
	return d, nil
}

func scanJobRow(rs rowScanner, d *jobstore.JobDef) error {
	var (
		typ      string
		funcName string
		paramRaw []byte
		httpRaw  []byte
		shellRaw []byte
	)

	err := rs.Scan(&d.ID, &d.Name, &typ, &d.Schedule, &d.WithSeconds, &d.Enabled,
		&d.Singleton, &funcName, &paramRaw, &httpRaw, &shellRaw)
	if err != nil {
		return err // callers translate sql.ErrNoRows into ok=false
	}

	d.Type = jobstore.JobType(typ)
	d.Func = funcName

	// A NULL JSON column surfaces as an empty byte slice; JSON `null` unmarshals
	// to the zero value of HTTPConfig/ShellConfig. Either way we end up with a
	// sane default.
	if len(paramRaw) > 0 {
		if err := json.Unmarshal(paramRaw, &d.FuncParam); err != nil {
			return fmt.Errorf("mysqlstore: unmarshal func_param: %w", err)
		}
	}
	if len(httpRaw) > 0 {
		if err := json.Unmarshal(httpRaw, &d.HTTP); err != nil {
			return fmt.Errorf("mysqlstore: unmarshal http: %w", err)
		}
	}
	if len(shellRaw) > 0 {
		if err := json.Unmarshal(shellRaw, &d.Shell); err != nil {
			return fmt.Errorf("mysqlstore: unmarshal shell: %w", err)
		}
	}
	return nil
}
