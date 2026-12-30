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

const (
	// DefaultPrefix is prepended to every table name when no prefix is given.
	DefaultPrefix = "ag_"
	// jobSuffix, execSuffix and historySuffix are the fixed table suffixes.
	jobSuffix     = "cron_jobs"
	execSuffix    = "cron_executions"
	historySuffix = "cron_execution_history"
)

var prefixIdent = regexp.MustCompile(`^[A-Za-z0-9_]*$`)

// Option configures a Store.
type Option func(*Store)

// WithPrefix sets the table-name prefix (e.g. "ag_" gives ag_cron_jobs,
// ag_cron_executions and ag_cron_execution_history). An empty prefix falls
// back to DefaultPrefix. An invalid prefix is rejected with an error on every
// Store operation rather than being interpolated into SQL.
func WithPrefix(prefix string) Option {
	return func(s *Store) {
		if prefix == "" {
			prefix = DefaultPrefix
		}
		if !prefixIdent.MatchString(prefix) {
			s.prefixErr = fmt.Errorf("mysqlstore: invalid table prefix %q", prefix)
			return
		}
		s.prefix = prefix
		s.jobsTable = prefix + jobSuffix
		s.execTable = prefix + execSuffix
		s.historyTable = prefix + historySuffix
	}
}

// Store is a MySQL implementation of jobstore.Store. Job definitions live in
// <prefix>cron_jobs, last-execution records in <prefix>cron_executions and
// execution history in <prefix>cron_execution_history.
type Store struct {
	db           *sql.DB
	prefix       string
	jobsTable    string
	execTable    string
	historyTable string
	prefixErr    error
}

// New wraps an existing *sql.DB. Caller owns the connection lifecycle.
// Example:
//
//	dsn := "user:pass@tcp(127.0.0.1:3306)/cron?parseTime=true&charset=utf8mb4"
//	db, _ := sql.Open("mysql", dsn)
//	store := mysqlstore.New(db)                                // ag_* tables
//	store := mysqlstore.New(db, mysqlstore.WithPrefix("app_")) // app_* tables
func New(db *sql.DB, opts ...Option) *Store {
	s := &Store{db: db}
	WithPrefix(DefaultPrefix)(s)
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s
}

// Open opens a MySQL connection and returns a Store backed by it.
func Open(dsn string, opts ...Option) (*Store, error) {
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, fmt.Errorf("mysqlstore: open: %w", err)
	}
	return New(db, opts...), nil
}

// Ensure Store satisfies the jobstore.Store and jobstore.Pager interfaces at
// compile time.
var (
	_ jobstore.Store = (*Store)(nil)
	_ jobstore.Pager = (*Store)(nil)
)

// jobColumns is the single source of truth for the column order used by every
// SELECT and by scanJobRow. The surrogate id and timestamp columns are managed
// by MySQL and are not part of JobDef.
const jobColumns = "job_id, name, type, schedule, with_seconds, enabled, singleton, func_name, func_param, http, shell"

// Schema returns the CREATE TABLE statements for the given prefix. An empty
// prefix falls back to DefaultPrefix. It returns an error for an invalid prefix
// so callers can preview the exact DDL that Migrate will execute.
func Schema(prefix string) (jobs, executions, history string, err error) {
	if prefix == "" {
		prefix = DefaultPrefix
	}
	if !prefixIdent.MatchString(prefix) {
		return "", "", "", fmt.Errorf("mysqlstore: invalid table prefix %q", prefix)
	}
	jobsTbl := prefix + jobSuffix
	execTbl := prefix + execSuffix
	histTbl := prefix + historySuffix

	jobs = fmt.Sprintf(`
CREATE TABLE IF NOT EXISTS %s (
    id           BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    job_id       VARCHAR(128) NOT NULL,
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
    created_at   DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at   DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    PRIMARY KEY (id),
    UNIQUE KEY uk_job_id (job_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='%s: job definitions';
`, jobsTbl, jobsTbl)

	executions = fmt.Sprintf(`
CREATE TABLE IF NOT EXISTS %s (
    job_id       VARCHAR(128) NOT NULL,
    job_name     VARCHAR(255) NOT NULL DEFAULT '',
    instance     VARCHAR(255) NOT NULL DEFAULT '',
    started_at   DATETIME(3)  NOT NULL,
    finished_at  DATETIME(3)  NOT NULL,
    success      TINYINT(1)   NOT NULL DEFAULT 0,
    error        TEXT         NULL,
    http_status  INT          NOT NULL DEFAULT 0,
    result       TEXT         NULL,
    created_at   DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (job_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='%s: last execution per job';
`, execTbl, execTbl)

	history = fmt.Sprintf(`
CREATE TABLE IF NOT EXISTS %s (
    job_id       VARCHAR(128) NOT NULL,
    job_name     VARCHAR(255) NOT NULL DEFAULT '',
    instance     VARCHAR(255) NOT NULL DEFAULT '',
    started_at   DATETIME(3)  NOT NULL,
    finished_at  DATETIME(3)  NOT NULL,
    success      TINYINT(1)   NOT NULL DEFAULT 0,
    error        TEXT         NULL,
    http_status  INT          NOT NULL DEFAULT 0,
    result       TEXT         NULL,
    created_at   DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    KEY idx_job_created (job_id, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='%s: execution history'
PARTITION BY RANGE (MONTH(created_at)) (
    PARTITION p01 VALUES LESS THAN (2),
    PARTITION p02 VALUES LESS THAN (3),
    PARTITION p03 VALUES LESS THAN (4),
    PARTITION p04 VALUES LESS THAN (5),
    PARTITION p05 VALUES LESS THAN (6),
    PARTITION p06 VALUES LESS THAN (7),
    PARTITION p07 VALUES LESS THAN (8),
    PARTITION p08 VALUES LESS THAN (9),
    PARTITION p09 VALUES LESS THAN (10),
    PARTITION p10 VALUES LESS THAN (11),
    PARTITION p11 VALUES LESS THAN (12),
    PARTITION p12 VALUES LESS THAN (13),
    PARTITION pmax VALUES LESS THAN MAXVALUE
);
`, histTbl, histTbl)
	return jobs, executions, history, nil
}

// Migrate creates the job, last-execution and history tables if they do not
// exist. Table names and columns are fixed by Schema for the configured prefix.
func (s *Store) Migrate(ctx context.Context) error {
	if s.prefixErr != nil {
		return s.prefixErr
	}
	jobsDDL, execDDL, historyDDL, err := Schema(s.prefix)
	if err != nil {
		return err
	}
	if _, err := s.db.ExecContext(ctx, jobsDDL); err != nil {
		return fmt.Errorf("mysqlstore: migrate jobs: %w", err)
	}
	if _, err := s.db.ExecContext(ctx, execDDL); err != nil {
		return fmt.Errorf("mysqlstore: migrate executions: %w", err)
	}
	if _, err := s.db.ExecContext(ctx, historyDDL); err != nil {
		return fmt.Errorf("mysqlstore: migrate execution history: %w", err)
	}
	return nil
}

func (s *Store) List(ctx context.Context) (map[string]jobstore.JobDef, error) {
	if s.prefixErr != nil {
		return nil, s.prefixErr
	}
	rows, err := s.db.QueryContext(ctx, "SELECT "+jobColumns+" FROM "+s.jobsTable)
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
	if s.prefixErr != nil {
		return jobstore.ListResult{}, s.prefixErr
	}
	opts = opts.Normalize()

	// Sort column comes from a whitelist, never straight from user input.
	col := "name"
	if opts.SortBy == jobstore.SortByID {
		col = "job_id"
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
		where = " WHERE (job_id LIKE ? OR name LIKE ?)"
		like := "%" + escapeLike(q) + "%"
		args = append(args, like, like)
	}

	// Total and the current window are two separate queries: keeping them apart
	// lets each backend choose the best index instead of scanning for the count.
	var total int
	if err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+s.jobsTable+where, args...).Scan(&total); err != nil {
		return jobstore.ListResult{}, fmt.Errorf("mysqlstore: count: %w", err)
	}

	// "job_id ASC" is a stable tie-breaker that matches jobstore.SortJobs, so
	// paging never skips or repeats a row when the primary column has duplicates.
	query := "SELECT " + jobColumns + " FROM " +
		s.jobsTable + where + " ORDER BY " + col + " " + dir + ", job_id ASC"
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
	if s.prefixErr != nil {
		return jobstore.JobDef{}, false, s.prefixErr
	}
	row := s.db.QueryRowContext(ctx,
		"SELECT "+jobColumns+" FROM "+s.jobsTable+" WHERE job_id = ?", id)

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
	if s.prefixErr != nil {
		return s.prefixErr
	}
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
		`INSERT INTO `+s.jobsTable+`
		 (job_id, name, type, schedule, with_seconds, enabled, singleton, func_name, func_param, http, shell)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		 ON DUPLICATE KEY UPDATE
		 name = VALUES(name), type = VALUES(type), schedule = VALUES(schedule),
		 with_seconds = VALUES(with_seconds), enabled = VALUES(enabled),
		 singleton = VALUES(singleton), func_name = VALUES(func_name),
		 func_param = VALUES(func_param), http = VALUES(http), shell = VALUES(shell),
		 updated_at = CURRENT_TIMESTAMP(3)`,
		d.ID, d.Name, string(d.Type), d.Schedule, d.WithSeconds, d.Enabled, d.Singleton,
		d.Func, paramRaw, httpRaw, shellRaw)
	if err != nil {
		return fmt.Errorf("mysqlstore: put %q: %w", d.ID, err)
	}
	return nil
}

func (s *Store) Delete(ctx context.Context, id string) error {
	if s.prefixErr != nil {
		return s.prefixErr
	}
	_, err := s.db.ExecContext(ctx, "DELETE FROM "+s.jobsTable+" WHERE job_id = ?", id)
	if err != nil {
		return fmt.Errorf("mysqlstore: delete %q: %w", id, err)
	}
	return nil
}

// OnExecuted writes the latest result to <prefix>cron_executions (overwrite)
// and appends a row to the monthly-partitioned <prefix>cron_execution_history
// in the same transaction, so the two views never diverge.
func (s *Store) OnExecuted(ctx context.Context, rec jobstore.ExecutionRecord) error {
	if s.prefixErr != nil {
		return s.prefixErr
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("mysqlstore: begin on_executed: %w", err)
	}
	defer tx.Rollback()

	_, err = tx.ExecContext(ctx,
		`INSERT INTO `+s.execTable+`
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
	// created_at defaults to CURRENT_TIMESTAMP(3) and is the partition key.
	_, err = tx.ExecContext(ctx,
		`INSERT INTO `+s.historyTable+`
		 (job_id, job_name, instance, started_at, finished_at, success, error, http_status, result)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		rec.JobID, rec.JobName, rec.Instance,
		rec.StartedAt, rec.FinishedAt, rec.Success, nullString(rec.Error),
		rec.HTTPStatus, nullString(rec.Result))
	if err != nil {
		return fmt.Errorf("mysqlstore: on_executed history %q: %w", rec.JobID, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("mysqlstore: commit on_executed %q: %w", rec.JobID, err)
	}
	return nil
}

func (s *Store) LastExecution(ctx context.Context, jobID string) (jobstore.ExecutionRecord, bool, error) {
	if s.prefixErr != nil {
		return jobstore.ExecutionRecord{}, false, s.prefixErr
	}
	row := s.db.QueryRowContext(ctx,
		`SELECT job_id, job_name, instance, started_at, finished_at, success, error, http_status, result, created_at
		 FROM `+s.execTable+` WHERE job_id = ?`, jobID)

	rec, err := scanExecution(row)
	if errors.Is(err, sql.ErrNoRows) {
		return jobstore.ExecutionRecord{}, false, nil
	}
	if err != nil {
		return jobstore.ExecutionRecord{}, false, fmt.Errorf("mysqlstore: last_execution %q: %w", jobID, err)
	}
	return rec, true, nil
}

// ExecutionHistory returns a job's execution records, newest first. Since/Until
// bound created_at so MySQL can prune the monthly partitions.
func (s *Store) ExecutionHistory(ctx context.Context, jobID string, opts jobstore.HistoryOptions) ([]jobstore.ExecutionRecord, error) {
	if s.prefixErr != nil {
		return nil, s.prefixErr
	}
	opts = opts.Normalize()

	query := `SELECT job_id, job_name, instance, started_at, finished_at, success, error, http_status, result, created_at
		 FROM ` + s.historyTable + ` WHERE job_id = ?`
	args := []any{jobID}
	if !opts.Since.IsZero() {
		query += " AND created_at >= ?"
		args = append(args, opts.Since)
	}
	if !opts.Until.IsZero() {
		query += " AND created_at <= ?"
		args = append(args, opts.Until)
	}
	query += " ORDER BY created_at DESC LIMIT ?"
	args = append(args, opts.Limit)

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("mysqlstore: execution history %q: %w", jobID, err)
	}
	defer rows.Close()

	out := make([]jobstore.ExecutionRecord, 0, opts.Limit)
	for rows.Next() {
		rec, err := scanExecution(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("mysqlstore: execution history rows %q: %w", jobID, err)
	}
	return out, nil
}

func scanExecution(rs rowScanner) (jobstore.ExecutionRecord, error) {
	var (
		rec     jobstore.ExecutionRecord
		success bool
		errStr  sql.NullString
		resStr  sql.NullString
	)
	if err := rs.Scan(&rec.JobID, &rec.JobName, &rec.Instance,
		&rec.StartedAt, &rec.FinishedAt, &success, &errStr, &rec.HTTPStatus, &resStr, &rec.CreatedAt); err != nil {
		return jobstore.ExecutionRecord{}, err
	}
	rec.Success = success
	rec.Error = errStr.String
	rec.Result = resStr.String
	return rec, nil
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
