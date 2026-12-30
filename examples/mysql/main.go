// Command mysql shows how to swap the default Redis job store for a custom
// implementation — here a MySQL-backed one. Leader election still uses Redis;
// only the job definitions move to MySQL.
//
// Prerequisite: a MySQL schema with the job table. Create it once via:
//
//	dsn := "root:pass@tcp(localhost:3306)/cron?parseTime=true"
//	db, _ := sql.Open("mysql", dsn)
//	store := mysqlstore.New(db)
//	store.Migrate(ctx)
package main

import (
	"context"
	"database/sql"
	"log"
	"os"
	"time"

	_ "github.com/go-sql-driver/mysql"

	"github.com/foreveryouyou/agcron"
	"github.com/foreveryouyou/agcron/executor"
	"github.com/foreveryouyou/agcron/jobstore"
	"github.com/foreveryouyou/agcron/jobstore/mysqlstore"
)

func main() {
	instID := os.Getenv("INSTANCE_ID")
	if instID == "" {
		instID, _ = os.Hostname()
	}

	ctx := context.Background()

	dsn := os.Getenv("MYSQL_DSN")
	if dsn == "" {
		dsn = "agcron:agcrondemo@tcp(localhost:3306)/agcron?parseTime=true"
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		log.Fatalf("open mysql failed: %v", err)
	}
	defer db.Close()

	store := mysqlstore.New(db,
		mysqlstore.WithPrefix(envOr("MYSQL_PREFIX", mysqlstore.DefaultPrefix)),
		mysqlstore.WithHistoryRetention(3),
	)
	if err := store.Migrate(ctx); err != nil {
		log.Fatalf("migrate mysql store failed: %v", err)
	}

	adminAddr := envOr("ADMIN_ADDR", ":8080")
	eng, err := agcron.New(ctx, agcron.Config{
		InstanceID:  instID,
		RedisAddr:   envOr("REDIS_ADDR", "localhost:6379"),
		RedisPass:   envOr("REDIS_PASS", ""),
		RedisDb:     0,
		RedisPrefix: envOr("KEY_PREFIX", ""), // namespaces all Redis keys; share one Redis DB safely
		ElectorTTL:  10 * time.Second,
		Reconcile:   5 * time.Second,
		Store:       store, // custom store replaces the default Redis store
		AdminAddr:   adminAddr,
		AdminPrefix: "/agcron",
		AdminUser:   "",
		AdminToken:  "",
		Funcs: executor.FuncRegistry{
			"sayHello": func(ctx context.Context, j jobstore.JobDef) (string, error) {
				log.Printf("[func sayHello] job %q executed", j.Name)
				return "hello from mysql example", nil
			},
			"maintainHistoryPartitions": func(ctx context.Context, _ jobstore.JobDef) (string, error) {
				return "", store.MaintainPartitions(ctx, time.Now())
			},
		},
		Seed: []jobstore.JobDef{
			{
				ID:          "job-hello-mysql",
				Name:        "say-hello-mysql",
				Type:        jobstore.JobTypeFunc,
				Schedule:    "*/10 * * * * *",
				WithSeconds: true,
				Enabled:     true,
				Func:        "sayHello",
			},
			{
				ID:       "job-maintain-history",
				Name:     "maintain-history-partitions",
				Type:     jobstore.JobTypeFunc,
				Schedule: "0 0 1 * *", // 每月 1 日 00:00 滚动执行历史分区
				Enabled:  true,
				Func:     "maintainHistoryPartitions",
			},
		},
	})
	if err != nil {
		log.Fatalf("start engine failed: %v", err)
	}

	// 同时监听 ctx 取消与默认退出信号,收到信号后库内部自动优雅停止
	eng.Start(context.Background())
	log.Printf("[%s] started with mysql store; admin on %s", instID, adminAddr)
	<-eng.Done() // block until the engine stops on shutdown signals; allows Ctrl+C to exit
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
