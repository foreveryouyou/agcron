// Command server is an example use of the agcron library: it starts a single
// distributed cron engine, seeds two demo jobs, and serves the admin API.
// Run multiple copies (with different INSTANCE_ID) against the same Redis to
// see leader election in action.
package main

import (
	"context"
	"log"
	"os"
	"time"

	"github.com/foreveryouyou/agcron"
	"github.com/foreveryouyou/agcron/executor"
	"github.com/foreveryouyou/agcron/jobstore"
)

func main() {
	instID := os.Getenv("INSTANCE_ID")
	if instID == "" {
		instID, _ = os.Hostname()
	}

	adminAddr := envOr("ADMIN_ADDR", ":8080")
	eng, err := agcron.New(context.Background(), agcron.Config{
		InstanceID:  instID,
		RedisAddr:   envOr("REDIS_ADDR", "localhost:6379"),
		RedisPass:   envOr("REDIS_PASS", ""),
		RedisDb:     0,
		RedisPrefix: envOr("KEY_PREFIX", ""), // namespaces all Redis keys; share one Redis DB safely
		ElectorTTL:  10 * time.Second,
		Reconcile:   5 * time.Second,
		AdminAddr:   adminAddr,
		AdminPrefix: "/agcron",
		AdminUser:   "",
		AdminToken:  "",
		AllowShell:  true, // demo includes a shell job; never enable on an exposed admin port
		Funcs: executor.FuncRegistry{
			"sayHello": func(ctx context.Context, j jobstore.JobDef) (string, error) {
				name, _ := j.FuncParam["name"].(string)
				log.Printf("[func sayHello] job %q executed, param: %v", j.Name, j.FuncParam)
				return "hello, " + name, nil
			},
			"reportStatus": func(ctx context.Context, j jobstore.JobDef) (string, error) {
				log.Printf("[func reportStatus] job %q executed", j.Name)
				return "status ok", nil
			},
		},
		Seed: exampleJobs(),
		// Logger: myCustomLogger, // optional; nil uses the built-in default logger
	})
	if err != nil {
		log.Fatalf("start engine failed: %v", err)
	}

	// 同时监听 ctx 取消与默认退出信号,收到信号后库内部自动优雅停止
	eng.Start(context.Background())
	log.Printf("[%s] started; admin on %s", instID, adminAddr)
	<-eng.Done() // block until the engine stops on shutdown signals; allows Ctrl+C to exit
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func exampleJobs() []jobstore.JobDef {
	return []jobstore.JobDef{
		{
			ID:          "job-hello",
			Name:        "say-hello",
			Type:        jobstore.JobTypeFunc,
			Schedule:    "*/10 * * * * *",
			WithSeconds: true,
			Enabled:     true,
			Func:        "sayHello",
		},
		{
			ID:          "job-http",
			Name:        "ping-echo",
			Type:        jobstore.JobTypeHTTP,
			Schedule:    "*/15 * * * * *",
			WithSeconds: true,
			Enabled:     true,
			HTTP:        jobstore.HTTPConfig{Method: "POST", URL: "http://localhost:8080/agcron/api/echo", Body: `{"from":"agcron"}`},
		},
		{
			ID:          "job-shell",
			Name:        "disk-usage",
			Type:        jobstore.JobTypeShell,
			Schedule:    "*/20 * * * * *",
			WithSeconds: true,
			Enabled:     true,
			Shell: jobstore.ShellConfig{
				Command:    `echo "$(date '+%F %T') disk usage:" && df -h | tail -1`,
				WorkingDir: "/tmp",
				Timeout:    5,
				Env:        map[string]string{"AGCRON_JOB": "disk-usage"},
			},
		},
	}
}
