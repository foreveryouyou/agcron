# agcron

`agcron` 是一个**分布式、基于 Redis 的定时任务库**。它在 [gocron](https://github.com/go-co-op/gocron) 之上，叠加了一层 **Redis 领导者选举（leader election）** 和 **共享任务存储（job store）**，使得一个由多个进程组成的集群里，被调度的任务**在 Leader 实例上触发**——其余实例保持热备，Leader 宕机时自动接管。租约切换期间可能漏跑（不补跑、不重试），对重复或漏跑零容忍的业务请在任务侧做幂等。

## 核心特性

- **Leader 选举**：Lua 原子抢锁 / 续约 / 释放 + 单调 fencing token，`IsLeader` 校验 Redis 权威租约；集群中只有一个实例执行任务，其余实例热备。
- **共享任务存储**：任务定义存放在共享存储（默认 Redis Hash，可替换为 MySQL / 内存等），所有实例收敛到同一任务集。
- **运行时热更新**：通过 Admin API 增删改任务或启停任务，一次写入即对全集群生效（调度器 reconciler 周期对齐）。
- **三种任务类型**：
  - `func`：注册的 Go 函数任务。
  - `http`：对外发起 HTTP 请求任务。
  - `shell`：在 Leader 实例上通过系统 Shell（`/bin/sh -c`）执行命令，支持管道 / 重定向 / 环境变量，可配置工作目录与超时。
- **可插拔存储**：`jobstore.Store` 是接口，默认 Redis 实现，另含 MySQL 实现示例，可自行扩展；额外实现可选的 `jobstore.Pager` 即可把筛选 / 排序 / 分页下推到自己的存储。
- **Admin HTTP 控制面**：查看状态 / 列出任务（支持搜索、排序、分页）/ 创建 / 删除 / 启停任务；可选 HTTP Basic Auth（`AdminUser` / `AdminToken`）鉴权。
- **超时与可观测**：任务 / HTTP / reconciler / 执行记录写入均有超时边界，gocron 内部错误接入自定义 logger，panic 与非 2xx 记为失败。
- **默认安全**：`shell` 任务默认禁用（需 `AllowShell`），`/run` 仅 Leader 可用且有并发上限。

## 架构

```text
                ┌──────────────┐   ┌──────────────┐   ┌──────────────┐
   Redis  ─────►│ instance A   │   │ instance B   │   │ instance C   │
 (leader lock)  │  (LEADER)    │   │  (follower)  │   │  (follower)  │
                │ scheduler    │   │ scheduler    │   │ scheduler    │
                │ executor     │   │ executor     │   │ executor     │
                └──────┬───────┘   └──────┬───────┘   └──────┬───────┘
                       └─────────┬───────┴────────┬─────────┘
                              shared job store (Redis / MySQL / ...)
```

- **elector**：Redis 领导者选举，实现 gocron 的 `Elector` 接口。
- **scheduler**：封装 gocron，内置 reconciler 轮询存储并增删改本地调度。
- **executor**：执行任务（Go 函数、HTTP 或 Shell 命令）。
- **jobstore**：任务定义持久化接口与 Redis / MySQL 实现。
- **admin**：轻量 HTTP 控制面。

## 安装

```bash
go get github.com/foreveryouyou/agcron
```

要求 Go 1.24+，且有一个可用的 Redis 实例（用于领导者选举与默认任务存储）。

## 快速开始

```go
package main

import (
	"context"
	"log"
	"time"

	"github.com/foreveryouyou/agcron"
	"github.com/foreveryouyou/agcron/executor"
	"github.com/foreveryouyou/agcron/jobstore"
)

func main() {
	eng, err := agcron.New(context.Background(), agcron.Config{
		RedisAddr:  "localhost:6379",
		InstanceID: "node-1", // 每个进程必须唯一，默认取主机名
		ElectorTTL: 10 * time.Second,
		Reconcile:  5 * time.Second,
		AdminAddr:  ":8080", // 非空时启动 Admin HTTP 服务
		Funcs: executor.FuncRegistry{
			"sayHello": func(ctx context.Context, j jobstore.JobDef) error {
				log.Printf("job %q executed", j.Name)
				return nil
			},
		},
		Seed: []jobstore.JobDef{
			{
				ID:          "job-hello",
				Name:        "say-hello",
				Type:        jobstore.JobTypeFunc,
				Schedule:    "*/10 * * * * *", // 6 段 cron（含秒）
				WithSeconds: true,
				Enabled:     true,
				Func:        "sayHello",
			},
		},
	})
	if err != nil {
		log.Fatal(err)
	}

	// 同时监听 ctx 取消与默认退出信号(SIGINT/SIGTERM/SIGQUIT),收到后自动优雅停止
	eng.Start(context.Background())
	defer eng.Stop() // 幂等,可安全重复调用

	// 阻塞运行,收到退出信号后引擎优雅停止并关闭 Done,进程即可退出
	<-eng.Done()
}
```

启动多个实例（不同的 `InstanceID` 指向同一 Redis），即可看到只有 Leader 实例执行任务；关闭 Leader 后，follower 会自动接管。

## 配置项（agcron.Config）

| 字段          | 说明                                                         |
| ------------- | ------------------------------------------------------------ |
| `RedisAddr`   | Redis 地址，如 `localhost:6379`                              |
| `RedisDb`     | Redis DB 编号，`<=0` 表示默认 DB 0                           |
| `RedisPass`   | Redis 密码，可为空                                           |
| `RedisUser`   | Redis 用户名，可为空（ACL 服务端需要时填写）                 |
| `InstanceID`  | 进程唯一标识，默认取主机名                                   |
| `ElectorKey`  | 领导者选举使用的 Redis key，默认 `{RedisPrefix}agcron:leader`；同目录下另有 `:epoch` key 保存 fencing token |
| `ElectorTTL`  | 领导者锁 TTL，`<=0` 表示 10s，小于 1s 会被钳到 1s            |
| `Reconcile`   | reconciler 轮询间隔，`<=0` 表示 5s                           |
| `Store`       | 任务存储，默认使用 Redis 实现；可传入自定义 `jobstore.Store` |
| `Funcs`       | `executor.FuncRegistry`，按名称注册的 Go 函数任务            |
| `Seed`        | 仅当存储为空时写入的初始化任务                               |
| `AdminAddr`   | 非空时在该地址启动 Admin HTTP 服务                           |
| `AdminPrefix` | Admin UI/API 的 URL 前缀，默认 `/agcron`；设为 `/` 可挂载在根路径 |
| `AdminUser`   | 可选的 Admin HTTP Basic Auth 用户名，默认 `admin`                      |
| `AdminToken`  | 可选的 Admin HTTP Basic Auth 密码；非空时整个 UI/API 需提供 Basic 凭据（如 `curl -u admin:s3cr3t`） |
| `AllowShell`  | 是否允许 `shell` 任务，**默认 false**；开启后 Admin 可创建在 Leader 上执行任意命令的任务 |
| `HTTPTimeout` | `http` 任务的客户端超时，`<=0` 表示 10s                      |
| `JobTimeout`  | 传给任务函数 / HTTP / shell 的 ctx 超时，`<=0` 表示不限制     |
| `Logger`      | 可选，自定义 `logx.Logger`；为 `nil` 时使用内置默认 logger    |
| `RedisPrefix` | 拼在固定层 `agcron` 之前的前缀（如 `"my:"` → `my:agcron:jobs`）；为空则直接用 `agcron:*`，多系统共用 Redis DB 时设不同值避免冲突 |

### Engine 主要方法

| 方法                     | 说明                                             |
| ------------------------ | ------------------------------------------------ |
| `Start()`                | 启动调度器，并按需启动 Admin 服务                |
| `Stop()`                 | 停止调度器、释放领导锁、关闭 Redis               |
| `Done()`                 | 返回一个 channel，引擎完全停止后会被关闭，可用于阻塞等待退出 |
| `Store()`                | 返回底层任务存储，便于直接读写                   |
| `Mux()`                  | 返回 Admin HTTP handler，便于挂载到自己的 server |
| `RegisterFunc(name, fn)` | 按名称注册 / 替换 Go 函数任务                    |
| `IsLeader()`             | 返回当前实例是否持有领导权                       |

## 任务定义（jobstore.JobDef）

```go
type JobDef struct {
	ID          string          // 任务唯一 ID
	Name        string          // 展示名
	Type        JobType         // "func" / "http" / "shell"
	Schedule    string          // cron 表达式
	WithSeconds bool            // true => 6 段 cron（含秒），false => 5 段
	Enabled     bool            // 是否启用
	Singleton   bool            // true => 防重叠：上一次未完成时跳过本次触发，结束后补跑一次
	Func        string          // Type=="func" 时对应的函数名
	FuncParam   Map             // 传给 func 任务的自定义参数（map[string]any）
	HTTP        HTTPConfig      // Type=="http" 时的请求配置
	Shell       ShellConfig     // Type=="shell" 时的命令配置
}
```

### func 类型示例

```go
jobstore.JobDef{
	ID: "job-hello", Name: "say-hello",
	Type: jobstore.JobTypeFunc,
	Schedule: "0 0 * * *", WithSeconds: false,
	Enabled: true, Func: "sayHello",
	// Singleton: true, // 可选：任务执行超过调度间隔时防止重叠执行
}
```

### http 类型示例

```go
jobstore.JobDef{
	ID: "job-http", Name: "ping-echo",
	Type: jobstore.JobTypeHTTP,
	Schedule: "*/15 * * * * *", WithSeconds: true,
	Enabled: true,
	HTTP: jobstore.HTTPConfig{
		Method: "POST",
		URL:    "http://localhost:8080/agcron/api/echo",
		Body:   `{"from":"agcron"}`,
	},
}
```

### shell 类型示例

> 默认禁用，需在 `Config` 里设置 `AllowShell: true`（建议同时设置 `AdminToken`）。

命令通过 `/bin/sh -c` 执行，因此支持管道、重定向与环境变量展开；超时后会杀掉整个进程组并记为失败，输出有 1MB 上限：

```go
jobstore.JobDef{
	ID: "job-shell", Name: "disk-usage",
	Type: jobstore.JobTypeShell,
	Schedule: "0 0 * * *", WithSeconds: false,
	Enabled: true,
	Shell: jobstore.ShellConfig{
		Command:    `df -h | tail -1`,
		WorkingDir: "/tmp",                  // 可选，工作目录
		Timeout:    30,                      // 可选，超时秒数，<=0 表示不超时
		Env:        map[string]string{"FOO": "bar"}, // 可选，额外环境变量
	},
}
```

> 注意：shell 任务只在 Leader 实例上执行，命令的运行环境与该进程一致。

## 执行结果记录

库会自动记录每个任务的**最后一次**执行结果（仅 Leader 实例执行时写入），可通过 Admin API 查询，便于监控任务健康状况。

记录结构（`jobstore.ExecutionRecord`）包含：任务 ID / 名称、执行实例、开始/结束时间、是否成功、失败原因，以及 HTTP 任务的**响应状态码与响应体**：

```go
type ExecutionRecord struct {
	JobID      string    // 对应 JobDef.ID
	JobName    string    // 冗余名称，便于展示
	Instance   string    // 执行者 instanceID（即 Leader）
	StartedAt  time.Time
	FinishedAt time.Time
	Success    bool
	Error      string    // 失败原因，成功时为空
	Result     string    // func 返回值 / HTTP 响应体 / shell 输出（已截断）
	HTTPStatus int       // HTTP 任务的状态码；func / shell 任务为 0
}
```

底层通过 `Store` 接口的三个方法持久化；最近一次结果按 `JobID` 覆盖写，历史记录另存：

```go
// 执行后由 executor 自动调用（更新最近一次 + 追加历史）
OnExecuted(ctx context.Context, rec ExecutionRecord) error
// 读取最近一次结果（点查，供 Admin 状态面使用）
LastExecution(ctx context.Context, jobID string) (ExecutionRecord, bool, error)
// 读取单个任务的执行历史（最新在前；Since/Until 过滤 created_at）
ExecutionHistory(ctx context.Context, jobID string, opts HistoryOptions) ([]ExecutionRecord, error)
```

- **Redis 存储**：最近一次写入 hash key `{prefix}:executions`（默认 `agcron:executions`）；历史写入 list `{prefix}:history:{jobID}`，最多保留 `MaxHistoryLimit`（1000）条。
- **MySQL 存储**：三张表由 `Migrate` 一次创建，表名前缀默认 `ag_`，可通过 `mysqlstore.WithPrefix` 自定义：`{prefix}cron_jobs`（任务定义，自增 `id` 主键 + `job_id` 唯一键 + `created_at`/`updated_at`）、`{prefix}cron_executions`（最近一次，`job_id` 主键）、`{prefix}cron_execution_history`（执行历史，按 `RANGE COLUMNS (created_at)` 以年月分区 `pYYYYMM` + `pmax`，无主键，`Since`/`Until` 查询可裁剪分区）。`OnExecuted` 在同一事务中双写最近一次与历史表；历史保留月数默认 3 个月，可通过 `mysqlstore.WithHistoryRetention` 配置，并定期调用 `MaintainPartitions` 完成自动滚动（零 `DELETE`）。
- 失败语义：HTTP 非 2xx、任务函数 panic、shell 被禁用或超时都会记为 `success=false`；响应体 / 命令输出在读取时即有上限，记录里只保留截断预览。

Admin API 的 `/agcron/api/status`、`/agcron/api/jobs`、`/agcron/api/jobs/{id}` 会在每个任务对象中附带 `last_execution` 字段（无记录时省略）。例如：

```bash
curl http://localhost:8080/agcron/api/jobs/job-http
# => {"id":"job-http","name":"ping-echo",...,"last_execution":{"job_id":"job-http","success":true,"http_status":200,"result":"{\"ok\":true}","finished_at":"..."}}
```

如需接入自定义存储，实现 `Store` 接口时一并实现 `OnExecuted` 与 `LastExecution` 即可。

## Admin HTTP API

当 `Config.AdminAddr` 非空时，自动暴露管理面。所有路径带统一前缀，默认前缀为 `/agcron`，可通过 `Config.AdminPrefix` 自定义（设为 `/` 时挂载在根路径，即旧版无前缀行为）：

| 方法     | 路径                          | 说明                                               |
| -------- | ----------------------------- | -------------------------------------------------- |
| `GET`    | `/agcron`                     | 内嵌的任务管理 Web UI（零依赖，直接浏览器访问）    |
| `GET`    | `/agcron/api/status`          | 返回当前实例、是否 Leader、全部任务；`?with_jobs=0` 只返回前两项 |
| `GET`    | `/agcron/api/funcs`           | 返回已注册 Go 函数名列表（供 func 任务下拉选择）    |
| `GET`    | `/agcron/api/jobs`            | 列出任务，支持 `q` / `sort` / `order` / `limit` / `offset`（见下） |
| `POST`   | `/agcron/api/jobs`            | 创建一个任务（body 为 `JobDef`，需含 `id`；已存在返回 409） |
| `PUT`    | `/agcron/api/jobs/{id}`       | 更新已有任务（body 的 `id` 必须与路径一致）        |
| `GET`    | `/agcron/api/jobs/{id}`       | 获取单个任务                                       |
| `DELETE` | `/agcron/api/jobs/{id}`       | 删除任务                                           |
| `POST`   | `/agcron/api/jobs/{id}/pause` | 暂停任务（`Enabled=false`）                        |
| `POST`   | `/agcron/api/jobs/{id}/resume`| 恢复任务（`Enabled=true`）                         |
| `POST`   | `/agcron/api/jobs/{id}/run`   | 立即触发一次执行（异步，立即返回；**仅 Leader** 可触发，忽略暂停状态，并发上限 8，超限返回 429） |
| `GET`    | `/agcron/api/jobs/{id}/history` | 查询执行历史（最新在前，支持 `since` / `until` / `limit`） |
| `POST`   | `/agcron/api/echo`            | 示例 HTTP 任务的自带回显目标                       |

> `/history` 的 `since`/`until` 接受 RFC3339 或 `YYYY-MM-DD HH:MM:SS`（按本地时区），`limit` 默认 100、上限 1000；内嵌 Web UI 的任务行「历史」按钮即调用该接口查看执行流水。
>
> 任意实例收到写入请求后写入共享存储，reconciler 会在各实例上周期对齐，因此**单机写入即可收敛整个集群**。
>
> 设置 `AdminToken` 后，浏览器访问内嵌 UI 会弹出原生 Basic Auth 登录框，登录后同源的页面与 API 请求会自动携带凭据；无需在 URL 中传递密钥。
>
> **安全提示**：`AdminToken` 为空时管理面不鉴权，请只在可信网络内监听；`AllowShell` 默认关闭，开启后管理面等同于 Leader 上的命令执行入口，务必与 `AdminToken` 同时使用，并配合 HTTPS（Basic Auth 凭据仅做 Base64 编码，明文传输会被嗅探）。

`GET /agcron/api/jobs` 支持搜索、排序与分页，参数全部可选：

| 参数     | 默认   | 说明                                                 |
| -------- | ------ | ---------------------------------------------------- |
| `q`      | 空     | 关键字，大小写不敏感地匹配任务 ID 或名称             |
| `sort`   | `name` | 排序字段：`name` 或 `id`                             |
| `order`  | `asc`  | `asc` 或 `desc`                                      |
| `limit`  | 不限   | 返回条数上限（最大 500）；不传即返回全部，保持旧行为 |
| `offset` | `0`    | 跳过的条数；与 `limit` 都必须是非负整数，非法或负数返回 400 |

响应体仍是任务数组（对旧调用方保持兼容），满足筛选条件的**总数**放在 `X-Total-Count` 响应头中，并已通过 `Access-Control-Expose-Headers` 暴露，跨域时前端也能读取：

```bash
# 按名称排序取第 2 页（每页 20 条），从响应头拿总数
curl -i 'http://localhost:8080/agcron/api/jobs?limit=20&offset=20&sort=name&order=asc'
# HTTP/1.1 200 OK
# X-Total-Count: 137
```

内置 Web UI 默认每页 20 条，支持关键字搜索与切换每页条数，偏好保存在浏览器 localStorage；轮询时用 `?with_jobs=0` 只取实例 / Leader 状态，任务列表另行分页拉取。

示例：

```bash
# 查看状态
curl http://localhost:8080/agcron/api/status

# 新增一个任务
curl -X POST http://localhost:8080/agcron/api/jobs \
  -H 'Content-Type: application/json' \
  -d '{"id":"job-x","name":"demo","type":"func","schedule":"*/10 * * * * *","withSeconds":true,"enabled":true,"func":"sayHello"}'

# 暂停任务
curl -X POST http://localhost:8080/agcron/api/jobs/job-x/pause
```

也可以把 Admin 挂载到自己的 HTTP server。`Mux()` 返回的 handler **已内含前缀**，直接挂到根路径即可：

```go
http.Handle("/", eng.Mux())
http.ListenAndServe(":8080", nil)
```

若你的业务已经占用了根路径，可在 `Config` 里把前缀改为 `/`，再自行 `StripPrefix` 挂载到子路径（`AdminPrefix` 由你自己设定时，`StripPrefix` 的取值与之一致）：

```go
cfg := agcron.Config{AdminPrefix: "/", /* ... */}
http.Handle("/agcron/", http.StripPrefix("/agcron", eng.Mux()))
http.ListenAndServe(":8080", nil)
```

### 集成到 GoFrame v2

`Mux()` 返回的是标准库 `http.Handler`（内部为 `http.ServeMux`，路由已含 `/agcron` 前缀），用 GoFrame 官方的 `ghttp.WrapH` 适配器即可直接挂载，无需修改 agcron 任何代码：

```go
package main

import (
	"context"
	"log"

	"github.com/foreveryouyou/agcron"
	"github.com/gogf/gf/v2/frame/g"
	"github.com/gogf/gf/v2/net/ghttp"
)

func main() {
	eng, err := agcron.New(context.Background(), agcron.Config{
		RedisAddr:   "localhost:6379",
		InstanceID:  "gf-node-1",
		AdminPrefix: "/agcron", // 必须与下面 GoFrame 挂载路径一致
		// 注意:不要设置 AdminAddr,否则 agcron 会自己起一个 http server
	})
	if err != nil {
		log.Fatal(err)
	}
	// 同时监听 ctx 取消与默认退出信号,收到后自动优雅停止
	eng.Start(context.Background())
	defer eng.Stop() // 幂等,可安全重复调用

	s := g.Server()
	// Mux() 内部已按 "/agcron" 前缀注册完整路径路由,
	// 所以这里直接透传完整 URL.Path,不要再 http.StripPrefix。
	s.BindHandler("/agcron", ghttp.WrapH(eng.Mux()))
	s.BindHandler("/agcron/*any", ghttp.WrapH(eng.Mux()))
	s.Run()
}
```

要点：

- **`ghttp.WrapH` 是 GoFrame 适配标准 handler 的官方入口**，`http.ResponseWriter` / `*http.Request` 原样透传。
- **不要 `http.StripPrefix`**：`Mux()` 内部已按 `AdminPrefix` 拼好完整路径路由（`/agcron/api/*`、`/agcron/`），`http.ServeMux` 按完整路径匹配，GoFrame 侧透传即可；再 Strip 一层反而会 404。
- **`*any` 是 GoFrame 的模糊匹配规则**（类似 `(.*)`，可匹配任意层级且层级可为空），保证 `/agcron`、`/agcron/`、`/agcron/api/jobs/xxx/run` 全部命中；再注册一个 `/agcron` 精确路由做兜底。
- 若把 `AdminPrefix` 设为 `/`（根挂载），则需绑定 `/*any`，会抢占所有未匹配路由、与 GoFrame 自身路由冲突，**建议始终使用子路径前缀**。

## 自定义存储（MySQL 示例）

`jobstore.Store` 是接口，默认实现为 Redis。你也可以替换为其他后端——例如内置的 MySQL 实现：

```go
import (
	"database/sql"
	_ "github.com/go-sql-driver/mysql"
	"github.com/foreveryouyou/agcron/jobstore"
	"github.com/foreveryouyou/agcron/jobstore/mysqlstore"
)

db, _ := sql.Open("mysql", "user:pass@tcp(localhost:3306)/cron?parseTime=true")
store := mysqlstore.New(db,
	mysqlstore.WithPrefix("ag_"),          // 默认 ag_，可传自定义前缀
	mysqlstore.WithHistoryRetention(3),    // 历史保留月数，默认 3
)
store.Migrate(ctx) // 首次创建 ag_cron_jobs / ag_cron_executions / ag_cron_execution_history

eng, _ := agcron.New(ctx, agcron.Config{
	RedisAddr: "localhost:6379", // 领导者选举仍用 Redis
	Store:     store,            // 任务与执行记录改用 MySQL
	Funcs: executor.FuncRegistry{
		"maintainHistoryPartitions": func(ctx context.Context, _ jobstore.JobDef) (string, error) {
			return "", store.MaintainPartitions(ctx, time.Now())
		},
	},
	Seed: []jobstore.JobDef{{
		ID: "job-maintain-history", Name: "maintain-history-partitions",
		Type: jobstore.JobTypeFunc, Schedule: "0 0 1 * *", // 每月 1 日 00:00
		Enabled: true, Func: "maintainHistoryPartitions",
	}},
	// ... 其余同上
})

// 查询某个任务的执行历史（最新在前）
history, _ := store.ExecutionHistory(ctx, "job-http", jobstore.HistoryOptions{Limit: 20})
```

> 注意：领导者选举始终依赖 Redis，自定义 `Store` 仅替换任务与执行记录的存储后端。`mysqlstore.Schema(prefix)` / `SchemaAt(prefix, now, retainMonths)` 可预览将要执行的建表 DDL（含表注释与按月分区定义）。
>
> 历史分区维护需由使用方自行注册（如上面的每月 `func` 任务），库不会隐式创建任务：`MaintainPartitions` 通过 `REORGANIZE PARTITION pmax` 预建未来月份并 `DROP PARTITION` 淘汰超期月份，因此 MySQL 账号需有 `ALTER` 权限；分区边界按数据库会话时区解释，需保证写入与维护时区一致。若已用旧版 `MONTH(created_at)` 建过表，`CREATE TABLE IF NOT EXISTS` 不会改变其分区方式，需手动重建历史表。

### 可选：下推分页（`jobstore.Pager`）

`jobstore.Store` 只要求 `List` 返回全量，因此**已有的自定义实现无需任何改动**：Admin 层通过 `jobstore.AsPager(store)` 获取分页能力，未实现 `Pager` 的存储会自动回退到内存分页（先取全量，再在内存里过滤、排序、切页），行为与旧版"前端拿全量自己渲染"一致。

任务量较大时，建议让自己的存储额外实现 `jobstore.Pager`，把筛选 / 排序 / 分页下推给后端：

```go
// 实现 jobstore.Pager 后，Admin API 与 Web UI 会自动走这条路径，调用方无需改动
func (s *MyStore) ListPage(ctx context.Context, opts jobstore.ListOptions) (jobstore.ListResult, error) {
	opts = opts.Normalize() // 规范化 SortBy / Offset / Limit，与内存兜底保持一致

	// ... 用 opts.Query / opts.SortBy / opts.Desc 生成 WHERE 与 ORDER BY，
	//     再用 opts.Limit / opts.Offset 生成 LIMIT / OFFSET
	// 返回：当前页的 Jobs + 满足条件的 Total（不受 Limit / Offset 影响）
	return jobstore.ListResult{Jobs: page, Total: total}, nil
}
```

内置的 `mysqlstore` 就是这样做的：`COUNT(*)` 取总数，`ORDER BY <白名单列>, id ASC` 让分页稳定不重不漏，`LIMIT ? OFFSET ?` 直接切页。此外 `jobstore` 还导出了几个辅助函数，便于自定义实现与内存兜底保持相同语义：

- `jobstore.MatchJob(d, query)`：`q` 关键字的大小写不敏感匹配规则。
- `jobstore.SortJobs(jobs, opts)`、`jobstore.PaginateJobs(jobs, opts)`：默认排序与切页规则。

> 排序语义最终由存储决定：内存兜底按 Go 字符串（字节序）比较，MySQL 等后端按自身 collation 排序，中文与大小写的先后顺序可能略有差异。

## 运行示例

仓库 `examples/` 下提供了两个可直接运行的示例：

- `examples/server`：基于默认 Redis 存储的分布式定时任务引擎。
- `examples/mysql`：将任务存储替换为 MySQL 的示例。

使用 Docker Compose 一键拉起 Redis + 3 个实例：

```bash
docker-compose up --build
```

随后分别访问各实例的 Admin 接口（宿主映射端口 `8081` / `8082` / `8083`）观察 Leader 选举与任务执行情况。

手动运行单实例：

```bash
cd examples/server
INSTANCE_ID=cron-a REDIS_ADDR=localhost:6379 go run .
```

## 工作原理简述

1. 每个实例启动时创建一个 `RedisElector`，用 Lua 脚本原子完成抢锁（`SET NX` + `INCR` 生成 fencing token）与租约续期（比对 owner 后 `PEXPIRE`）；只有持有锁的实例为 Leader。`Close` 也只删除属于自己的锁。
2. `Scheduler` 内置 reconciler，按 `Reconcile` 间隔从共享存储 `List` 全部任务（单次读取有 5s 超时），并与本地 gocron 收敛（新增 / 更新 / 删除）。
3. gocron 通过 `Elector` 接口判断当前是否 Leader，`IsLeader` 不只查本地标志，还会向 Redis 确认租约仍属于自己；任务函数执行前再做一次 lease 校验，避免排队 / singleton 任务的滞后判定。可用 `elector.FencingToken()` 让下游拒绝旧 Leader 的写入。
4. `Executor.Run` 重新从存储读取任务定义（因此启停立即生效），按 `Type` 执行 Go 函数、HTTP 请求或 Shell 命令；任务 ctx 可配 `JobTimeout`，panic 会降级为失败执行记录。
5. 任意实例通过 Admin API 写入存储后，所有实例在下一个 reconciler 周期对齐，实现集群一致。写入前会校验 cron 表达式与 shell 任务开关。

> 语义边界：Leader 切换期间仍可能**漏跑**（无补跑 / 无重试），且本库不提供跨任务的 exactly-once 事务保证；对重复或漏跑零容忍的业务请在任务侧做幂等。

## 自定义 Logger

库内部所有日志都通过 `logx.Logger` 接口输出，默认的 `logx.Default()` 使用标准库 `log/slog` 以文本格式向 stderr 写入，并开启 DEBUG 级别（级别字段为 `level=DEBUG/INFO/WARN/ERROR`）。

如需接入 zap / logrus 等第三方库，只需实现该接口并在 `Config.Logger` 中传入：

```go
type Logger interface {
	Debugf(format string, args ...any)
	Infof(format string, args ...any)
	Warnf(format string, args ...any)
	Errorf(format string, args ...any)
}
```

若应用已配置好 `log/slog`，可直接用 `logx.FromSlog` 复用：

```go
eng, _ := agcron.New(ctx, agcron.Config{
	// ...
	Logger: logx.FromSlog(slog.Default()),
})
```

`logx` 还提供了 `logx.Noop()`（丢弃所有日志，适合测试或静默运行）。所有构造函数（`elector.New`、`executor.New`、`scheduler.New`、`admin.New` 以及 `agcron.New`）均接受可空的 `logx.Logger`，传入 `nil` 即回退到默认 logger。

## 许可证

本项目采用 [MIT License](./LICENSE)，允许自由使用、复制、修改、合并、发布、再许可及销售，唯一条件是保留版权声明与许可声明。
