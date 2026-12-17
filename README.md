# AI Task Platform · AI 异步任务调度平台

一个面向模型调用的 Go 后端个人项目。支持异步推理任务提交、并发 Worker、状态查询、幂等提交、可重试错误的指数退避、取消、任务租约和持久化。

## Architecture

```mermaid
flowchart LR
    U[Client] --> A[Gin REST API]
    A --> M[(MySQL durable queue)]
    A -. wake hint .-> R[(Redis)]
    M --> W[Bounded Go worker pool]
    R -. wake hint .-> W
    W --> P[Mock or OpenAI-compatible model]
    W --> M
```

- **MySQL** 是任务队列、状态与结果的唯一事实来源；使用事务、行锁和 `SKIP LOCKED` 将任务分配给不同 Worker。
- **Redis** 只用于最佳努力唤醒，不存储唯一任务副本；Redis 不可用时退回轮询。这样避免双写导致的任务丢失。
- **Worker Pool** 使用 goroutine 和 context 控制并发数量、运行超时、关闭行为；租约过期任务可重新领取，旧 lease token 无法覆盖新结果。
- **幂等提交**：相同 Idempotency-Key 和参数返回同一任务；参数不同返回 409。
- **Provider**：默认 Mock，无须 API Key；也支持由部署者指定 OpenAI 兼容 chat completions endpoint。
- **运行语义**：有界重试、至少一次执行，不能保证上游模型请求 exactly-once；取消保证终态不被覆盖，不保证已经发出的模型请求会停止或撤销收费。

## 启动

需要 Go 1.24+；本地默认内存存储、Mock 模型，重启即清空数据。

```bash
go mod download
go run ./cmd/server
```

持久化运行（需要 Docker Compose）：

```bash
docker compose up --build -d
docker compose logs -f app
```

仅绑定本机 127.0.0.1:8080。Compose 默认数据库密码仅供本地开发；不要对公网开放。该项目未实现多租户鉴权、限流、数据保留策略或生产级监控。

如要调用真实模型，自行配置环境变量：

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| STORE | memory | memory 或 mysql |
| MYSQL_DSN | 空 | 例如 user:password@tcp(127.0.0.1:3306)/ai_tasks?parseTime=true&loc=UTC |
| REDIS_ADDR | 空 | 可选的 Redis 地址 |
| WORKERS | 4 | 并发 Worker，1–64 |
| TASK_TIMEOUT | 30s | 单次推理超时 |
| MODEL_ENDPOINT | 空 | 完整 chat completions URL（空则 Mock） |
| MODEL_NAME | 空 | 真实模型名称 |
| MODEL_API_KEY | 空 | 从环境读取，不提交到 Git |
| LISTEN_ADDR | 127.0.0.1:8080 | HTTP 监听地址 |

## API

| 方法 | 路径 | 用途 |
| --- | --- | --- |
| GET | /healthz | 存储可用性 |
| POST | /v1/tasks | 提交任务，202 或幂等重放 200 |
| GET | /v1/tasks/:id | 任务结果、状态及尝试次数 |
| GET | /v1/tasks?limit=20&offset=0 | 分页查询 |
| POST | /v1/tasks/:id/cancel | 取消任务，204；终态返回 409 |

```bash
curl -i localhost:8080/v1/tasks -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: example-0001' \
  -d '{"prompt":"Summarize the purpose of a worker pool","max_attempts":3}'
# 用返回的 ID 查询
curl localhost:8080/v1/tasks/<task-id>
```

状态：queued → running → succeeded / failed；可重试错误回到 queued；queued 或 running 可变为 canceled。超时、429 和 5xx 可重试，普通 4xx 与无效提供商响应直接失败。

## 验证

```bash
go test -race ./...
go vet ./...
go build -buildvcs=false ./cmd/server
# 对正在运行的本地 API 进行端到端验证
python3 scripts/smoke.py
# 真实 MySQL 集成测试（仅限独立、空测试数据库）
TEST_MYSQL_DSN='user:password@tcp(localhost:3306)/ai_tasks_test?parseTime=true&loc=UTC' \
  go test -run TestMySQLStoreIntegration -v ./internal/tasks
```

测试涵盖幂等键冲突、租约回收、旧 Worker 写入防护、取消、重试耗尽、并发上限、HTTP 输入及状态码、模拟模型服务。MySQL 集成测试可选，使用独立空库。

## 后续方向

- 用户鉴权和任务级访问控制
- Prometheus 指标、结构化日志
- 压测与可复现吞吐/延迟数据，Redis 故障注入
- 模型供应商限流、租约续约、任务保留与清理
- 可视化任务看板

项目是个人演示和学习用途，不声称已承担生产流量。
