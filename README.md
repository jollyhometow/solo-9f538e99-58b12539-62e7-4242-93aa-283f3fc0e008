# 在线唯一约束运维平台

为持续写入的发布记录表 `app.release_records` 的 **(service_name, version)**
组合在线建立唯一约束的 FastAPI + psycopg (psycopg3) 应用，配持久化
PostgreSQL 的 Docker Compose 一键启动。

## 解决的问题与关键保证

| 需求 | 实现方式 |
| --- | --- |
| 在线构建，普通读写不阻塞 | `CREATE UNIQUE INDEX CONCURRENTLY`，全程不拿 `SHARE UPDATE EXCLUSIVE` 之外的强锁；普通 DML 可并发执行 |
| 只有索引有效且约束挂接成功才算成功 | 先校验 `pg_index.indisvalid/indisready`，再 `ALTER TABLE ... ADD CONSTRAINT ... UNIQUE USING INDEX`；最终以 `pg_constraint` 中约束真实存在为成功依据 |
| 重复值/取消/失败后清理本任务遗留索引 | 任务产物统一命名前缀 `uc_task_idx_*` / `uc_task_uq_*`，失败/取消时 `DROP INDEX CONCURRENTLY` 清除；挂接为约束的索引随约束保留，绝不误删 |
| 不改变原有写入规则、不删既有索引 | 清理仅作用于本前缀、且未被约束挂接的索引；不创建/修改任何 trigger/rule，`keep_me_idx` 等既有对象有测试保护 |
| 重启/断连后先判定再恢复或清理 | 启动时 `reconcile_on_startup()` 按**数据库目录实况**（约束/索引是否存在、是否有效、后端是否仍在跑）逐条对账，不依赖上一个进程的内存状态 |
| 未确认结束不重复启动 | 任务行在 `app.uc_tasks` 持久化，部分唯一索引保证同表至多一个 `pending/running` 任务；重启只接管原任务，不插新行 |
| 同表并发只受理一个 | `CREATE UNIQUE INDEX ... WHERE status IN ('pending','running')` 数据库级兜底，API 返回 409 |
| 约束已生效但任务未记成功 | 对账发现 `pg_constraint` 已有该约束时直接置 `succeeded`（有测试覆盖） |
| 取消与完成交错 | 一律以数据库实际结果判定：约束已生效则成功并保留，否则取消并清理（有测试覆盖） |

### 任务状态机

```
pending ──worker 启动──> running ──约束挂接成功──> succeeded
                            │
                            ├── 重复值/构建失败 ──> failed   （清理遗留索引）
                            └── 取消请求/后端中断 ─> cancelled（清理遗留索引）
```

重启后对账分支：

1. 约束已在目录中 → 直接 `succeeded`；
2. 原后端仍在执行构建（按 `application_name` 识别）→ 仅接管观察，不重复启动；
3. 索引存在且有效、约束未挂接 → 跳过构建直接挂接；
4. 索引存在但 INVALID → 删除后由同一任务重试；
5. 无任何产物 → 重新构建。任何分支都不会新增第二条任务。

## 目录结构

```
app/
  db.py          连接池、schema 管理、目录查询、DDL/清理助手
  tasks.py       任务状态机、工作线程、取消、启动对账
  main.py        FastAPI 路由、持续写入模拟器、生命周期
  static/index.html  单页前端（启动/取消/查进度/试写/造数）
tests/           10 个对真实 PostgreSQL 的端到端测试
examples/        重复值、构建中重启两个样例脚本
docker-compose.yml / Dockerfile / requirements.txt
```

## 启动（Docker Compose）

```bash
docker compose up --build
# Web:  http://localhost:8000   （浏览器直接打开）
# DB:   localhost:5432  持久化卷 pgdata
```

浏览器页面可：启动/取消建约束任务、查看 `pg_stat_progress_create_index`
实时构建进度与目录实况、试写发布记录（含重复值拦截）、开关持续写入、造演示数据。

### 主要 API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/api/tasks` | 启动任务（同表已有进行中任务时 409） |
| GET | `/api/tasks` / `/api/tasks/{id}` / `/api/tasks/{id}/progress` | 列表/详情/进度（含目录实况、构建进度） |
| POST | `/api/tasks/{id}/cancel` | 请求取消（`pg_cancel_backend`，2 秒未退出再 `pg_terminate_backend`） |
| POST | `/api/releases` | 试写发布记录；违反约束返回 409 |
| GET | `/api/releases` | 最近写入与总行数 |
| POST | `/api/writer/start` `/stop` · GET `/api/writer` | 持续写入模拟器 |
| POST | `/api/admin/seed` | 造数据，可注入重复对 |
| POST | `/api/admin/reset` | 测试用：清掉本应用产物与数据（不动其他对象） |

## 样例

```bash
# 1) 重复值：任务 failed，遗留索引被清除，普通写入不受影响
bash examples/duplicate_values_demo.sh

# 2) 构建中重启（Docker Compose）：任务被同一行接管，最终 succeeded
RESTART_CMD='docker compose restart web' \
  bash examples/restart_during_build_demo.sh
```

## 测试

测试用 `pgserver` 拉起真实 PostgreSQL 集群（无需 docker），覆盖：

成功挂接并拦截重复写入、重复值失败且零遗留、并发任务 409、取消清理、
构建中持续写入、构建中重启对账、约束先生效后重启识别、INVALID 索引恢复、
取消/完成交错以库为准、既有索引不被删除。

```bash
pip install -r requirements.txt pgserver pytest httpx
pytest -q
```

## 设计说明与限制

- Web 以单 uvicorn worker 运行：任务工作线程在进程内协调；多 worker/多副本
  的互斥仍由数据库部分唯一索引保证，但接管线程只在持有任务行的进程内运行。
- 挂接约束（`ALTER TABLE ... USING INDEX`）需要短暂 `ACCESS EXCLUSIVE`，
  已设置 `lock_timeout=2s` 并重试 30 次以避开长事务窗口；构建本身不设该超时。
- 表结构仅由本应用管理（`app.release_records`、`app.uc_tasks` 由启动迁移幂等创建）。
- 持续写入模拟器是进程内演示组件，重启后计数归零，不影响业务表数据。
