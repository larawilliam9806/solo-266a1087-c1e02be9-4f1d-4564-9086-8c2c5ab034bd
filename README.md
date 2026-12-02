# CI 构建缓存 + 双流水线构建核验 API

两件事:

1. **构建缓存**: 共用的 SDK 编错了, 值班员撤回一件制品后, 它和直接或间接依赖它的
   制品都不能再命中, 流水线取缓存未命中时自行重建; 撤回后迟到的上传若仍引用失效
   依赖会被拒收。
2. **双流水线核验**: 两条 CI 流水线独立构建同一份制品, 一方交制品内容、另一方报
   独立重建所得的 SHA-256; 两份都带缓存键和实际依赖编号, 核验一致且依赖仍有效才
   发布进共享缓存。

FastAPI + SQLite(WAL), Docker Compose 一键启动。

## 启动

```bash
docker compose up --build
# 服务监听 http://127.0.0.1:8000, 数据在 named volume cache-data 中
```

本地不起 Docker 也可以跑:

```bash
pip install -r requirements.txt
CACHE_DB_PATH=./cache.db uvicorn app.main:app --port 8000
```

## API

### 构建缓存

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/artifacts` | 上传缓存: `{cache_key, content_b64, dependencies:[编号...]}` → `201 {id}`；依赖已失效/不存在 → `409` 并列出 `invalid_dependencies` / `unknown_dependencies` |
| POST | `/artifacts/{id}/revoke` | 按编号撤回: 该制品及所有直接、间接依赖它的制品一并失效 |
| GET | `/cache/{cache_key}` | 按键取缓存: 命中返回最新可用制品 `{hit:true, artifact_id, content_b64}`；否则 `{hit:false}` 未命中, 流水线重建 |

### 双流水线核验

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| PUT | `/verifications/{verification_id}` | 按核验编号接收一份报送。核验编号由报送方自定义（1–128 位字母数字与 `._-`），两份报送共用同一编号 |
| GET | `/verifications/{verification_id}` | 查询一轮核验的状态，重启后据此决定继续报送还是重报 |
| GET | `/healthz` | 健康检查 |

`PUT` 请求体:

```json
{
  "cache_key": "release/linux-x64",
  "dependencies": [12, 15],
  "content_b64": "…",          // 内容方: 制品内容 base64
  "sha256": "…",               // 摘要方: 独立重建产物的 SHA-256 (64 位十六进制)
  "party": "pipeline-a"        // 可选, 仅用于标识报送方
}
```

`content_b64` 与 `sha256` **必须且只能给一个**（给内容的是内容方，给摘要的是摘要方）。

核验语义:

- **只收到一份** → `202`，`status="pending"`。状态落库, 服务重启后可用同编号继续报送,
  或重报原数据。
- **两方缓存键或依赖集合对不上** → `409 verification_context_mismatch` 拒收后到的报送,
  轮次原样保留, 按原始键/依赖重报即可继续。依赖列表按集合比较（顺序、重复不影响）。
- **同一方重报原数据** → 原样返回本轮状态（pending 时 `202`, 终态 `200`）。
- **同一方改报不同数据** → `409 submission_payload_changed` 拒收, 轮次不变。
- **两份齐了**在同一事务内完成核验:
  - 发布当时依赖已失效/不存在 → `200 status="failed", reason="dependencies_invalid"`,
    `fail_detail` 列出 `invalid_dependencies` / `unknown_dependencies`, **不写缓存**;
  - 内容实际 SHA-256 与重建摘要不符 → `200 failed, reason="digest_mismatch"`,
    `fail_detail` 给出两份摘要, **不写缓存**;
  - 摘要一致且依赖有效 → `200 status="published"`, 写入 `artifacts` 共享缓存并返回
    `artifact_id`。
- **发布之后**任何重报（包括并发重报、服务重启后重报）都返回同一个 `artifact_id`,
  不会二次发布。失败轮次同样持久化, 只能用新核验编号开新一轮。

## 演示与自测

```bash
./demo.sh                # 演示请求: 缓存取用/撤回级联 + 核验发布/三类拒收/撤回拦截
python3 selftest.py      # 断言式自测(含并发重报与服务重启), 针对全新空库运行
```

## 设计要点

- **失效传播**: 撤回时用递归 CTE 沿 `artifact_deps` 求出所有下游制品, 同一事务内置为
  无效; 重复撤回幂等（`invalidated` 为本次新失效的数量）。
- **核验状态机**: `pending → published | failed`，全部状态持久化在 `verifications`
  表, 重启无损; 终态不可逆, 失败需另开新编号。
- **并发正确性**: 上传、撤回、核验写入都在 `BEGIN IMMEDIATE` 事务里完成
  “校验/比对 + 写入”, SQLite 同一时刻只有一个写事务。核验的发布与撤回因此串行化:
  要么撤回先提交（核验看到失效依赖, failed 不写缓存）, 要么发布先提交（撤回的递归
  闭包会把新制品一并失效）。并发重报在事务内短路, 保证只发布一次、编号恒定。
- **哈希不阻塞普通流量**: SHA-256 在开启写事务之前计算, 哈希期间普通上传和撤回照常
  提交。
- **读写互不阻塞**: WAL 模式下读不阻塞写、写不阻塞读, 撤回/核验期间无关缓存键的
  查询照常完成。
- **取缓存不扫描无关制品**: `(cache_key, valid, id DESC)` 索引直接定位该键最新一条
  有效记录; 撤回反查走 `artifact_deps(dep_id)` 索引。

## 未完成 / 说明

- 本环境无 Docker 守护进程, `Dockerfile` / `docker-compose.yml` 未在本机实际构建;
  已用本地 uvicorn 跑通同一套代码（`selftest.py` 全绿, `demo.sh` 端到端通过）。
- 无认证鉴权、无容量清理策略（制品与核验记录只增不删）, 生产化时需补充。
- 单实例 SQLite 足以保证事务串行化; 多实例横向部署需换成带行锁/事务的外部数据库。
