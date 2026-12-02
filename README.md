# 慢请求排查 · 慢查询 Top-N

值班员排查接口超时时，按耗时从慢到快从多份日志分片中找出最慢的 N 条请求。

## 快速开始（Docker Compose）

```bash
docker compose up --build
# 打开 http://localhost:8000
```

页面可设置：

* 榜单条数 **N**
* 本次查询时限 **ms**
* 每个分片的**响应延迟**、**故障**、**不响应（hang）** —— 均为模拟注入，不影响磁盘数据
* 每个分片的**耗时上界**来自 `config/shards.yaml`，只读展示

## 档案校验与诊断页

分片文件由宿主机只读挂载进容器（`docker-compose.yml` 中的
`SHARD_ARCHIVE_DIR:/app/data/shards:ro`）。挂载缺文件、出现坏行或其它非法数据时，
**容器不再启动失败**，而是进入「未就绪」状态：

* `GET /` 仍返回 200，展示**诊断页**，逐个分片指出问题（缺失、坏行所在行号、耗时
  超上界、片内/跨分片请求号重复、编码错误等）；
* `GET /healthz`、`GET /api/query`、`POST /query` 全部返回 **503**；
* 值班员在**宿主机**修好只读挂载里的文件后，点页面上的「复检」提交复检。

复检规则：

* 每次复检都**重新读取当次挂载的文件**，不使用缓存；
* 检查项：记录格式、单分片内请求号唯一、真实耗时不超过声明上界、**跨分片请求号
  不重复**，以及整体耗时不超过 `limits.max_recheck_ms`（默认 10 s）；
* 复检在后台工作线程执行，**大分片**读取期间诊断页仍可打开，并发复检**只执行一次**，
  所有发起者跳转到同一个检查号、看到同一次结果；
* **整套档案校验通过**才原子替换内存快照并恢复查询；失败则保持 503，可修好再复检；
* 恢复后从**旧诊断页**再次提交（页面渲染时的检查号已过期）会直接显示「已就绪」，
  不再重新读取文件；当前诊断页上的「复检」始终重新读取当前挂载。

诊断页同时显示每个分片的：文件大小、修改时间、SHA-256、记录数、最大耗时、声明上界，
以及整体耗时与预算，便于确认修的是不是当次挂载的那份文件。

### 带坏档案的演示步骤

```bash
# 1. 在宿主机准备一份"坏"档案（缺 audit.jsonl，search.jsonl 末尾多一条坏行）
python scripts/demo_broken_archive.py --prepare-only --archive-dir ./demo-shards

# 2. 用这份档案启动容器（只读挂载）
SHARD_ARCHIVE_DIR=./demo-shards docker compose up --build
# 打开 http://localhost:8000 —— 诊断页指出 search 坏行与 audit 缺失，/healthz 为 503

# 3. 另开一个终端：复检（仍失败）→ 修好宿主机文件 → 再复检（通过）→ 查询恢复
python scripts/demo_broken_archive.py \
    --base-url http://127.0.0.1:8000 --archive-dir ./demo-shards
```

脚本不进入容器，只在宿主机编辑 `demo-shards/`，完全模拟值班员的修复流程；退出码 0
表示每一步都符合预期。

## 返回规则

* 排序：耗时降序；耗时相同按请求号升序。
* 分片未齐时，只有当**已收到 ≥ N 条**且**所有未返回分片的耗时上界都严格小于当前榜尾耗时**，
  才提前返回并标记「榜单完整」。
  * 必须严格小于：上界恰等于榜尾时，对方仍可能持有同耗时但请求号更小的记录，从而改变榜尾。
* 到时限仍未确认完整：保留已收到的结果、排序后展示，标记「榜单不完整」，
  并列出**仍可能改变榜单的分片**（上界不低于榜尾，或不足 N 条时全部分片）。
* 任何分片内**真实耗时超过其声明上界**视为配置/数据错误；校验不通过时服务保持未就绪，
  不提供查询——否则剪枝结论不成立。

## 停止原因

| stop_reason | 含义 |
|---|---|
| `early` | 上界剪枝，提前确认完整 |
| `all_shards` | 所有分片都已返回/故障，结论完整 |
| `settled` | 所有分片都已返回/故障，但故障分片上界可能影响榜单 → 不完整 |
| `deadline` | 查询时限到期 → 保留已收到结果，标不完整 |

## 本地开发

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt
uvicorn app.main:app --reload
pytest -q
python scripts/selftest.py          # 两项边界场景验收
python scripts/gen_data.py          # 重新生成分片数据（确定性随机种子）
python scripts/demo_broken_archive.py --base-url http://127.0.0.1:8000 \
    --archive-dir ./demo-shards    # 坏档案 → 诊断 → 修复 → 复检 全流程
```

## HTTP JSON 接口

```
GET /api/query?top_n=10&timeout_ms=3000&delay=notify:2000,audit:2000&fail=billing&hang=search
```

`delay` 形如 `分片:毫秒`，多个用逗号分隔；`fail` / `hang` 为逗号分隔的分片 id。
`delay` 与 `hang`/`fail` 可同时用于不同分片；同一分片同时 `fail` 和 `hang` 会被拒绝（400）。

健康与复检：

```
GET  /healthz               # 就绪 200；未就绪/复检中 503（带 status、last_error、check_id）
GET  /api/status            # 最近一次检查快照：status(running/ready/failed)、ready、validated、
                            #   check.ok、check.elapsed_ms、check.time_budget_ms、各分片明细
POST /api/recheck?force=1   # 启动/并入一次复检，202 + check_id（已就绪且非强制时 200）
GET  /api/recheck/{id}      # 同一次检查的结果；运行中 202，未知 id 404
POST /recheck               # 网页表单入口，303 跳到 /diag?check=...
```
