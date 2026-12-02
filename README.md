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

## 返回规则

* 排序：耗时降序；耗时相同按请求号升序。
* 分片未齐时，只有当**已收到 ≥ N 条**且**所有未返回分片的耗时上界都严格小于当前榜尾耗时**，
  才提前返回并标记「榜单完整」。
  * 必须严格小于：上界恰等于榜尾时，对方仍可能持有同耗时但请求号更小的记录，从而改变榜尾。
* 到时限仍未确认完整：保留已收到的结果、排序后展示，标记「榜单不完整」，
  并列出**仍可能改变榜单的分片**（上界不低于榜尾，或不足 N 条时全部分片）。
* 已返回分片内**真实耗时超过其声明上界**视为配置/数据错误，服务启动即失败——
  否则剪枝结论不成立。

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
```

## HTTP JSON 接口

```
GET /api/query?top_n=10&timeout_ms=3000&delay=notify:2000,audit:2000&fail=billing&hang=search
```

`delay` 形如 `分片:毫秒`，多个用逗号分隔；`fail` / `hang` 为逗号分隔的分片 id。
`delay` 与 `hang`/`fail` 可同时用于不同分片；同一分片同时 `fail` 和 `hang` 会被拒绝（400）。
