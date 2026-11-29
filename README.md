# 部署日志维护 / 报表转存服务

值班员维护部署日志表的完整工作流：先用**真实长读事务**打开报表（打开时固定快照、
按流水号续页翻页），维护前把还在翻页的报表**转存**到数据库暂存区或 API 本地卷，
保全未读日志后结束原事务。误重放的日志可按流水号区间**停用**而不改写原文。
FastAPI + psycopg 3 实现，`docker compose` 一键启动。

## 一键启动

```bash
docker compose up --build
# API:   http://localhost:8000/docs   （Swagger 交互页，全部接口可直接试）
# PG:    localhost:55432  (postgres/postgres, 库 appdb)
# 本地卷: 容器内 /data/volume（docker 卷 local_volume）
```

启动时自动建表并播种 12 条样例部署日志（`APP_SEED_ROWS=0` 可关闭）。

## 核心概念与容量口径

| 对象 | 说明 |
| --- | --- |
| `deploy_log` | 部署日志主表，`seq` 为全局流水号，支持追加/更正/删除；停用**不会**改动它 |
| `log_deactivation` | 停用登记：流水号闭区间 `[start_seq, end_seq]`（两端都算），生成 `int8range` 列并建 GiST/表达式部分索引 |
| 报表 | 一条 `REPEATABLE READ READ ONLY` 长读事务，快照在打开时固定，按 `seq` 翻页 |
| `dump_staging` | 数据库**暂存区**：转存先落这里，可整事务回滚清理 |
| `report_archive` | 数据库**成品区**：归档日志，`(report_id, seq)` 唯一，重跑幂等 |
| 本地卷 | `report-<id>.jsonl.partial`（暂存）→ `report-<id>.jsonl`（成品，原子 rename） |
| `dump_job` | 每次转存台账：预算、实际用量、状态、失败原因 |

## 日志停用登记（跳过误重放段）

误重放了一段部署日志时，原文要留着排查，新报表却要跳过它。做法是**只登记区间，
不逐条改写日志**：

| 接口 | 说明 |
| --- | --- |
| `POST /deactivations` | 登记 `{start_seq, end_seq, reason?}`，闭区间两端都算；返回 `deactivation_id` |
| `POST /deactivations/{id}/release` | 按登记编号解除；重复解除返回 409，不存在返回 404 |
| `GET /deactivations` | 登记台账，可按 `status=active/released` 过滤 |
| `GET /deactivations/effective` | 当前生效停用区间并集（重叠/相邻已合并） |

语义要点：

- **两端都算**：`start_seq=10, end_seq=20` 停用 10..20 共 11 个流水号；
- **原文保留**：`GET /logs` 与 `GET /logs/{seq}` 仍能按流水号读到被停用的日志
  （后者附带 `deactivated` 与覆盖它的登记编号）；停用只影响报表可见性；
- **重叠解除**：是否停用永远由“当前仍 `active` 的登记区间并集”动态决定。解除某条
  登记后，仍被其他登记覆盖的日志继续停用（示例：登记 A=3..8、B=5..12，解除 A 后
  仅 3..4 恢复可见，5..12 继续停用）；
- **不改写、失败不变**：登记/解除都只 INSERT / UPDATE 一条登记，事务失败整体回滚，
  原有停用范围照旧；
- **快照隔离**：报表打开时固定 `REPEATABLE READ` 快照，停用判断也在同一快照内执行，
  因此打开之后新增或解除的停用都**不会改变这份报表能读到的日志**；需要按新停用
  范围出报表时请新开一份；
- **打开不预扫**：`POST /reports` 不查询停用登记，登记只在真正翻页、统计、转存时按需点查；
- **翻页按区间跳跃**：当前流水号若落在停用区，用 GiST 索引一次跳到所有覆盖区间的
  最远端；否则用 `lower(seq_range)` 表达式索引取“下一个停用区起点”，只在可见空档里
  按 `seq` 主键范围扫描。跨越大片停用记录时不逐行扫描被停用的日志，也不枚举与本页
  无关的停用登记。

**字节上限怎么算**：请求里分别填写两个「新增正文字节上限」
（`db_staging_cap`、`local_volume_cap`）。同一份新内容 B 字节要先暂存、再转成品，
提交瞬间暂存与成品两份共存，因此峰值新增按 **2B** 计入，判定条件：

- 数据库：`现有暂存 + 现有成品 + 2B ≤ db_staging_cap`
- 本地卷：`卷内现有成品 + 现有半份 + 2B ≤ local_volume_cap`

**任一处放得下即转存**（优先数据库），两处都放不下返回 `507 Insufficient Storage`。
已通过翻页/上次转存交付过的页不在快照剩余集合里，**不会重复复制**；停用区内的日志
不计入未读行数/正文字节，也**不会写进副本**。

## 标准操作流程（在 /docs 里点一遍即可）

1. `POST /reports` —— 打开报表，返回 `report_id`、长事务后端 `reader_pid`；
2. `GET /reports/{id}/pages?limit=5` —— 按流水号续页翻页（自动跳过停用区）；
3. （可选）`GET /reports/{id}/remaining` —— 查看可见未读行数与正文字节；
4. `POST /reports/{id}/dump` —— 填两个字节上限执行转存（只写可见未读日志）：
   - 成功：自动关闭原事务，并用**独立数据库连接**确认 `reader_pid` 已从
     `pg_stat_activity` 消失才返回 `committed`，响应含两个介质的实际用量；
   - `507`：空间不足，原事务原样可用；
   - `500`：副本写失败，半份副本已清理（数据库回滚 / 删除 `.partial`），
     原事务仍可用，可直接重试，不丢行不重复。
5. `GET /maintenance/long-transactions` —— 维护视图，核查库内长事务后端。

日志维护接口：`POST /logs`、`POST /logs/batch`、`PATCH /logs/{seq}`（更正）、
`DELETE /logs/{seq}`（删除）。转存期间这些写入和 `POST /reports` 新开报表都照常，
新日志只出现在新快照里，不影响正在转存的旧报表。

## 失败恢复语义

- **数据库路径**：暂存插入、成品转正放在一个独立事务里，任何失败整体 `ROLLBACK`，
  半份副本物理清除；承载长读事务的是另一条连接，完全不受影响。
- **本地卷路径**：先写 `.partial`，成功后原子 `rename` 成 `.jsonl`；失败立即删除
  `.partial`，已成品文件不受影响。
- 失败时已从快照取出的那一页缓存到会话 `pending_page`：`last_seq` 退回该页之前，
  `GET .../pages` 会带 `"replayed_from_failure_buffer": true` 原样重放且不清除缓冲，
  只有重新转存成功才清，保证 at-least-once、一行不丢。
- `fail_after_rows`（仅演练用）：写入指定行数后主动模拟副本写失败。

## 本地开发（无 Docker 时）

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
export APP_DSN="postgresql://postgres@localhost:5432/appdb"
export APP_LOCAL_VOLUME=./volume
uvicorn app.main:app --reload
python -I tests/smoke_test.py          # 35 项端到端断言
python -I tests/deactivation_test.py   # 27 项停用/快照/跨区翻页/转存断言
python -I tests/concurrent_test.py     # 并发粗压
```

## 目录

```
app/            FastAPI 应用（main 路由 / db 连接池 / reports 长事务 /
                deactivation 停用区间 / dump 转存）
sql/schema.sql  六张表的 DDL（含停用区间表及其索引）
tests/          仅依赖标准库的端到端测试
docker-compose.yml / Dockerfile
```
