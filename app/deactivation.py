"""日志停用登记：按流水号闭区间登记/解除，供报表跳过错重放的日志。

设计要点
--------
* 只维护 ``log_deactivation`` 区间表，**从不逐条改写** ``deploy_log``：
  原文完整保留，值班员随时可按流水号排查；
* 每条登记是一段闭区间 ``[start_seq, end_seq]``（两端都算），落库时生成
  ``int8range(start_seq, end_seq, '[]')``，实际存储为半开区间 ``[start, end+1)``；
* 解除只把该登记的 ``status`` 改为 ``released``，不删除历史；某段日志是否停用
  永远由**当前仍 active 的登记区间并集**动态决定，因此按编号解除一条登记后，
  仍被其他登记覆盖的日志继续停用；
* 报表侧只使用两个索引点查：
  - ``seq_range @> pos``（GiST 部分索引）：当前流水号是否落在停用区，落在则一次
    跳到所有覆盖区间的最大 ``upper``（重叠区间一并跳过，不逐条遍历登记）；
  - ``lower(seq_range) >= pos ORDER BY lower LIMIT 1``（表达式部分索引）：下一个
    停用区的起点，用来把日志扫描限制在本页真正可见的区间内。
  翻页跨越大片停用记录时不会逐行扫描被停用的日志，也不会枚举与本页无关的登记。
"""
from __future__ import annotations

from typing import Any

import psycopg

# 与 BIGSERIAL 上限一致；生成 int8range(..., '[]') 时 upper = end + 1，
# 因此登记 end 必须小于该值，避免 upper 溢出。
MAX_SEQ = 9223372036854775807
MAX_END_SEQ = MAX_SEQ - 1

_COLUMNS = (
    "deactivation_id, start_seq, end_seq, reason, status, created_at, released_at"
)


class DeactivationError(ValueError):
    """登记参数不合法（HTTP 400）。"""


class DeactivationNotFound(LookupError):
    """登记编号不存在（HTTP 404）。"""


class AlreadyReleased(RuntimeError):
    """登记已解除（HTTP 409）。"""


# ---------------------------------------------------------------- 写操作
# 两条写路径都只碰 log_deactivation：单条 INSERT / 单条 UPDATE，天然原子，
# 失败时事务回滚，原有停用范围不会有任何变化。

def register(
    conn: psycopg.Connection,
    start_seq: int,
    end_seq: int,
    reason: str | None = None,
) -> dict[str, Any]:
    """登记一段闭区间 [start_seq, end_seq] 停用。"""
    if start_seq < 1:
        raise DeactivationError("起止流水号必须为正整数")
    if end_seq < start_seq:
        raise DeactivationError("结束流水号不能小于起始流水号")
    if end_seq > MAX_END_SEQ:
        raise DeactivationError("结束流水号超出支持范围")
    row = conn.execute(
        "INSERT INTO log_deactivation(start_seq, end_seq, reason) "
        f"VALUES (%s, %s, %s) RETURNING {_COLUMNS}",
        (start_seq, end_seq, reason),
    ).fetchone()
    return dict(row)


def release(conn: psycopg.Connection, deactivation_id: int) -> dict[str, Any]:
    """按登记编号解除；只改这一条登记，其他登记覆盖的日志继续停用。"""
    row = conn.execute(
        "UPDATE log_deactivation SET status='released', released_at=now() "
        f"WHERE deactivation_id=%s AND status='active' RETURNING {_COLUMNS}",
        (deactivation_id,),
    ).fetchone()
    if row is not None:
        return dict(row)
    existing = conn.execute(
        f"SELECT {_COLUMNS} FROM log_deactivation WHERE deactivation_id=%s",
        (deactivation_id,),
    ).fetchone()
    if existing is None:
        raise DeactivationNotFound(f"停用登记 {deactivation_id} 不存在")
    raise AlreadyReleased(f"停用登记 {deactivation_id} 已解除")


# ---------------------------------------------------------------- 读操作

def list_registrations(
    conn: psycopg.Connection,
    status: str = "all",
    limit: int = 200,
    after_id: int = 0,
) -> list[dict[str, Any]]:
    """按登记编号顺序列出登记（维护视图，运维核对用）。"""
    where = ["deactivation_id > %s"]
    params: list[Any] = [after_id]
    if status in ("active", "released"):
        where.append("status = %s")
        params.append(status)
    params.append(limit)
    rows = conn.execute(
        f"SELECT {_COLUMNS} FROM log_deactivation "
        f"WHERE {' AND '.join(where)} ORDER BY deactivation_id LIMIT %s",
        params,
    ).fetchall()
    return [dict(r) for r in rows]


def effective_ranges(conn: psycopg.Connection) -> list[dict[str, int]]:
    """当前仍生效的停用区间并集（合并重叠/相邻），按起始流水号排序。"""
    rows = conn.execute(
        "SELECT lower(r) AS start_seq, upper(r) - 1 AS end_seq "
        "FROM ("
        "  SELECT unnest(coalesce(range_agg(seq_range), '{}'::int8multirange)) AS r "
        "  FROM log_deactivation WHERE status='active'"
        ") u ORDER BY 1"
    ).fetchall()
    return [
        {"start_seq": int(r["start_seq"]), "end_seq": int(r["end_seq"])}
        for r in rows
    ]


# ---------------------------------------------------------------- 报表可见性
# 以下函数都只在一个连接上执行点查/区间统计；报表调用时传入的是承载
# REPEATABLE READ 长事务的连接，因此天然看到“打开报表那一刻”的停用状态。

def skip_block(conn: psycopg.Connection, pos: int) -> int | None:
    """若 pos 被停用，返回覆盖它的全部 active 区间的最大 upper（即下一条可见
    流水号）；未被停用返回 None。一次索引点查合并所有重叠登记，不逐条遍历。"""
    row = conn.execute(
        "SELECT max(upper(seq_range)) AS nxt FROM log_deactivation "
        "WHERE status='active' AND seq_range @> %s::bigint",
        (pos,),
    ).fetchone()
    value = row["nxt"] if isinstance(row, dict) else row[0]
    return int(value) if value is not None else None


def next_block_start(conn: psycopg.Connection, pos: int) -> int | None:
    """返回 >= pos 的下一个 active 停用区起点；调用前应确认 pos 未被停用。

    用表达式索引 ``lower(seq_range)`` + ``ORDER BY ... LIMIT 1``，取到第一个
    即停，不会扫描后续与本页无关的登记。
    """
    row = conn.execute(
        "SELECT lower(seq_range) AS nxt FROM log_deactivation "
        "WHERE status='active' AND lower(seq_range) >= %s::bigint "
        "ORDER BY lower(seq_range) LIMIT 1",
        (pos,),
    ).fetchone()
    if row is None:
        return None
    value = row["nxt"] if isinstance(row, dict) else row[0]
    return int(value) if value is not None else None


def fetch_visible(
    conn: psycopg.Connection, after_seq: int, limit: int
) -> list[dict[str, Any]]:
    """取 last_seq 之后、避开停用区的前 ``limit`` 条日志。

    只在可见空档里按主键区间取行；停用区通过区间跳跃整段跨过，
    不逐行扫描，也不会读取本页之后的停用登记。
    """
    if limit <= 0 or after_seq >= MAX_SEQ:
        return []
    rows: list[dict[str, Any]] = []
    pos = after_seq + 1
    want = limit
    while want > 0:
        jump = skip_block(conn, pos)
        if jump is not None:
            pos = jump
            continue
        block_start = next_block_start(conn, pos)
        if block_start is None:
            page = conn.execute(
                "SELECT seq, source, level, body, body_bytes, created_at "
                "FROM deploy_log WHERE seq >= %s ORDER BY seq LIMIT %s",
                (pos, want),
            ).fetchall()
        else:
            page = conn.execute(
                "SELECT seq, source, level, body, body_bytes, created_at "
                "FROM deploy_log WHERE seq >= %s AND seq < %s "
                "ORDER BY seq LIMIT %s",
                (pos, block_start, want),
            ).fetchall()
        if page:
            rows.extend(dict(r) for r in page)
            want -= len(page)
            if want == 0:
                break
        # 到这里说明 pos 到 block_start 之间的可见日志已取尽
        if block_start is None:
            break
        pos = block_start
    return rows


def visible_remaining(conn: psycopg.Connection, after_seq: int) -> tuple[int, int]:
    """快照内 last_seq 之后**可见**日志的行数与正文字节（排除停用区）。

    先用区间并集减去停用区得到可见空档，再只对这些空档做区间统计，
    被停用的海量日志不会被逐行扫描。统计范围以上界 ``max(seq)``（快照内
    最大流水号）封顶，不与更晚的、和本报表无关的停用登记做无谓聚合。
    """
    start = after_seq + 1
    top_row = conn.execute("SELECT max(seq) AS top FROM deploy_log").fetchone()
    top = top_row["top"] if isinstance(top_row, dict) else top_row[0]
    if top is None or int(top) < start:
        return 0, 0
    # 可见范围是 [start, top]，用半开区间 [start, top+1) 表示；
    # top 已是 BIGINT 上限时用无界上界，避免 top+1 溢出。
    bound = int(top) + 1 if int(top) < MAX_SEQ else None
    row = conn.execute(
        "WITH blocked AS MATERIALIZED ("
        "  SELECT coalesce(range_agg(seq_range), '{}'::int8multirange) AS m "
        "  FROM log_deactivation "
        "  WHERE status='active' AND seq_range && int8range(%s::bigint, %s::bigint, '[)')"
        "), visible AS ("
        "  SELECT unnest(int8multirange(int8range(%s::bigint, %s::bigint, '[)')) "
        "                - blocked.m) AS r "
        "  FROM blocked"
        ") "
        "SELECT coalesce(sum(part.c), 0) AS rows_left, "
        "       coalesce(sum(part.b), 0) AS bytes_left "
        "FROM visible CROSS JOIN LATERAL ("
        "  SELECT count(*) AS c, coalesce(sum(body_bytes), 0) AS b "
        "  FROM deploy_log "
        "  WHERE seq >= lower(visible.r) "
        "    AND (upper(visible.r) IS NULL OR seq < upper(visible.r))"
        ") part",
        (start, bound, start, bound),
    ).fetchone()
    return int(row["rows_left"]), int(row["bytes_left"])
