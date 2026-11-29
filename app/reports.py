"""报表会话：每份报表 = 一条 REPEATABLE READ 长读事务（打开即固定快照）。

设计要点
--------
* 长事务连接独立创建、不进连接池，整个报表生命周期保持打开；
* 快照在打开时（第一条语句）固定，之后新写入/更正/删除的日志，
  以及新登记或解除的停用，报表都看不到，也不会改变它能读到的日志；
* 按流水号 ``last_seq`` 续页翻页，每次翻页在**快照内**查询：
  - 用 ``log_deactivation`` 的区间索引整段跳过停用区（区间跳跃），
    不逐行扫描被停用的日志；
  - 只在可见空档里按 ``seq`` 主键区间取行，不遍历与本页无关的停用登记；
* 打开报表时不预扫停用登记：登记信息只在真正翻页 / 统计 / 转存时才点查；
* 已交付页通过 ``report.last_seq`` 记录，转存只处理尚未交付的可见日志；
* 每个会话自带锁，翻页与转存串行化；另用一把全局锁保护会话注册表。
"""
from __future__ import annotations

import threading
import uuid
from dataclasses import dataclass
from typing import Any, Callable

import psycopg
from psycopg.rows import dict_row

from . import db, deactivation


class ReportClosedError(RuntimeError):
    pass


@dataclass
class ReportSession:
    report_id: uuid.UUID
    conn: psycopg.Connection
    lock: threading.RLock
    reader_pid: int
    xact_id: int
    last_seq: int = 0
    closed: bool = False
    archived_dump_id: uuid.UUID | None = None
    # 副本写失败时，已取出但尚未落盘的那一页先缓存于此，
    # 下次转存优先补写，保证不因失败丢行。
    pending_page: list[dict[str, Any]] | None = None


class ReportRegistry:
    def __init__(self) -> None:
        self._guard = threading.RLock()
        self._sessions: dict[uuid.UUID, ReportSession] = {}

    def open(self) -> ReportSession:
        report_id = uuid.uuid4()
        # 独立连接承载长读事务，不占用连接池
        conn = db.connect()
        conn.row_factory = dict_row
        try:
            # 固定打开时刻的快照；READ ONLY 让事务语义更明确。
            # psycopg 在事务级设置 isolation/read_only，事务第一条语句即固定
            # 快照，之后所有查询（包括停用区判断）都复用同一快照。
            # 此处不查询、不预扫停用登记。
            conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
            conn.read_only = True
            row = conn.execute(
                "SELECT pg_backend_pid() AS pid, txid_current() AS xid"
            ).fetchone()
            reader_pid, xact_id = int(row["pid"]), int(row["xid"])
            session = ReportSession(
                report_id=report_id,
                conn=conn,
                lock=threading.RLock(),
                reader_pid=reader_pid,
                xact_id=xact_id,
            )
            with db.pool.connection() as wconn:
                wconn.execute(
                    "INSERT INTO report(report_id, status, reader_pid, snapshot_xmin) "
                    "VALUES (%s,'open',%s,%s)",
                    (report_id, reader_pid, xact_id),
                )
                wconn.commit()
        except Exception:
            conn.close()
            raise
        with self._guard:
            self._sessions[report_id] = session
        return session

    def get(self, report_id: uuid.UUID) -> ReportSession:
        with self._guard:
            session = self._sessions.get(report_id)
        if session is None or session.closed:
            raise ReportClosedError(f"报表 {report_id} 不存在或已关闭")
        return session

    def get_if_open(self, report_id: uuid.UUID) -> ReportSession | None:
        with self._guard:
            session = self._sessions.get(report_id)
        if session is not None and not session.closed:
            return session
        return None

    def remove(self, session: ReportSession) -> None:
        with self._guard:
            self._sessions.pop(session.report_id, None)

    def list_open(self) -> list[dict[str, Any]]:
        with self._guard:
            sessions = list(self._sessions.values())
        out = []
        for s in sessions:
            out.append(
                {
                    "report_id": str(s.report_id),
                    "reader_pid": s.reader_pid,
                    "snapshot_xact_id": s.xact_id,
                    "last_seq": s.last_seq,
                    "closed": s.closed,
                }
            )
        return out


registry = ReportRegistry()


# ---------------------------------------------------------------- 快照内读取
# 全部查询都跑在报表的长事务连接上，因而共用打开时固定的快照；
# 停用区判断与区间跳跃统一由 deactivation 模块完成。

def _fetch_visible(
    session: ReportSession, after_seq: int, limit: int
) -> list[dict[str, Any]]:
    return deactivation.fetch_visible(session.conn, after_seq, limit)


def _visible_remaining(session: ReportSession, after_seq: int) -> tuple[int, int]:
    return deactivation.visible_remaining(session.conn, after_seq)


def fetch_page(session: ReportSession, limit: int) -> tuple[list[dict[str, Any]], bool]:
    """按流水号续页取下一页可见日志，并登记已交付的最后流水号。

    跳过停用区时只做区间索引点查，不逐行读取被停用的日志。
    若上次转存失败留下了 pending_page（已取出但未落成副本的一页），
    把它原样重放给值班员并保留缓冲（at-least-once），不推进 last_seq、
    不清空——只有成功的转存 drain 才能清它，保证失败后一行都不会丢。
    返回 (rows, replayed_from_failure_buffer)。
    """
    with session.lock:
        if session.closed:
            raise ReportClosedError("报表已关闭")
        if session.pending_page:
            return list(session.pending_page), True
        rows = _fetch_visible(session, session.last_seq, limit)
        if rows:
            session.last_seq = int(rows[-1]["seq"])
            with db.pool.connection() as wconn:
                wconn.execute(
                    "UPDATE report SET last_seq=%s WHERE report_id=%s",
                    (session.last_seq, session.report_id),
                )
                wconn.commit()
        return rows, False


def estimate_remaining(session: ReportSession) -> dict[str, int]:
    """快照内统计尚未交付的**可见**日志行数与正文字节。

    可见集合 = ``seq > last_seq`` 减去停用区；被停用的日志只按区间跳过，
    不做逐行扫描。
    """
    with session.lock:
        if session.closed:
            raise ReportClosedError("报表已关闭")
        rows_left, bytes_left = _visible_remaining(session, session.last_seq)
        return {"rows_left": rows_left, "bytes_left": bytes_left}


def drain(
    session: ReportSession,
    batch_size: int,
    consume: Callable[[list[dict[str, Any]]], None],
    fail_after_rows: int | None = None,
) -> dict[str, int]:
    """凭打开时固定的快照读完当时尚未交付的全部**可见**日志，分批交给 consume。

    失败语义（满足“副本写失败 → 清掉半份副本，原事务和快照仍可用”）：
    * consume 抛错时本函数原样向上抛，不更新 last_seq；
    * 出错那一批已从快照取出，缓存到 session.pending_page，
      下次 drain / fetch_page 先补它，保证一行不丢；
    * 调用方负责回滚/删除半份副本，长事务连接与快照全程不动。

    fail_after_rows 不为 None 时，累计交付达到该值即抛错，用于演练失败路径。
    """
    delivered = 0
    total_bytes = 0
    with session.lock:
        if session.closed:
            raise ReportClosedError("报表已关闭")

        def _handle(page: list[dict[str, Any]]) -> None:
            nonlocal delivered, total_bytes
            consume(page)  # 回调抛错：外层捕获并缓存该页
            delivered += len(page)
            total_bytes += sum(int(r["body_bytes"]) for r in page)
            session.last_seq = int(page[-1]["seq"])

        def _fail(page: list[dict[str, Any]], message: str) -> None:
            # 失败页已取出：缓存重放，并把 last_seq 退回该页之前，
            # 使 estimate_remaining 仍把这页算作未读，重试一行不丢。
            session.pending_page = page
            session.last_seq = int(page[0]["seq"]) - 1
            raise RuntimeError(message)

        # 1. 先补写上次失败缓存的页（成功后才清缓冲、才推进 last_seq）
        if session.pending_page:
            page = session.pending_page
            prev_seq = session.last_seq
            try:
                _handle(page)
            except Exception:
                session.last_seq = prev_seq
                raise
            session.pending_page = None
            if fail_after_rows is not None and delivered >= fail_after_rows:
                _fail(page, f"注入故障：补写 {delivered} 行后模拟副本写入失败")

        # 2. 继续从原快照按可见区间向后读；每批只做区间点查 + 主键范围扫描，
        #    跨越大片停用区时按区间整段跳过，不逐行读取被停用的日志。
        while True:
            page = _fetch_visible(session, session.last_seq, batch_size)
            if not page:
                break
            prev_seq = session.last_seq
            try:
                _handle(page)
            except Exception:
                session.last_seq = prev_seq
                session.pending_page = page
                raise
            if fail_after_rows is not None and delivered >= fail_after_rows:
                _fail(page, f"注入故障：已写 {delivered} 行后模拟副本写入失败")
    return {"rows_drained": delivered, "bytes_drained": total_bytes}


def close(session: ReportSession) -> None:
    """结束长读事务并断开连接（幂等）。"""
    with session.lock:
        if session.closed:
            return
        try:
            # READ ONLY 事务统一 rollback 结束
            session.conn.rollback()
        finally:
            session.conn.close()
            session.closed = True
    registry.remove(session)
