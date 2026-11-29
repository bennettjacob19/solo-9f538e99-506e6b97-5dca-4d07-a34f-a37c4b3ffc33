#!/usr/bin/env python3
"""停用登记 / 解除 / 快照隔离 / 跨区翻页 / 转存 专项端到端测试。

仅依赖标准库（python -I 运行）。为不干扰既有 35 项冒烟测试的数据，
本脚本会先追加一段独立部署日志，并用该段流水号做全部断言：

1. 登记起止流水号后，日志原文仍可按流水号查到（只登记区间，不改写日志）；
2. 重叠登记的按编号解除：只解除一条，仍被其他登记覆盖的继续停用；
3. 跨大片停用区翻页：跳过错重放日志，页内只含可见流水号；
4. 报表打开后登记/解除停用都不改变它能读到的日志（快照隔离）；
5. 转存按可见集合计算未读行数与正文字节，副本只写这些未读日志；
6. 登记参数非法时原有停用范围照旧（失败不改变状态）。
"""
from __future__ import annotations

import json
import sys
import urllib.error
import urllib.request

BASE = "http://127.0.0.1:8000"
PASS = 0


def call(method: str, path: str, body: dict | None = None, expect: int = 200):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        BASE + path,
        data=data,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            status, payload = resp.status, json.loads(resp.read() or b"{}")
    except urllib.error.HTTPError as e:
        status, payload = e.code, json.loads(e.read() or b"{}")
    assert status == expect, f"{method} {path} 期望 {expect} 实得 {status}: {payload}"
    return payload


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS
    assert cond, f"❌ {name} {detail}"
    PASS += 1
    print(f"  ✓ {name} {detail}")


def append_batch(bodies: list[str]) -> list[int]:
    call("POST", "/logs/batch",
         {"items": [{"source": "deact-test", "body": b} for b in bodies]}, 201)
    rows = call("GET", "/logs?after_seq=0&limit=100000")["items"]
    by_body = {r["body"]: r["seq"] for r in rows if r["source"] == "deact-test"}
    return [by_body[b] for b in bodies]


def effective_ranges() -> list[tuple[int, int]]:
    return [(r["start_seq"], r["end_seq"])
            for r in call("GET", "/deactivations/effective")["ranges"]]


def all_seqs(rid: str, limit: int = 100000) -> list[int]:
    return [i["seq"] for i in call("GET", f"/reports/{rid}/pages?limit={limit}")["items"]]


def main() -> None:
    total_before = call("GET", "/logs?after_seq=0&limit=100000")["count"]
    print(f"（库内已有日志 {total_before} 条，追加专项测试段）")

    print("== A. 登记闭区间：两端都算，原文保留，不改写日志 ==")
    seqs = append_batch([f"deact-block-{i}" for i in range(12)])
    # 停用 seqs[2]..seqs[8]（含两端）
    d1 = call("POST", "/deactivations",
              {"start_seq": seqs[2], "end_seq": seqs[8], "reason": "误重放"}, 201)
    check("登记返回登记编号与闭区间", d1["deactivation_id"] > 0
          and d1["start_seq"] == seqs[2] and d1["end_seq"] == seqs[8])
    check("登记只写区间表、状态为 active", d1["status"] == "active")
    raw = call("GET", "/logs?after_seq=0&limit=100000")["items"]
    kept = {r["seq"] for r in raw}
    check("被停用日志原文仍可按流水号查到",
          all(s in kept for s in seqs[2:9]))
    detail = call("GET", f"/logs/{seqs[3]}")
    check("按流水号直查原文且标记被停用",
          detail["body"] == "deact-block-3" and detail["deactivated"] is True
          and detail["covered_by"][0]["start_seq"] == seqs[2])
    check("/logs 不因停用隐藏原文", len(raw) >= 12)
    check("生效区间为单段闭区间", (seqs[2], seqs[8]) in effective_ranges())

    print("== B. 重叠登记 + 按编号解除：仍被覆盖的继续停用 ==")
    call("POST", "/deactivations",
         {"start_seq": seqs[5], "end_seq": seqs[10]}, 201)
    check("两段登记重叠后并集合并为一段",
          (seqs[2], seqs[10]) in effective_ranges()
          and len([r for r in effective_ranges()
                   if r[0] <= seqs[2] <= r[1]]) == 1)
    # 解除第一条（seqs[2]..seqs[8]），seqs[5]..seqs[10] 仍覆盖 5..10
    rel = call("POST", f"/deactivations/{d1['deactivation_id']}/release")
    check("解除成功且登记转 released", rel["status"] == "released"
          and rel["released_at"] is not None)
    check("解除后生效区间只剩第二条登记",
          effective_ranges()[-1] == (seqs[5], seqs[10]))
    rid = call("POST", "/reports", {}, 201)["report_id"]
    got = all_seqs(rid)
    check("解除后仍被其他登记覆盖的日志继续停用",
          seqs[5] not in got and seqs[8] not in got and seqs[10] not in got)
    check("仅第一条独有的覆盖段恢复可见",
          seqs[2] in got and seqs[3] in got and seqs[4] in got)
    check("解除区间之外的日志不受影响",
          seqs[0] in got and seqs[1] in got and seqs[11] in got)
    check("重复解除同一编号返回 409",
          "已解除" in call("POST", f"/deactivations/{d1['deactivation_id']}/release",
                           expect=409)["detail"])
    call("POST", f"/reports/{rid}/close")

    print("== C. 跨大片停用区翻页：不逐行扫被停用日志 ==")
    big = append_batch([f"big-block-{i}" for i in range(60)])
    # 停用 big[3]..big[57]：区前仅剩 big[0..2]，区后仅剩 big[58..59]
    call("POST", "/deactivations",
         {"start_seq": big[3], "end_seq": big[57], "reason": "大段误重放"}, 201)
    rid = call("POST", "/reports", {}, 201)["report_id"]
    # 本段之前仍可见的既有日志条数（期间无新写入，快照与当前一致）
    ranges = effective_ranges()

    def visible(seq: int) -> bool:
        return not any(a <= seq <= b for a, b in ranges)


    prefix_count = sum(
        1 for r in call("GET", "/logs?after_seq=0&limit=100000")["items"]
        if r["seq"] < big[0] and visible(r["seq"])
    )
    prefix_page = call("GET", f"/reports/{rid}/pages?limit={prefix_count}")
    check("前缀既有可见日志翻页完整且不越过本段",
          len(prefix_page["items"]) == prefix_count
          and (not prefix_page["items"] or prefix_page["items"][-1]["seq"] < big[0]))
    page1 = call("GET", f"/reports/{rid}/pages?limit=3")
    check("第一页取到停用区之前的可见日志",
          [i["seq"] for i in page1["items"]] == big[0:3], str([i["seq"] for i in page1["items"]]))
    page2 = call("GET", f"/reports/{rid}/pages?limit=3")
    check("跨停用区后直接续到区后日志（区间跳跃，不返回停用行）",
          [i["seq"] for i in page2["items"]] == [big[58], big[59]],
          str([i["seq"] for i in page2["items"]]))
    check("跨区页游标落在区后而非停用区内",
          page2["next_cursor_last_seq"] == big[59])
    rem = call("GET", f"/reports/{rid}/remaining")
    check("剩余统计按可见集合计算", rem["rows_left"] == 0,
          f"rows_left={rem['rows_left']}")
    call("POST", f"/reports/{rid}/close")

    # 另开一份报表直接转存：副本只写该快照内的可见未读日志
    rid2 = call("POST", "/reports", {}, 201)["report_id"]
    rem2 = call("GET", f"/reports/{rid2}/remaining")
    dump = call("POST", f"/reports/{rid2}/dump",
                {"db_staging_cap": 10_000_000, "local_volume_cap": 0})
    check("转存行数等于该报表可见未读行数",
          dump["rows_copied"] == rem2["rows_left"], f"copied={dump['rows_copied']}")
    check("转存正文字节等于该报表可见未读字节",
          dump["new_body_bytes"] == rem2["bytes_left"])
    # 用维护接口核对：副本只含当前快照的可见日志
    blocked = effective_ranges()
    all_rows = call("GET", "/logs?after_seq=0&limit=100000")["items"]
    visible_rows = [r for r in all_rows
                    if not any(a <= r["seq"] <= b for a, b in blocked)]
    check("副本只含可见日志（行数与字节均按可见集合）",
          dump["new_body_bytes"] == sum(r["body_bytes"] for r in visible_rows)
          and dump["rows_copied"] == len(visible_rows),
          f"copied={dump['rows_copied']} visible={len(visible_rows)}")
    call("POST", f"/reports/{rid2}/close", expect=404)

    print("== D. 打开后登记/解除不改变报表能读到的日志（快照隔离）==")
    snap = append_batch([f"snap-{i}" for i in range(8)])
    # 打开前先记录此刻的可见集合，作为快照基线
    base_ranges = effective_ranges()
    baseline = [
        r["seq"] for r in call("GET", "/logs?after_seq=0&limit=100000")["items"]
        if not any(a <= r["seq"] <= b for a, b in base_ranges)
    ]
    rid = call("POST", "/reports", {}, 201)["report_id"]
    first = call("GET", f"/reports/{rid}/pages?limit=3")
    # 打开后登记两段停用
    call("POST", "/deactivations",
         {"start_seq": snap[2], "end_seq": snap[5], "reason": "打开后登记"}, 201)
    call("POST", "/deactivations", {"start_seq": snap[0], "end_seq": snap[1]}, 201)
    rest = all_seqs(rid)
    got = [i["seq"] for i in first["items"]] + rest
    check("打开后新登记的停用不影响已打开报表", got == baseline)
    # 再打开一份报表（快照已含两段登记），随后解除其中一段
    rid_old = call("POST", "/reports", {}, 201)["report_id"]
    first_old = call("GET", f"/reports/{rid_old}/pages?limit=3")
    expected_old = [s for s in baseline
                    if not (snap[0] <= s <= snap[5])]
    regs = call("GET", "/deactivations?status=active&limit=200")["items"]
    target = [r for r in regs if r["start_seq"] == snap[2] and r["end_seq"] == snap[5]]
    call("POST", f"/deactivations/{target[0]['deactivation_id']}/release")
    rest_old = all_seqs(rid_old)
    got_old = [i["seq"] for i in first_old["items"]] + rest_old
    check("打开后解除停用也不改变已打开报表", got_old == expected_old)
    # 解除后的新报表重新看见仅被该登记覆盖的日志
    rid_new = call("POST", "/reports", {}, 201)["report_id"]
    new_seqs = all_seqs(rid_new)
    check("解除后新报表看见恢复的日志",
          snap[2] in new_seqs and snap[5] in new_seqs)
    check("仍被其他登记覆盖的日志继续停用",
          snap[0] not in new_seqs and snap[1] not in new_seqs)
    call("POST", f"/reports/{rid}/close")
    call("POST", f"/reports/{rid_old}/close")
    call("POST", f"/reports/{rid_new}/close")

    print("== E. 失败不改动原有停用范围 ==")
    before_ranges = effective_ranges()
    call("POST", "/deactivations", {"start_seq": 9, "end_seq": 3}, expect=400)
    call("POST", "/deactivations", {"start_seq": 0, "end_seq": 3}, expect=422)
    check("非法登记后原有停用范围照旧", effective_ranges() == before_ranges)
    call("POST", "/deactivations/999999999/release", expect=404)
    check("解除不存在编号后原有停用范围照旧", effective_ranges() == before_ranges)

    print(f"\n全部 {PASS} 项断言通过 ✅")


if __name__ == "__main__":
    main()
