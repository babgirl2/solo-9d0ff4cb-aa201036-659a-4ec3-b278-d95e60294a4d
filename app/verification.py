"""双副本一致性核查。

核查语义（与需求逐条对应）：
- 核查开始时固定部署轮次(epoch)与两个副本（快照），只允许 AVAILABLE 的双副本部署发起；
- 两台节点分别返回带节点标识的模拟推理结果；
- 只有两份结果都到达，且结束时仍是该轮可用副本，才给出“一致/差异”并展示两份结果；
- 核查期间节点失联、副本被撤销或轮次发生变化，即使随后恢复，也判定“无法判定”，
  已收到的结果原样保留展示；
- 迟到响应只写入本核查，终态后到达的响应被丢弃，绝不覆盖更新的核查。
"""
from __future__ import annotations

import asyncio
import uuid
from datetime import datetime, timezone
from typing import Any

from fastapi import HTTPException

from . import config, db, models, node_client, service

_bg_tasks: set[asyncio.Task] = set()


def now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _spawn(coro) -> None:
    task = asyncio.create_task(coro)
    _bg_tasks.add(task)
    task.add_done_callback(_bg_tasks.discard)

    def _watch(t: asyncio.Task) -> None:
        if t.cancelled():
            return
        exc = t.exception()
        if exc:
            print(f"[verification-task] {exc.__class__.__name__}: {exc}")

    task.add_done_callback(_watch)


def _log(conn, event_type: str, detail: str, check_id: str,
         deployment_id: str, node_id: str | None = None) -> None:
    conn.execute(
        "INSERT INTO events(deployment_id,replica_id,node_id,event_type,detail,created_at) "
        "VALUES(?,?,?,?,?,?)",
        (deployment_id, check_id, node_id, event_type, detail, now()),
    )


# ---------------------------------------------------------------- 发起核查
def start_check(deployment_id: str, input_text: str) -> dict:
    input_text = (input_text or "").strip()
    if not input_text:
        raise HTTPException(400, "测试文本不能为空")
    if len(input_text) > 4000:
        raise HTTPException(400, "测试文本过长（上限 4000 字）")

    check_id = "chk-" + uuid.uuid4().hex[:10]
    with db.tx() as conn:
        dep = conn.execute(
            "SELECT * FROM deployments WHERE id=?", (deployment_id,)
        ).fetchone()
        if not dep:
            raise HTTPException(404, "部署不存在")
        if dep["replica_count"] != 2:
            raise HTTPException(409, "仅双副本部署可做一致性核查")
        if dep["status"] != models.DEP_AVAILABLE:
            raise HTTPException(
                409, f"仅“可用”部署可核查，当前为 {models.DEP_STATUS_CN[dep['status']]}")

        # 固定当前轮次的两个副本（快照）
        reps = conn.execute(
            "SELECT * FROM replicas WHERE deployment_id=? AND epoch=? ORDER BY seq",
            (deployment_id, dep["epoch"]),
        ).fetchall()
        loaded = [r for r in reps if r["status"] == models.REP_LOADED]
        if len(loaded) != 2:
            raise HTTPException(409, "当前轮次可用副本不足两个，无法核查")

        ts = now()
        conn.execute(
            "INSERT INTO verification_checks(id,deployment_id,model_name,input_text,"
            "epoch,status,reason,created_at,finalized_at) VALUES(?,?,?,?,?,?,?,?,?)",
            (check_id, deployment_id, dep["model_name"], input_text, dep["epoch"],
             models.CHECK_RUNNING, "已发起，等待两台节点返回结果", ts, None),
        )
        for r in loaded:
            conn.execute(
                "INSERT INTO verification_results(check_id,replica_id,node_id,seq,epoch,"
                "status,output,node_label,error,received_at) VALUES(?,?,?,?,?,?,?,?,?,?)",
                (check_id, r["id"], r["node_id"], r["seq"], r["epoch"],
                 models.CHK_PENDING, None, config.NODE_MAP[r["node_id"]].name, None, None),
            )
        _log(conn, "CHECK_START",
             f"发起一致性核查 {check_id}：固定 epoch={dep['epoch']} 的两个副本 "
             f"{loaded[0]['id']}、{loaded[1]['id']}，测试文本「{input_text[:30]}」",
             check_id, deployment_id)

    for r in loaded:
        _spawn(_infer_one(check_id, r["id"], r["node_id"], dep["model_name"],
                          dep["epoch"], input_text))
    return get_check(check_id)


# ---------------------------------------------------------------- 单节点推理
async def _infer_one(check_id: str, replica_id: str, node_id: str,
                     model_name: str, epoch: int, input_text: str) -> None:
    node = config.NODE_MAP[node_id]
    result = await node_client.infer(node.base_url, model_name, replica_id,
                                     epoch, input_text)
    with db.tx() as conn:
        check = conn.execute(
            "SELECT * FROM verification_checks WHERE id=?", (check_id,)
        ).fetchone()
        if not check:
            return
        # 迟到响应：核查已结束（终态）或已被更新核查取代 -> 丢弃，绝不覆盖
        if check["status"] != models.CHECK_RUNNING:
            _log(conn, "CHECK_LATE_DROP",
                 f"来自 {node.name} 的迟到推理响应被丢弃：核查已处于 {check['status']}",
                 check_id, check["deployment_id"], node_id)
            return
        row = conn.execute(
            "SELECT * FROM verification_results WHERE check_id=? AND replica_id=?",
            (check_id, replica_id),
        ).fetchone()
        if not row or row["status"] != models.CHK_PENDING:
            return  # 已被超时/取代流程处置，迟到结果不复活

        if result.ok:
            data = result.data or {}
            conn.execute(
                "UPDATE verification_results SET status=?,output=?,node_label=?,"
                "error=?,received_at=? WHERE check_id=? AND replica_id=?",
                (models.CHK_RECEIVED, data.get("output", ""),
                 data.get("node_name") or node.name, None, now(), check_id, replica_id),
            )
            service.mark_node_online(node_id)
            _log(conn, "CHECK_RESULT", f"{node.name} 返回推理结果",
                 check_id, check["deployment_id"], node_id)
        elif result.transport_failed:
            conn.execute(
                "UPDATE verification_results SET status=?,error=?,received_at=? "
                "WHERE check_id=? AND replica_id=?",
                (models.CHK_NODE_LOST, result.error, now(), check_id, replica_id),
            )
            service.mark_node_lost(node_id, result.error)
            _log(conn, "CHECK_NODE_LOST",
                 f"{node.name} 推理调用失联：{result.error}，核查无法判定",
                 check_id, check["deployment_id"], node_id)
        else:
            conn.execute(
                "UPDATE verification_results SET status=?,error=?,received_at=? "
                "WHERE check_id=? AND replica_id=?",
                (models.CHK_NODE_ERROR, result.error, now(), check_id, replica_id),
            )
            _log(conn, "CHECK_NODE_ERROR",
                 f"{node.name} 推理显式失败：{result.error}，核查无法判定",
                 check_id, check["deployment_id"], node_id)

        _try_finalize(conn, check_id)


# ---------------------------------------------------------------- 快照校验与终态
def _snapshot_invalid(conn, check) -> str | None:
    """核查结束时确认固定的轮次与两个副本仍然有效。返回失效原因，None 表示仍有效。"""
    dep = conn.execute(
        "SELECT * FROM deployments WHERE id=?", (check["deployment_id"],)
    ).fetchone()
    if not dep:
        return "部署已不存在"
    if dep["epoch"] != check["epoch"]:
        return (f"部署轮次已变化：核查固定 epoch={check['epoch']}，"
                f"当前 epoch={dep['epoch']}")
    rows = conn.execute(
        "SELECT * FROM verification_results WHERE check_id=? ORDER BY seq", (check["id"],)
    ).fetchall()
    for row in rows:
        rep = conn.execute(
            "SELECT * FROM replicas WHERE id=? AND epoch=?",
            (row["replica_id"], check["epoch"]),
        ).fetchone()
        if not rep:
            return f"副本 {row['replica_id']} 已被撤销"
        if rep["status"] != models.REP_LOADED:
            return (f"副本 {row['replica_id']} 不再是可用状态"
                    f"（{models.REP_STATUS_CN.get(rep['status'], rep['status'])}）")
        rt = service.NODE_RUNTIME.get(row["node_id"])
        if rt and rt["online"] is False:
            return f"节点 {row['node_id']} 核查期间失联"
    return None


def _finalize(conn, check_id: str, status: str, reason: str) -> None:
    conn.execute(
        "UPDATE verification_checks SET status=?,reason=?,finalized_at=? WHERE id=?",
        (status, reason, now(), check_id),
    )
    dep_id = conn.execute(
        "SELECT deployment_id FROM verification_checks WHERE id=?", (check_id,)
    ).fetchone()["deployment_id"]
    _log(conn, "CHECK_" + status, reason, check_id, dep_id)


def _try_finalize(conn, check_id: str) -> None:
    check = conn.execute(
        "SELECT * FROM verification_checks WHERE id=?", (check_id,)
    ).fetchone()
    if not check or check["status"] != models.CHECK_RUNNING:
        return
    rows = conn.execute(
        "SELECT * FROM verification_results WHERE check_id=? ORDER BY seq", (check_id,)
    ).fetchall()

    # 1) 失联 / 显式失败：立即无法判定（即使只有一个节点出问题）
    bad = [r for r in rows if r["status"] in
           (models.CHK_NODE_LOST, models.CHK_NODE_ERROR, models.CHK_SUPERSEDED)]
    if bad:
        r = bad[0]
        reason = (f"节点 {r['node_label']} 出现{models.CHK_RESULT_CN[r['status']]}"
                  f"：{r['error'] or '未说明'}，无法判定（已收到的结果保留展示）")
        _finalize(conn, check_id, models.CHECK_UNDECIDABLE, reason)
        return

    # 2) 轮询兜底标记的超时
    timed_out = [r for r in rows if r["status"] == models.CHK_TIMED_OUT]
    if timed_out:
        _finalize(conn, check_id, models.CHECK_UNDECIDABLE,
                  f"等待超过 {config.VERIFY_TIMEOUT:.0f}s 仍有节点未返回结果，无法判定"
                  "（已收到的结果保留展示）")
        return

    # 3) 两份结果都到达：结束前再次校验固定轮次与副本仍然有效
    if all(r["status"] == models.CHK_RECEIVED for r in rows):
        invalid = _snapshot_invalid(conn, check)
        if invalid:
            _finalize(conn, check_id, models.CHECK_UNDECIDABLE,
                      f"核查期间固定轮次/副本失效：{invalid}，无法判定"
                      "（已收到的结果保留展示）")
            return
        outputs = {r["output"] for r in rows}
        if len(outputs) == 1:
            _finalize(conn, check_id, models.CHECK_CONSISTENT,
                      "两份结果均已到达且内容一致（节点标识不同属正常）")
        else:
            _finalize(conn, check_id, models.CHECK_DIFFERENT,
                      "两份结果均已到达但内容存在差异，请对比下方两份输出")
        return
    # 仍有 PENDING：继续等待，由 poll_checks 兜底超时/快照失效


# ---------------------------------------------------------------- 轮询兜底
async def poll_checks() -> None:
    """兜底处理：超时未返回、核查期间轮次/副本/节点变化（即使响应尚未返回）。"""
    running = db.query(
        "SELECT * FROM verification_checks WHERE status=? ORDER BY created_at",
        (models.CHECK_RUNNING,),
    )
    for check in running:
        with db.tx() as conn:
            cur = conn.execute(
                "SELECT * FROM verification_checks WHERE id=?", (check["id"],)
            ).fetchone()
            if cur["status"] != models.CHECK_RUNNING:
                continue
            rows = conn.execute(
                "SELECT * FROM verification_results WHERE check_id=? ORDER BY seq",
                (check["id"],)
            ).fetchall()

            # 快照失效（轮次变化/副本撤销/节点失联）：立即无法判定，
            # 之后即使节点恢复、迟到响应到达，终态也不再改变
            invalid = _snapshot_invalid(conn, cur)
            if invalid:
                for r in rows:
                    if r["status"] == models.CHK_PENDING:
                        conn.execute(
                            "UPDATE verification_results SET status=?,error=?,received_at=? "
                            "WHERE check_id=? AND replica_id=?",
                            (models.CHK_SUPERSEDED, invalid, now(),
                             check["id"], r["replica_id"]),
                        )
                _finalize(conn, check["id"], models.CHECK_UNDECIDABLE,
                          f"核查期间固定轮次/副本失效：{invalid}，无法判定"
                          "（已收到的结果保留展示）")
                continue

            waited = (datetime.now(timezone.utc) -
                      datetime.fromisoformat(cur["created_at"])).total_seconds()
            if waited >= config.VERIFY_TIMEOUT:
                for r in rows:
                    if r["status"] == models.CHK_PENDING:
                        conn.execute(
                            "UPDATE verification_results SET status=? WHERE check_id=? AND replica_id=?",
                            (models.CHK_TIMED_OUT, check["id"], r["replica_id"]),
                        )
                _try_finalize(conn, check["id"])


# ---------------------------------------------------------------- 查询
def _serialize(check_row) -> dict[str, Any]:
    rows = db.query(
        "SELECT * FROM verification_results WHERE check_id=? ORDER BY seq",
        (check_row["id"],),
    )
    d = dict(check_row)
    d["status_cn"] = models.CHECK_STATUS_CN[check_row["status"]]
    d["results"] = []
    for r in rows:
        rr = dict(r)
        rr["status_cn"] = models.CHK_RESULT_CN[r["status"]]
        d["results"].append(rr)
    d["received_count"] = sum(1 for r in rows if r["status"] == models.CHK_RECEIVED)
    return d


def get_check(check_id: str) -> dict:
    row = db.query_one(
        "SELECT * FROM verification_checks WHERE id=?", (check_id,))
    if not row:
        raise HTTPException(404, "核查记录不存在")
    return _serialize(row)


def list_checks(limit: int = 20) -> list[dict]:
    # rowid 单调递增，保证同秒创建的核查也严格按发起先后倒序
    rows = db.query(
        "SELECT * FROM verification_checks ORDER BY rowid DESC LIMIT ?", (limit,))
    return [_serialize(r) for r in rows]


def list_checks_for_deployment(deployment_id: str, limit: int = 10) -> list[dict]:
    rows = db.query(
        "SELECT * FROM verification_checks WHERE deployment_id=? "
        "ORDER BY rowid DESC LIMIT ?",
        (deployment_id, limit),
    )
    return [_serialize(r) for r in rows]
