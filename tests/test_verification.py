"""双副本一致性核查专项自测。

覆盖需求：
- 正常双副本结果一致，输出带节点标识；
- 故障面板令单台节点返回分歧结果 -> 判定差异；
- 核查期间节点失联 -> 无法判定，已收到的结果保留，恢复/迟到不翻案；
- 迟到响应不能覆盖较新核查；
- 核查期间轮次变化/副本被撤销 -> 无法判定；
- 延迟但在超时内到达仍可判定；慢到超时 -> 无法判定；
- 非可用/单副本部署拒绝发起。
"""
from __future__ import annotations

import asyncio

import pytest

from app import config, models, service
from app import verification as verify_svc
from tests.conftest import deploy_available_dual, wait_for


async def _start_check(client, dep_id, text="测试输入-一致性"):
    r = await client.post(f"/api/deployments/{dep_id}/verify",
                          json={"input_text": text})
    assert r.status_code == 201, r.text
    return r.json()


async def _check_terminal(client, check_id, timeout=12.0):
    return await wait_for(client, f"/api/verifications/{check_id}", "status",
                          {models.CHECK_CONSISTENT, models.CHECK_DIFFERENT,
                           models.CHECK_UNDECIDABLE}, timeout)


def _by_node(check):
    return {r["node_id"]: r for r in check["results"]}


async def _feed_late(check_id, replica_id, node_id, result):
    """绕过真实 HTTP，直接驱动单个推理响应的落库逻辑，模拟迟到响应。"""
    from app import node_client
    original = node_client.infer

    async def fake_infer(base_url, model_name, rid, epoch, input_text):
        return result

    node_client.infer = fake_infer
    verify_svc.node_client.infer = fake_infer
    try:
        await verify_svc._infer_one(check_id, replica_id, node_id,
                                    "late-model", 1, "迟到覆盖演练")
    finally:
        node_client.infer = original
        verify_svc.node_client.infer = original


@pytest.mark.asyncio
async def test_v01_dual_replica_consistent_with_node_labels(client):
    dep, dep_id = await deploy_available_dual(client)
    reps = [r for r in dep["replicas"] if r["epoch"] == dep["epoch"]]
    assert len(reps) == 2 and {r["node_id"] for r in reps} == {"node-a", "node-b"}

    check = await _start_check(client, dep_id, "今天天气怎么样")
    # 发起时固定轮次与两个副本
    assert check["epoch"] == dep["epoch"]
    assert check["status"] == models.CHECK_RUNNING
    assert {r["replica_id"] for r in check["results"]} == {r["id"] for r in reps}

    final = await _check_terminal(client, check["id"])
    assert final["status"] == models.CHECK_CONSISTENT, final["reason"]
    assert final["received_count"] == 2
    outputs = {r["output"] for r in final["results"]}
    assert len(outputs) == 1  # 输出内容一致
    labels = {r["node_label"] for r in final["results"]}
    assert labels == {"模拟节点A", "模拟节点B"}  # 结果带节点标识
    assert all(r["status"] == models.CHK_RECEIVED for r in final["results"])
    # 同输入确定性：再核查一次输出相同
    again = await _start_check(client, dep_id, "今天天气怎么样")
    again = await _check_terminal(client, again["id"])
    assert again["status"] == models.CHECK_CONSISTENT
    assert {r["output"] for r in again["results"]} == outputs


@pytest.mark.asyncio
async def test_v02_fault_panel_diverge_single_node_gives_different(client):
    _, dep_id = await deploy_available_dual(client, model="div-model")
    # 仅让节点 B 返回分歧结果（经平台故障代理下发，与网页同一 API）
    r = await client.post("/api/nodes/node-b/control", json={"diverge": True})
    assert r.status_code == 200 and r.json()["control"]["diverge"] is True

    check = await _start_check(client, dep_id, "需要核对的问题")
    final = await _check_terminal(client, check["id"])
    assert final["status"] == models.CHECK_DIFFERENT, final["reason"]
    by_node = _by_node(final)
    assert by_node["node-a"]["output"] != by_node["node-b"]["output"]
    assert "diverged" in by_node["node-b"]["output"]
    # 取消分歧后重新核查 -> 一致
    await client.post("/api/nodes/node-b/control", json={"diverge": False})
    check2 = await _start_check(client, dep_id, "需要核对的问题")
    final2 = await _check_terminal(client, check2["id"])
    assert final2["status"] == models.CHECK_CONSISTENT


@pytest.mark.asyncio
async def test_v03_node_lost_mid_check_undecidable_and_sticky(client):
    _, dep_id = await deploy_available_dual(client, model="lost-model")

    # 节点 A 正常但延迟 0.6s 返回；节点 B 直接失联
    await client.post("/api/nodes/node-a/control",
                      json={"mode": "normal", "ack_delay": 0.6})
    await client.post("/api/nodes/node-b/control", json={"mode": "unreachable"})
    await service.health_monitor_once()

    check = await _start_check(client, dep_id, "失联演练")
    final = await _check_terminal(client, check["id"])
    assert final["status"] == models.CHECK_UNDECIDABLE, final["reason"]
    by_node = _by_node(final)
    assert by_node["node-b"]["status"] == models.CHK_NODE_LOST
    # 已收到的结果保留展示（A 可能已收到；至少 B 的错误原因在）
    assert by_node["node-b"]["error"]
    # 终态固化：节点恢复后旧核查不翻案
    await client.post("/api/nodes/node-b/control", json={"mode": "normal"})
    await service.health_monitor_once()
    await asyncio.sleep(1.0)
    old = (await client.get(f"/api/verifications/{check['id']}")).json()
    assert old["status"] == models.CHECK_UNDECIDABLE
    # 恢复后重新发起的核查可以正常判定一致
    ok = await _start_check(client, dep_id, "失联演练")
    ok = await _check_terminal(client, ok["id"])
    assert ok["status"] == models.CHECK_CONSISTENT


@pytest.mark.asyncio
async def test_v04_late_response_cannot_overwrite_newer_check(client):
    _, dep_id = await deploy_available_dual(client, model="late-model")
    import app.db as db_mod

    # 1) 发起第一次核查，随后部署轮次推进 -> 兜底轮询判定旧核查无法判定
    first = await _start_check(client, dep_id, "迟到覆盖演练")
    with db_mod.tx() as conn:
        conn.execute("UPDATE deployments SET epoch=epoch+1 WHERE id=?", (dep_id,))
    await verify_svc.poll_checks()
    stuck = (await client.get(f"/api/verifications/{first['id']}")).json()
    assert stuck["status"] == models.CHECK_UNDECIDABLE
    assert "轮次已变化" in stuck["reason"]
    first_rep = stuck["results"][0]["replica_id"]
    first_node = stuck["results"][0]["node_id"]

    # 2) 模拟旧核查某节点的“迟到响应”：终态后到达必须被丢弃
    from app.node_client import CallResult
    late = CallResult(True, 200, {"node_name": "模拟节点A", "output": "迟到的旧输出"})
    await _feed_late(first["id"], first_rep, first_node, late)
    old = (await client.get(f"/api/verifications/{first['id']}")).json()
    assert old["status"] == models.CHECK_UNDECIDABLE  # 终态不被翻案
    assert all(r["output"] is None for r in old["results"])  # 迟到输出未写入

    # 3) epoch 恢复后发起第二次核查并正常完成，与旧核查互不干扰
    with db_mod.tx() as conn:
        conn.execute("UPDATE deployments SET epoch=1 WHERE id=?", (dep_id,))
    second = await _start_check(client, dep_id, "第二次核查")
    second_final = await _check_terminal(client, second["id"])
    assert second_final["status"] == models.CHECK_CONSISTENT
    assert all(r["output"] for r in second_final["results"])

    # 4) 新核查终态后再喂一个针对它的迟到响应，同样被丢弃
    rep0 = second_final["results"][0]
    await _feed_late(second["id"], rep0["replica_id"], rep0["node_id"], late)
    again = (await client.get(f"/api/verifications/{second['id']}")).json()
    assert again["status"] == models.CHECK_CONSISTENT

    # 列表按时间倒序，新核查在前
    listing = (await client.get("/api/verifications?limit=5")).json()
    assert listing[0]["id"] == second["id"]


@pytest.mark.asyncio
async def test_v05_replica_revoked_during_check_undecidable(client):
    dep, dep_id = await deploy_available_dual(client, model="revoke-model")
    check = await _start_check(client, dep_id, "撤副本演练")
    rid = next(r["id"] for r in dep["replicas"] if r["node_id"] == "node-b")

    # 核查在途时把固定副本撤销（终态 RELEASED），模拟副本被调度撤销
    import app.db as db_mod
    with db_mod.tx() as conn:
        service._set_replica(conn, rid, models.REP_RELEASED,
                             error="演练：核查期间副本被撤销", released=True)
    await verify_svc.poll_checks()

    final = await _check_terminal(client, check["id"])
    assert final["status"] == models.CHECK_UNDECIDABLE
    assert "撤销" in final["reason"] or "不再是可用状态" in final["reason"]


@pytest.mark.asyncio
async def test_v06_slow_but_within_timeout_still_judged(client):
    _, dep_id = await deploy_available_dual(client, model="slow-ok")
    # 两台均延迟 0.8s（< VERIFY_TIMEOUT=4s 且 > 调用超时 1s? 否，0.8<1）
    await client.post("/api/nodes/node-a/control",
                      json={"mode": "normal", "ack_delay": 0.8})
    await client.post("/api/nodes/node-b/control",
                      json={"mode": "normal", "ack_delay": 0.8})
    check = await _start_check(client, dep_id, "慢但能到")
    final = await _check_terminal(client, check["id"])
    assert final["status"] == models.CHECK_CONSISTENT
    assert final["received_count"] == 2


@pytest.mark.asyncio
async def test_v07_unreachable_and_verify_timeout_undecidable(client):
    # 注：httpx ASGI 测试传输不强制客户端超时，真实 socket 下的“延迟超过调用超时”
    # 与“失联”都表现为传输层失败，这里以 unreachable（连接异常）覆盖该语义；
    # VERIFY_TIMEOUT 兜底分支用白盒方式直接驱动。
    _, dep_id = await deploy_available_dual(client, model="slow-timeout")
    await client.post("/api/nodes/node-b/control", json={"mode": "unreachable"})
    await service.health_monitor_once()
    check = await _start_check(client, dep_id, "失联/超时演练")
    final = await _check_terminal(client, check["id"])
    assert final["status"] == models.CHECK_UNDECIDABLE
    by_node = _by_node(final)
    assert by_node["node-b"]["status"] == models.CHK_NODE_LOST
    assert by_node["node-b"]["error"]
    if by_node["node-a"]["status"] == models.CHK_RECEIVED:
        assert by_node["node-a"]["output"]

    # 白盒：构造一个两份结果都停在 PENDING 的核查，直接验证 VERIFY_TIMEOUT 兜底
    await client.post("/api/nodes/node-b/control", json={"mode": "normal"})
    import app.db as db_mod
    _, dep_id2 = await deploy_available_dual(client, model="timeout-whitebox")
    check2 = await _start_check(client, dep_id2, "超时兜底演练")
    # 取消在途推理任务，使结果保持 PENDING，并把创建时间回拨到超时阈值之前
    for t in list(verify_svc._bg_tasks):
        t.cancel()
    with db_mod.tx() as conn:
        conn.execute(
            "UPDATE verification_checks SET created_at=? WHERE id=?",
            ("2000-01-01T00:00:00+00:00", check2["id"]),
        )
    await verify_svc.poll_checks()
    final2 = (await client.get(f"/api/verifications/{check2['id']}")).json()
    assert final2["status"] == models.CHECK_UNDECIDABLE
    assert "未返回结果" in final2["reason"]
    assert {r["status"] for r in final2["results"]} == {models.CHK_TIMED_OUT}


@pytest.mark.asyncio
async def test_v08_only_available_dual_replica_can_start(client):
    # 单副本可用部署 -> 409
    r = await client.post("/api/deployments", json={
        "model_name": "single", "mem_per_replica_mb": 512, "replica_count": 1})
    single_id = r.json()["id"]
    await wait_for(client, f"/api/deployments/{single_id}", "status", {"AVAILABLE"})
    r = await client.post(f"/api/deployments/{single_id}/verify",
                          json={"input_text": "x"})
    assert r.status_code == 409 and "双副本" in r.json()["detail"]

    # 双副本部署在未可用（PENDING）时 -> 409
    r = await client.post("/api/deployments", json={
        "model_name": "pending-dual", "mem_per_replica_mb": 512, "replica_count": 2})
    pending_id = r.json()["id"]
    r = await client.post(f"/api/deployments/{pending_id}/verify",
                          json={"input_text": "x"})
    assert r.status_code == 409 and "可用" in r.json()["detail"]

    # 纯空白文本 -> 400（服务层 strip 后判空）；不存在部署 -> 404
    _, ok_id = await deploy_available_dual(client, model="ok-dual")
    r = await client.post(f"/api/deployments/{ok_id}/verify",
                          json={"input_text": "   "})
    assert r.status_code == 400 and "测试文本" in r.json()["detail"]
    r = await client.post("/api/deployments/dep-nope/verify",
                          json={"input_text": "x"})
    assert r.status_code == 404


@pytest.mark.asyncio
async def test_v09_explicit_http_fail_undecidable_keeps_received(client):
    _, dep_id = await deploy_available_dual(client, model="http-fail")
    # fail 模式：数据面返回 503（显式 HTTP 失败，区别于失联）
    await client.post("/api/nodes/node-a/control", json={"mode": "fail"})
    check = await _start_check(client, dep_id, "503 演练")
    final = await _check_terminal(client, check["id"])
    assert final["status"] == models.CHECK_UNDECIDABLE
    by_node = _by_node(final)
    assert by_node["node-a"]["status"] == models.CHK_NODE_ERROR
    assert "503" in by_node["node-a"]["error"]
    # B 若在终态前已返回则结果保留；否则保持等待态——两种情况都不得伪造 B 的输出
    if by_node["node-b"]["status"] == models.CHK_RECEIVED:
        assert by_node["node-b"]["output"]
    else:
        assert by_node["node-b"]["status"] == models.CHK_PENDING
        assert not by_node["node-b"]["output"]
