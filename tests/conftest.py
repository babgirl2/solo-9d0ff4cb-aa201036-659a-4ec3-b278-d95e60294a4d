"""公共测试夹具：基于 ASGI transport 同时跑调度器与两台节点模拟器。"""
from __future__ import annotations

import asyncio
import os
import uuid

import httpx
import pytest

# 必须在导入 app 之前配置环境
TEST_DIR = f"/tmp/platform-test-{uuid.uuid4().hex[:8]}"
os.environ["PLATFORM_DB"] = os.path.join(TEST_DIR, "test.db")
os.environ["PLATFORM_NODES"] = (
    "node-a|模拟节点A|http://testnode-a:9001|8192,"
    "node-b|模拟节点B|http://testnode-b:9002|8192"
)
os.environ["NODE_CALL_TIMEOUT"] = "1.0"
os.environ["LOAD_TIMEOUT"] = "4"
os.environ["POLL_INTERVAL"] = "0.2"
os.environ["VERIFY_TIMEOUT"] = "4"
os.environ["HEALTH_INTERVAL"] = "3600"  # 测试中手动驱动健康监测

from app.main import app as platform_app          # noqa: E402
from app import config, service, verification      # noqa: E402
from node import simulator                         # noqa: E402


class RoutingTransport(httpx.AsyncBaseTransport):
    """按 host 把请求路由到对应 ASGI 应用，无需真实端口。"""

    def __init__(self, sim_a, sim_b):
        self._a = httpx.ASGITransport(app=sim_a)
        self._b = httpx.ASGITransport(app=sim_b)
        self._p = httpx.ASGITransport(app=platform_app)

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        host = request.url.host
        if host == "testnode-a":
            return await self._a.handle_async_request(request)
        if host == "testnode-b":
            return await self._b.handle_async_request(request)
        return await self._p.handle_async_request(request)


@pytest.fixture
async def client():
    # 每台模拟器独立实例、独立内存态；每个用例使用独立 SQLite 文件，
    # 彻底避免上一条用例的后台协程仍持有旧文件句柄导致删库不净
    from app import db as db_mod
    if db_mod._conn is not None:
        db_mod._conn.close()
        db_mod._conn = None
    db_path = os.path.join(TEST_DIR, f"test-{uuid.uuid4().hex[:8]}.db")
    os.environ["PLATFORM_DB"] = db_path
    config.DB_PATH = db_path
    # ASGI 测试传输下用 0 表示直接抛连接异常；真实 uvicorn 下用长挂起复现超时
    sim_a = simulator.create_app("node-a", "模拟节点A", 8192, 0.3, 0.15,
                                 unreachable_sleep=0)
    sim_b = simulator.create_app("node-b", "模拟节点B", 8192, 0.3, 0.15,
                                 unreachable_sleep=0)
    transport = RoutingTransport(sim_a, sim_b)
    async with httpx.AsyncClient(base_url="http://platform", transport=transport,
                                 timeout=10) as c:
        # 清理上一条用例可能残留的后台任务（模块级任务集合跨用例共享）
        for t in list(service._bg_tasks):
            t.cancel()
        for t in list(verification._bg_tasks):
            t.cancel()
        # 手动初始化（不走 lifespan），并替换服务里的全局 httpx client
        service.init_db()
        await service.node_client.close()
        service.node_client._client = httpx.AsyncClient(
            base_url="http://platform", transport=transport, timeout=1.0
        )
        # 启动与生产相同的后台轮询（含健康监测，驱动失联检测与恢复自动对账）
        async def poll_loop():
            while True:
                await service.poll_loading()
                await service.poll_releasing()
                await verification.poll_checks()
                await asyncio.sleep(0.2)

        async def health_loop():
            while True:
                await service.health_monitor_once()
                await asyncio.sleep(0.5)

        poller = asyncio.create_task(poll_loop())
        health = asyncio.create_task(health_loop())
        c._transport = transport  # 便于用例直接操作模拟器内存态
        yield c
        poller.cancel()
        health.cancel()
        # 必须真正等待任务结束，否则旧轮询协程会带着旧 SQLite 连接活到下一条用例
        await asyncio.gather(poller, health, return_exceptions=True)
        for t in list(service._bg_tasks) + list(verification._bg_tasks):
            t.cancel()
        if service._bg_tasks or verification._bg_tasks:
            await asyncio.gather(*list(service._bg_tasks),
                                 *list(verification._bg_tasks),
                                 return_exceptions=True)
        await asyncio.sleep(0)  # 让取消与回调全部落地
    await service.node_client.close()


async def wait_for(client, path, key, expected, timeout=12.0):
    """轮询 GET 接口，直到返回 JSON 的 key 落入 expected 集合。"""
    deadline = asyncio.get_event_loop().time() + timeout
    last = None
    while asyncio.get_event_loop().time() < deadline:
        r = await client.get(path)
        last = r.json()
        if last[key] in expected:
            return last
        await asyncio.sleep(0.2)
    raise AssertionError(f"{path} 未进入 {expected}，最后 {key}={last}")


async def deploy_available_dual(client, model="verify-model", mem=1024):
    """提交一个双副本部署并等待 AVAILABLE，返回部署 JSON。"""
    r = await client.post("/api/deployments", json={
        "model_name": model, "mem_per_replica_mb": mem, "replica_count": 2})
    assert r.status_code == 201, r.text
    dep_id = r.json()["id"]
    return await wait_for(client, f"/api/deployments/{dep_id}",
                          "status", {"AVAILABLE"}, timeout=12), dep_id
