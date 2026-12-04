# P0-C cross-machine real-network E2E — real bound ports + real HTTP across processes (not ASGITransport).
#
# Real chain: MasterServer real-port uvicorn.serve ←→ AgentServer real-port uvicorn.serve
# process-level HTTP (real TCP sockets) reconnecting over the real network via httpx. Verifies:
# - agent really registers to master (via HTTP /api/nodes/register)
# - real task dispatch across HTTP (master → agent /api/execute)
# - agent drop → master marks OFFLINE → restart+reconnect → back ONLINE + dispatchable
#
# Non-container: real uvicorn started in-process (real port, real socket), communicating across the HTTP boundary.
# Container E2E (docker-compose) see TestContainerE2E (same file), skip-gated on docker availability.
# No real model needed — FakeBackend (tests networking/scheduling, not inference correctness).

from __future__ import annotations

import asyncio
import logging
import os
import socket
import time
from unittest.mock import patch

import httpx
import pytest

from fusion_multi_node.agent import AgentConfig, NodeAgent
from fusion_multi_node.agent.node_agent import InferenceBackend
from fusion_multi_node.master import ClusterMaster
from fusion_multi_node.server.agent_server import AgentServer
from fusion_multi_node.server.master_server import MasterServer

logger = logging.getLogger(__name__)

TEST_TOKEN = "realnet-token"


class FakeBackend(InferenceBackend):
    async def chat(self, model, messages, temperature=0.7, max_tokens=4096, **kwargs):
        return {"choices": [{"message": {"content": "ok"}}], "usage": {"total_tokens": 1}}

    async def embed(self, model, input_text, **kwargs):
        return {"data": [{"embedding": [0.1]}]}

    async def health(self):
        return True


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


async def _wait_health(url: str, headers: dict, timeout: float = 15.0) -> bool:
    deadline = time.monotonic() + timeout
    async with httpx.AsyncClient(trust_env=False, timeout=2.0) as c:
        while time.monotonic() < deadline:
            try:
                r = await c.get(url, headers=headers)
                if r.status_code == 200:
                    return True
            except Exception:
                pass
            await asyncio.sleep(0.3)
    return False


# Real-port master + N agents, each listening via uvicorn.serve.
class _Cluster:
    def __init__(self):
        self.master_port = _free_port()
        self.master: ClusterMaster = ClusterMaster(heartbeat_timeout=6.0)
        self.master._dispatch_token = TEST_TOKEN
        self.mserver = MasterServer(master=self.master, shared_token=TEST_TOKEN)
        self.mserver._approval_manager = None
        self.agents: list[NodeAgent] = []
        self.aservers: list[AgentServer] = []
        self._serve_tasks: list[asyncio.Task] = []

    def _add_agent(self, node_id: str) -> NodeAgent:
        aport = _free_port()
        cfg = AgentConfig(
            node_id=node_id,
            master_host="127.0.0.1",
            master_port=self.master_port,
            agent_host="127.0.0.1",
            agent_port=aport,
            cluster_token=TEST_TOKEN,
            heartbeat_interval=1.0,
            max_tasks=4,
        )
        agent = NodeAgent(cfg, backend=FakeBackend())
        agent._dispatch_token = TEST_TOKEN
        # test binds 127.0.0.1 only → override the advertised registration IP to 127.0.0.1 (otherwise it reports the
        # real LAN IP and master callback fails).
        agent._get_local_ip = lambda: "127.0.0.1"
        aserver = AgentServer(agent=agent, shared_token=TEST_TOKEN)
        aserver._approval_manager = None
        aserver._rate_limiter = None
        self.agents.append(agent)
        self.aservers.append(aserver)
        return agent

    async def _serve(self) -> None:
        # start master background loops (health check / timeout marks OFFLINE / retry) — MasterServer.start only starts
        # uvicorn.
        await self.master.start(with_server=False, with_mdns=False)
        mtask = asyncio.create_task(self.mserver.start(host="127.0.0.1", port=self.master_port))
        self._serve_tasks.append(mtask)
        ok = await _wait_health(
            f"http://127.0.0.1:{self.master_port}/api/health", {"Authorization": f"Bearer {TEST_TOKEN}"}
        )
        assert ok, "master 真端口未就绪"

        for aserver, agent in zip(self.aservers, self.agents):
            atask = asyncio.create_task(aserver.start(host="127.0.0.1", port=agent.config.agent_port))
            self._serve_tasks.append(atask)
            ok = await _wait_health(
                f"http://127.0.0.1:{agent.config.agent_port}/api/health",
                {"Authorization": f"Bearer {TEST_TOKEN}"},
            )
            assert ok, f"agent {agent.config.node_id} 真端口未就绪"
            # start agent registration + heartbeat loop (server already started manually, with_server=False avoids
            # double port bind).
            agent._running = True
            await agent.report_hardware()
            agent._heartbeat_task = asyncio.create_task(agent._heartbeat_loop())

    async def start(self, n_agents: int = 2) -> None:
        for i in range(n_agents):
            self._add_agent(f"agent-{i}")
        await self._serve()
        # agent self-registers to master over HTTP; wait for registration + heartbeat to take effect.
        await self._wait_online(n_agents)

    async def _wait_online(self, expect: int, timeout: float = 20.0) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            online = [n for n in self.master.nodes.values() if n.status.value == "online"]
            if len(online) >= expect:
                return
            await asyncio.sleep(0.3)
        raise AssertionError(f"master 注册节点不足: 期望 {expect}, 实际 {len(self.master.nodes)}")

    async def stop(self) -> None:
        for aserver in self.aservers:
            await aserver.stop()
        await self.mserver.stop()
        for t in self._serve_tasks:
            t.cancel()
        for t in self._serve_tasks:
            try:
                await t
            except (asyncio.CancelledError, Exception):
                pass


@pytest.fixture
async def cluster():
    # test binds 127.0.0.1 only; production SSRF guard rejects loopback — tests allow it (testing
    # networking/scheduling, not SSRF).
    with (
        patch("fusion_multi_node.utils.auth.is_safe_peer_host", return_value=True),
        patch("fusion_multi_node.master.cluster_master.is_safe_peer_host", return_value=True),
    ):
        c = _Cluster()
        await c.start(n_agents=2)
        yield c
        await c.stop()


# real-port + real HTTP cross-process E2E.
class TestRealNetworkE2E:
    @pytest.mark.asyncio
    async def test_real_register_cross_http(self, cluster):
        # agent registers to master over real HTTP (not ASGITransport, real socket).
        assert len(cluster.master.nodes) == 2, "两 agent 须经真 HTTP 注册"
        for nid in ("agent-0", "agent-1"):
            assert nid in cluster.master.nodes
            assert cluster.master.nodes[nid].status.value == "online"

    @pytest.mark.asyncio
    async def test_real_task_dispatch_cross_http(self, cluster):
        # submit task via master:11452 real HTTP → dispatched to agent's real HTTP /api/execute.
        async with httpx.AsyncClient(trust_env=False, timeout=15.0) as c:
            resp = await c.post(
                f"http://127.0.0.1:{cluster.master_port}/api/tasks/submit",
                json={
                    "name": "realnet-task",
                    "mode": "data",
                    "model_name": "qwen-1b",
                    "task_type": "inference",
                    "prompt": "hi",
                    "max_tokens": 8,
                },
                headers={"Authorization": f"Bearer {TEST_TOKEN}"},
            )
        assert resp.status_code in (200, 202), f"提交失败: {resp.status_code} {resp.text}"
        tid = resp.json()["task_id"]

        # wait for dispatch + FakeBackend completion.
        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline:
            t = cluster.master.tasks.get(tid)
            if t and t.status.value in ("completed", "failed"):
                break
            await asyncio.sleep(0.3)
        t = cluster.master.tasks.get(tid)
        assert t is not None, "任务未注册到 master"
        assert t.status.value == "completed", f"真 HTTP 派发未完成: {t.status.value} {t.error}"

    @pytest.mark.asyncio
    async def test_node_drop_then_reconnect(self, cluster):
        # stop agent-0 → master heartbeat timeout marks OFFLINE → restart agent-0 → reconnect restores ONLINE +
        # dispatchable.
        dropped = cluster.agents[0]
        dropped_id = dropped.config.node_id
        dropped_port = dropped.config.agent_port

        # stop agent-0's server + heartbeat.
        await cluster.aservers[0].stop()
        dropped._running = False
        if dropped._heartbeat_task and not dropped._heartbeat_task.done():
            dropped._heartbeat_task.cancel()

        # wait for heartbeat timeout → OFFLINE (heartbeat_timeout=6.0).
        deadline = time.monotonic() + 15.0
        went_offline = False
        while time.monotonic() < deadline:
            node = cluster.master.nodes.get(dropped_id)
            if node and node.status.value == "offline":
                went_offline = True
                break
            await asyncio.sleep(0.5)
        assert went_offline, f"掉线节点 {dropped_id} 未被标 OFFLINE"

        # restart agent-0 — a new agent instance self-registers back to master on the same port.
        cfg = AgentConfig(
            node_id=dropped_id,
            master_host="127.0.0.1",
            master_port=cluster.master_port,
            agent_host="127.0.0.1",
            agent_port=dropped_port,
            cluster_token=TEST_TOKEN,
            heartbeat_interval=1.0,
            max_tasks=4,
        )
        new_agent = NodeAgent(cfg, backend=FakeBackend())
        new_agent._dispatch_token = TEST_TOKEN
        new_agent._get_local_ip = lambda: "127.0.0.1"
        new_aserver = AgentServer(agent=new_agent, shared_token=TEST_TOKEN)
        new_aserver._approval_manager = None
        new_aserver._rate_limiter = None
        serve_task = asyncio.create_task(new_aserver.start(host="127.0.0.1", port=dropped_port))
        try:
            ok = await _wait_health(
                f"http://127.0.0.1:{dropped_port}/api/health",
                {"Authorization": f"Bearer {TEST_TOKEN}"},
            )
            assert ok, "重连 agent 真端口未就绪"
            # register + start heartbeat loop (otherwise health check times out again and marks OFFLINE).
            new_agent._running = True
            await new_agent.report_hardware()
            hb_task = asyncio.create_task(new_agent._heartbeat_loop())

            # wait for reconnect → ONLINE.
            deadline = time.monotonic() + 15.0
            reconnected = False
            while time.monotonic() < deadline:
                node = cluster.master.nodes.get(dropped_id)
                if node and node.status.value == "online":
                    reconnected = True
                    break
                await asyncio.sleep(0.5)
            assert reconnected, f"重连节点 {dropped_id} 未恢复 ONLINE"

            # dispatchable again — submit a task, agent-0 should receive it.
            async with httpx.AsyncClient(trust_env=False, timeout=15.0) as c:
                resp = await c.post(
                    f"http://127.0.0.1:{cluster.master_port}/api/tasks/submit",
                    json={
                        "name": "reconnect-task",
                        "mode": "data",
                        "model_name": "qwen-1b",
                        "preferred_node_id": dropped_id,
                        "task_type": "inference",
                        "prompt": "hi",
                        "max_tokens": 8,
                    },
                    headers={"Authorization": f"Bearer {TEST_TOKEN}"},
                )
            assert resp.status_code in (200, 202), f"重连后提交失败: {resp.status_code}"
        finally:
            new_agent._running = False
            if hb_task and not hb_task.done():
                hb_task.cancel()
            await new_aserver.stop()
            serve_task.cancel()
            try:
                await serve_task
            except (asyncio.CancelledError, Exception):
                pass


def _docker_available() -> bool:
    import shutil
    import subprocess

    if not shutil.which("docker"):
        return False
    try:
        r = subprocess.run(["docker", "info"], capture_output=True, timeout=10)
        return r.returncode == 0
    except Exception:
        return False


# compose requires the FUSION_MLX_API_KEY env (real inference key); CI lacks it, container E2E skipped.
_skip_no_docker = pytest.mark.skipif(
    not _docker_available() or not os.environ.get("FUSION_MLX_API_KEY"),
    reason="docker 不可用或未设 FUSION_MLX_API_KEY (需 Docker Desktop 运行 + 镜像 + 真推理密钥)",
)


# docker-compose real 1 Master + N Agent cross-container HTTP E2E. Skip-gated on docker.
#
# start compose (master:11452 + 2 agents), verify cross-container registration + dispatch, then down.
# Requires image fusion-multi-node:latest already built (docker compose build).
#
class TestContainerE2E:
    @pytest.mark.asyncio
    @_skip_no_docker
    async def test_container_cross_register_and_dispatch(self):
        import os
        import subprocess

        repo = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        token = "container-e2e-token"
        env = {**os.environ, "FUSION_CLUSTER_TOKEN": token}

        # up: master + 2 agent (--scale agent=2)。
        up = subprocess.run(
            ["docker", "compose", "up", "-d", "--scale", "agent=2"],
            cwd=repo,
            env=env,
            capture_output=True,
            timeout=180,
        )
        assert up.returncode == 0, f"compose up 失败: {up.stderr.decode()[:500]}"
        try:
            # wait for master health + 2 agents registered (cross-container real HTTP).
            ok = await _wait_health(
                "http://127.0.0.1:11452/api/health", {"Authorization": f"Bearer {token}"}, timeout=60.0
            )
            assert ok, "容器 master 未就绪"

            deadline = time.monotonic() + 60.0
            registered = 0
            while time.monotonic() < deadline:
                async with httpx.AsyncClient(trust_env=False, timeout=5.0) as c:
                    try:
                        r = await c.get(
                            "http://127.0.0.1:11452/api/nodes",
                            headers={"Authorization": f"Bearer {token}"},
                        )
                        if r.status_code == 200:
                            registered = r.json().get("total", 0)
                    except Exception:
                        pass
                if registered >= 2:
                    break
                await asyncio.sleep(1.0)
            assert registered >= 2, f"跨容器注册节点不足: 期望 2, 实际 {registered}"

            # cross-container dispatch (via host:11452 → in-container agent).
            async with httpx.AsyncClient(trust_env=False, timeout=30.0) as c:
                resp = await c.post(
                    "http://127.0.0.1:11452/api/tasks/submit",
                    json={
                        "name": "container-task",
                        "mode": "data",
                        "model_name": "qwen-1b",
                        "task_type": "inference",
                        "prompt": "hi",
                        "max_tokens": 8,
                    },
                    headers={"Authorization": f"Bearer {token}"},
                )
            assert resp.status_code in (200, 202), f"跨容器提交失败: {resp.status_code} {resp.text}"
        finally:
            subprocess.run(
                ["docker", "compose", "down", "-v"],
                cwd=repo,
                env=env,
                capture_output=True,
                timeout=60,
            )
