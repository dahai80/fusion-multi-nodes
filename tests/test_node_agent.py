# Node Agent coverage tests.

import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from fusion_multi_node.agent.node_agent import AgentConfig, NodeAgent


def _make_mock_client(mock_resp=None, side_effect=None):
    mock_client = AsyncMock()
    if side_effect:
        mock_client.post = AsyncMock(side_effect=side_effect)
    else:
        mock_client.post = AsyncMock(return_value=mock_resp)
    mock_client.__aenter__ = AsyncMock(return_value=mock_client)
    mock_client.__aexit__ = AsyncMock(return_value=False)
    return MagicMock(return_value=mock_client)


class TestAgentConfig:
    def test_defaults(self):
        cfg = AgentConfig()
        assert cfg.master_host == "localhost"
        assert cfg.master_port == 11452
        assert cfg.agent_port == 11458
        assert cfg.heartbeat_interval > 0

    def test_custom(self):
        cfg = AgentConfig(master_host="10.0.0.1", master_port=8888, node_id="custom_id")
        assert cfg.master_host == "10.0.0.1"
        assert cfg.master_port == 8888
        assert cfg.node_id == "custom_id"


class TestNodeAgentInit:
    def test_init_default(self):
        agent = NodeAgent()
        assert agent.config is not None
        assert agent.config.node_id != ""
        assert agent._running is False

    def test_init_with_config(self):
        cfg = AgentConfig(master_host="10.0.0.1", master_port=8888)
        agent = NodeAgent(config=cfg)
        assert agent.config.master_host == "10.0.0.1"

    def test_init_generates_node_id(self):
        cfg = AgentConfig()
        agent = NodeAgent(config=cfg)
        assert agent.config.node_id.startswith("node_")


class TestNodeAgentHardware:
    def test_collect_hardware_info(self):
        agent = NodeAgent()
        info = asyncio.run(agent.collect_hardware_info())
        assert info["cpu_cores"] > 0
        assert info["total_memory_gb"] > 0
        assert info["available_memory_gb"] > 0
        assert "node_id" in info
        assert "hostname" in info
        assert "ip_address" in info
        assert "arch" in info

    def test_get_local_ip(self):
        agent = NodeAgent()
        ip = agent._get_local_ip()
        assert isinstance(ip, str)
        assert len(ip) > 0

    def test_get_mlx_version_not_running(self):
        agent = NodeAgent()
        version = agent._get_mlx_version()
        assert isinstance(version, str)

    def test_get_gpu_info(self):
        agent = NodeAgent()
        cores, model = agent._get_gpu_info()
        assert isinstance(cores, int)
        assert cores >= 0
        assert isinstance(model, str)

    def test_check_service_not_running(self):
        agent = NodeAgent()
        assert agent._check_service(19999) is False


class TestNodeAgentSendHeartbeat:
    @pytest.mark.asyncio
    async def test_send_heartbeat_success(self):
        agent = NodeAgent()
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_ac_class = _make_mock_client(mock_resp)
        with patch("httpx.AsyncClient", mock_ac_class):
            ok = await agent.send_heartbeat()
        assert ok is True

    @pytest.mark.asyncio
    async def test_send_heartbeat_failure(self):
        agent = NodeAgent()
        mock_ac_class = _make_mock_client(side_effect=Exception("connection error"))
        with patch("httpx.AsyncClient", mock_ac_class):
            ok = await agent.send_heartbeat()
        assert ok is False

    @pytest.mark.asyncio
    async def test_send_heartbeat_with_current_task(self):
        agent = NodeAgent()
        agent._current_task = {"task_id": "t1"}
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_ac_class = _make_mock_client(mock_resp)
        with patch("httpx.AsyncClient", mock_ac_class):
            ok = await agent.send_heartbeat()
        assert ok is True


class TestNodeAgentReportHardware:
    @pytest.mark.asyncio
    async def test_report_hardware_success(self):
        agent = NodeAgent()
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_ac_class = _make_mock_client(mock_resp)
        with patch("httpx.AsyncClient", mock_ac_class):
            ok = await agent.report_hardware()
        assert ok is True

    @pytest.mark.asyncio
    async def test_report_hardware_failure(self):
        agent = NodeAgent()
        mock_ac_class = _make_mock_client(side_effect=Exception("timeout"))
        with patch("httpx.AsyncClient", mock_ac_class):
            ok = await agent.report_hardware()
        assert ok is False

    @pytest.mark.asyncio
    async def test_report_hardware_collects_off_event_loop(self):
        # P1-10 (audit §4.5): collect_hardware_info is now async; its synchronous blocking section
        # _ensure_static_hardware (system_profiler/ipconfig, up to 5s) must run inside to_thread,
        # not on the event-loop thread — verify the calling thread != the current event-loop thread.
        import threading

        loop_thread = threading.get_ident()
        seen = {}

        def fake_static():
            seen["tid"] = threading.get_ident()
            return {
                "node_id": "n1",
                "hostname": "h",
                "ip_address": "127.0.0.1",
                "port": 11458,
                "arch": "arm64",
                "total_memory_gb": 16.0,
                "available_memory_gb": 8.0,
                "cpu_cores": 10,
                "gpu_cores": 10,
            }

        agent = NodeAgent()
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_ac_class = _make_mock_client(mock_resp)
        with (
            patch.object(agent, "_ensure_static_hardware", side_effect=fake_static),
            patch("httpx.AsyncClient", mock_ac_class),
            patch.object(agent, "_collect_dynamic_load", new=AsyncMock(return_value={"metal_util": 0.0})),
        ):
            ok = await agent.report_hardware()
        assert ok is True
        assert seen["tid"] != loop_thread, "同步阻塞调用须移出事件循环 (to_thread)"


class TestNodeAgentExecuteTask:
    @pytest.mark.asyncio
    async def test_execute_task_inference(self):
        agent = NodeAgent()
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.raise_for_status = MagicMock()
        mock_resp.json.return_value = {
            "choices": [{"message": {"content": "world"}}],
            "usage": {"total_tokens": 42},
        }
        mock_ac_class = _make_mock_client(mock_resp)
        with patch("httpx.AsyncClient", mock_ac_class):
            result = await agent.execute_task(
                {
                    "task_id": "t1",
                    "type": "inference",
                    "model": "test",
                    "params": {"prompt": "hello"},
                }
            )
        assert result["task_id"] == "t1"
        assert result["content"] == "world"
        assert agent._current_task is None

    @pytest.mark.asyncio
    async def test_execute_task_inference_with_messages(self):
        agent = NodeAgent()
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.raise_for_status = MagicMock()
        mock_resp.json.return_value = {
            "choices": [{"message": {"content": "response"}}],
            "usage": {},
        }
        mock_ac_class = _make_mock_client(mock_resp)
        with patch("httpx.AsyncClient", mock_ac_class):
            result = await agent.execute_task(
                {
                    "task_id": "t2",
                    "type": "inference",
                    "model": "test",
                    "params": {"messages": [{"role": "user", "content": "hi"}]},
                }
            )
        assert result["content"] == "response"

    @pytest.mark.asyncio
    async def test_execute_task_embedding(self):
        agent = NodeAgent()
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.raise_for_status = MagicMock()
        mock_resp.json.return_value = {
            "data": [{"embedding": [0.1, 0.2, 0.3]}],
        }
        mock_ac_class = _make_mock_client(mock_resp)
        with patch("httpx.AsyncClient", mock_ac_class):
            result = await agent.execute_task(
                {
                    "task_id": "t3",
                    "type": "embedding",
                    "model": "BGE-M3",
                    "params": {"text": "hello"},
                }
            )
        assert "embedding" in result
        assert result["dimensions"] == 3

    @pytest.mark.asyncio
    async def test_execute_task_plugin(self):
        agent = NodeAgent()
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.json.return_value = {"result": "plugin_ok"}
        mock_ac_class = _make_mock_client(mock_resp)
        with patch("httpx.AsyncClient", mock_ac_class):
            result = await agent.execute_task(
                {
                    "task_id": "t4",
                    "type": "plugin",
                    "plugin": "test_plugin",
                    "action": "run",
                    "params": {"key": "value"},
                }
            )
        assert result["result"] == "plugin_ok"

    @pytest.mark.asyncio
    async def test_execute_task_unknown_type(self):
        agent = NodeAgent()
        result = await agent.execute_task({"task_id": "t5", "type": "unknown"})
        assert "error" in result
        assert agent._current_task is None

    @pytest.mark.asyncio
    async def test_execute_task_exception(self):
        agent = NodeAgent()
        mock_ac_class = _make_mock_client(side_effect=Exception("connection error"))
        with patch("httpx.AsyncClient", mock_ac_class):
            result = await agent.execute_task(
                {
                    "task_id": "t6",
                    "type": "inference",
                    "model": "test",
                    "params": {"prompt": "hello"},
                }
            )
        assert "error" in result
        assert agent._current_task is None

    @pytest.mark.asyncio
    async def test_execute_task_dedup_rejects_running_task_id(self):
        # P1-14 (audit §5.3): same task_id still running → reject duplicate dispatch, return dedup_blocked.
        agent = NodeAgent()
        agent._dispatch_token = "test-token"
        # plant a "running" placeholder handle to simulate the previous execution not finished
        placeholder = asyncio.sleep(100)
        agent._running_task_handles["dup-tid"] = asyncio.create_task(placeholder)
        try:
            result = await agent.execute_task(
                {"task_id": "dup-tid", "type": "inference", "model": "test", "params": {"prompt": "x"}}
            )
        finally:
            agent._running_task_handles["dup-tid"].cancel()
            try:
                await agent._running_task_handles["dup-tid"]
            except (asyncio.CancelledError, Exception):
                pass
        assert result.get("dedup_blocked") is True
        assert "已运行" in result.get("error", "") or "重复" in result.get("error", "")

    @pytest.mark.asyncio
    async def test_execute_task_overload_rejects_at_capacity(self):
        # P1-18 (audit §6.6): _running_task_handles at max_tasks capacity → reject with overload=True.
        cfg = AgentConfig()
        cfg.max_tasks = 1
        agent = NodeAgent(config=cfg)
        # plant 1 placeholder running handle to fill capacity (max_tasks=1)
        placeholder = asyncio.sleep(100)
        agent._running_task_handles["running-1"] = asyncio.create_task(placeholder)
        try:
            result = await agent.execute_task(
                {"task_id": "overload-t", "type": "inference", "model": "test", "params": {"prompt": "x"}}
            )
        finally:
            agent._running_task_handles["running-1"].cancel()
            try:
                await agent._running_task_handles["running-1"]
            except (asyncio.CancelledError, Exception):
                pass
        assert result.get("overload") is True
        assert "已满" in result.get("error", "")

    @pytest.mark.asyncio
    async def test_execute_task_anon_id_no_collision(self):
        # P1-14: direct calls without task_id get anonymous ids; sequential calls increment the sequence without key
        # collisions.
        agent = NodeAgent()
        agent._dispatch_token = "test-token"
        assert agent._anon_task_seq == 0
        for _ in range(3):
            await agent.execute_task({"type": "unknown"})
        assert agent._anon_task_seq == 3


# M6-02 WorkerSandbox wired into the NodeAgent execution path (AR audit #24 blocker 5).
class TestNodeAgentSandboxGate:
    @pytest.mark.asyncio
    async def test_no_sandbox_passthrough(self):
        # no sandbox = original behavior, no gating
        agent = NodeAgent()
        assert agent._sandbox is None
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.raise_for_status = MagicMock()
        mock_resp.json.return_value = {
            "choices": [{"message": {"content": "ok"}}],
            "usage": {},
        }
        mock_ac_class = _make_mock_client(mock_resp)
        with patch("httpx.AsyncClient", mock_ac_class):
            result = await agent.execute_task(
                {"task_id": "s1", "type": "inference", "model": "m", "params": {"prompt": "hi"}}
            )
        assert result.get("sandbox_blocked") is None
        assert result["content"] == "ok"

    @pytest.mark.asyncio
    async def test_sandbox_allows_tmp_inference(self):
        from fusion_multi_node.security.sandbox import SandboxConfig, WorkerSandbox

        sandbox = WorkerSandbox(SandboxConfig(allowed_paths=["/tmp"]))
        agent = NodeAgent(sandbox=sandbox)
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.raise_for_status = MagicMock()
        mock_resp.json.return_value = {
            "choices": [{"message": {"content": "ran"}}],
            "usage": {},
        }
        mock_ac_class = _make_mock_client(mock_resp)
        with patch("httpx.AsyncClient", mock_ac_class):
            result = await agent.execute_task(
                {"task_id": "s2", "type": "inference", "model": "m", "params": {"prompt": "hi"}}
            )
        assert result.get("sandbox_blocked") is None
        assert result["content"] == "ran"

    @pytest.mark.asyncio
    async def test_sandbox_blocks_forbidden_model_path(self):
        from fusion_multi_node.security.sandbox import SandboxConfig, WorkerSandbox

        sandbox = WorkerSandbox(SandboxConfig(allowed_paths=["/tmp"]))
        agent = NodeAgent(sandbox=sandbox)
        result = await agent.execute_task(
            {
                "task_id": "s3",
                "type": "inference",
                "model": "m",
                "params": {"prompt": "hi", "model_path": "/etc/shadow"},
            }
        )
        assert result.get("sandbox_blocked") is True
        assert "模型路径" in result["error"]
        assert agent._current_task is None

    @pytest.mark.asyncio
    async def test_sandbox_blocks_model_sync_network(self):
        from fusion_multi_node.security.sandbox import SandboxConfig, WorkerSandbox

        sandbox = WorkerSandbox(SandboxConfig(allowed_network_hosts=["192.168.1.10"]))
        agent = NodeAgent(sandbox=sandbox)
        result = await agent.execute_task(
            {
                "task_id": "s4",
                "type": "model_sync",
                "model_name": "qwen",
                "source_node": "evil.com",
                "source_port": 11452,
            }
        )
        assert result.get("sandbox_blocked") is True
        assert "模型同步对端" in result["error"]

    @pytest.mark.asyncio
    async def test_model_sync_rejects_unsafe_model_name(self):
        # hardened _execute_model_sync: rejects ../ and separators even without a sandbox (consistent with
        # master_server)
        agent = NodeAgent()
        result = await agent._execute_model_sync(
            {"model_name": "../etc", "model_id": "x", "source_node": "192.168.1.10"}
        )
        assert "error" in result
        assert "非法 model_name" in result["error"]

    @pytest.mark.asyncio
    async def test_model_sync_rejects_ssrf_host(self):
        agent = NodeAgent()
        result = await agent._execute_model_sync(
            {"model_name": "qwen", "model_id": "x", "source_node": "169.254.169.254"}
        )
        assert "error" in result
        assert "不安全对端主机" in result["error"]

    # ── E5: plugin path traversal / malicious model_name per-segment validation ──

    @pytest.mark.asyncio
    async def test_plugin_rejects_traversal_plugin(self):
        # E5: plugin containing ../ must be rejected, not forwarded to fusion-desk
        agent = NodeAgent()
        result = await agent._execute_plugin({"task_id": "e5a", "plugin": "../../../admin", "action": "shutdown"})
        assert "error" in result
        assert "非法 plugin" in result["error"]

    @pytest.mark.asyncio
    async def test_plugin_rejects_traversal_action(self):
        agent = NodeAgent()
        result = await agent._execute_plugin({"task_id": "e5b", "plugin": "ok", "action": "../../etc/passwd"})
        assert "error" in result
        assert "非法 action" in result["error"]

    @pytest.mark.asyncio
    async def test_plugin_rejects_slash_in_segment(self):
        # E5: plugin containing the / separator must be rejected (URL concatenation would cross segments)
        agent = NodeAgent()
        result = await agent._execute_plugin({"task_id": "e5c", "plugin": "x/y", "action": "z"})
        assert "error" in result
        assert "非法 plugin" in result["error"]

    @pytest.mark.asyncio
    async def test_inference_rejects_unsafe_model_name(self):
        # E5: inference model with special characters must be rejected
        agent = NodeAgent()
        result = await agent._execute_inference(
            {"task_id": "e5d", "model": "model;rm -rf /", "params": {"prompt": "hi"}}
        )
        assert "error" in result
        assert "非法 model" in result["error"]

    @pytest.mark.asyncio
    async def test_sandbox_gate_blocks_plugin_traversal(self):
        # E5: _sandbox_gate covers the plugin type; per-segment validation enforced even without sandbox config
        from fusion_multi_node.security.sandbox import SandboxConfig, WorkerSandbox

        sandbox = WorkerSandbox(SandboxConfig(allowed_paths=["/tmp"]))
        agent = NodeAgent(sandbox=sandbox)
        result = await agent.execute_task(
            {
                "task_id": "e5e",
                "type": "plugin",
                "plugin": "../../admin",
                "action": "run",
                "params": {},
            }
        )
        assert result.get("sandbox_blocked") is True
        assert "插件" in result["error"]

    @pytest.mark.asyncio
    async def test_sandbox_gate_blocks_traversal_without_sandbox(self):
        # AR #24: default deployment has sandbox=None; E5 per-segment validation must still be enforced against
        # traversal (old implementation was short-circuited by None)
        agent = NodeAgent()  # no sandbox by default
        result = await agent.execute_task(
            {
                "task_id": "e5f",
                "type": "plugin",
                "plugin": "../../admin",
                "action": "run",
                "params": {},
            }
        )
        assert result.get("sandbox_blocked") is True
        assert "插件" in result["error"]


class TestNodeAgentReportFault:
    @pytest.mark.asyncio
    async def test_report_fault_success(self):
        agent = NodeAgent()
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_ac_class = _make_mock_client(mock_resp)
        with patch("httpx.AsyncClient", mock_ac_class):
            ok = await agent.report_fault("crash", "oom")
        assert ok is True

    @pytest.mark.asyncio
    async def test_report_fault_failure(self):
        agent = NodeAgent()
        mock_ac_class = _make_mock_client(side_effect=Exception("timeout"))
        with patch("httpx.AsyncClient", mock_ac_class):
            ok = await agent.report_fault("crash", "oom")
        assert ok is False


class TestRegistrationRetry:
    #128: first registration failure → background backoff retry until success; cancelled at shutdown.

    @pytest.mark.asyncio
    async def test_retry_loop_succeeds_after_failures(self):
        agent = NodeAgent()
        agent._running = True
        attempts = {"n": 0}

        async def flaky_register():
            attempts["n"] += 1
            return attempts["n"] >= 3

        agent.report_hardware = flaky_register
        await agent._registration_retry_loop(initial_delay=0.01)
        assert attempts["n"] == 3

    @pytest.mark.asyncio
    async def test_retry_loop_exits_when_stopped(self):
        agent = NodeAgent()
        agent._running = False
        attempts = {"n": 0}

        async def fail_register():
            attempts["n"] += 1
            return False

        agent.report_hardware = fail_register
        await agent._registration_retry_loop(initial_delay=0.01)
        assert attempts["n"] == 0

    @pytest.mark.asyncio
    async def test_start_spawns_retry_task_on_failure(self):
        agent = NodeAgent()
        mock_resp = MagicMock()
        mock_resp.status_code = 403
        mock_ac_class = _make_mock_client(mock_resp)
        with patch("httpx.AsyncClient", mock_ac_class):
            await agent.start(with_server=False, auto_discover=False)
        assert agent._running is True
        assert agent._registration_task is not None
        assert not agent._registration_task.done()
        # cleanup: stop + cancel the retry task so nothing hangs into the next test
        agent._running = False
        agent._registration_task.cancel()
        try:
            await agent._registration_task
        except asyncio.CancelledError:
            pass

    @pytest.mark.asyncio
    async def test_start_no_retry_task_on_success(self):
        agent = NodeAgent()
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_ac_class = _make_mock_client(mock_resp)
        with patch("httpx.AsyncClient", mock_ac_class):
            await agent.start(with_server=False, auto_discover=False)
        assert agent._registration_task is None
        agent._running = False

    @pytest.mark.asyncio
    async def test_stop_cancels_registration_task(self):
        agent = NodeAgent()
        agent._running = True
        mock_resp = MagicMock()
        mock_resp.status_code = 403
        mock_ac_class = _make_mock_client(mock_resp)
        with patch("httpx.AsyncClient", mock_ac_class):
            await agent.start(with_server=False, auto_discover=False)
        assert agent._registration_task is not None
        with patch("httpx.AsyncClient", mock_ac_class):
            await agent.stop()
        assert agent._registration_task.cancelled() or agent._registration_task.done()


class TestNodeAgentLifecycle:
    @pytest.mark.asyncio
    async def test_start_without_server(self):
        agent = NodeAgent()
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_ac_class = _make_mock_client(mock_resp)
        with patch("httpx.AsyncClient", mock_ac_class):
            await agent.start(with_server=False, auto_discover=False)
        assert agent._running is True
        agent._running = False

    @pytest.mark.asyncio
    async def test_stop(self):
        agent = NodeAgent()
        agent._running = True
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_ac_class = _make_mock_client(mock_resp)
        with patch("httpx.AsyncClient", mock_ac_class):
            await agent.stop()
        assert agent._running is False

    @pytest.mark.asyncio
    async def test_heartbeat_loop(self):
        agent = NodeAgent()
        agent._running = True
        agent.config.heartbeat_interval = 0.05
        call_count = 0

        async def mock_heartbeat():
            nonlocal call_count
            call_count += 1
            if call_count >= 3:
                agent._running = False

        agent.send_heartbeat = mock_heartbeat
        await agent._heartbeat_loop()
        assert call_count >= 3

    @pytest.mark.asyncio
    async def test_hardware_report_loop(self):
        agent = NodeAgent()
        agent._running = True
        agent.config.report_interval = 0.05
        call_count = 0

        # R1: _hardware_report_loop calls _collect_dynamic_load (psutil + MLX fetch),
        # not collect_hardware_info. Mocking the latter means the loop never fires → _running never set False → hang.
        original_collect = agent._collect_dynamic_load

        async def mock_collect():
            nonlocal call_count
            call_count += 1
            if call_count >= 2:
                agent._running = False
            return await original_collect()

        agent._collect_dynamic_load = mock_collect

        await agent._hardware_report_loop()
        assert call_count >= 2

    @pytest.mark.asyncio
    async def test_discover_master_success(self):
        agent = NodeAgent()
        mock_master_info = MagicMock()
        mock_master_info.host = "10.0.1.100"
        mock_master_info.port = 11452

        mock_mdns_class = MagicMock()
        mock_mdns_instance = MagicMock()
        mock_mdns_instance.find_master_async = AsyncMock(return_value=mock_master_info)
        mock_mdns_class.return_value = mock_mdns_instance

        with patch("fusion_multi_node.discovery.MDNSDiscovery", mock_mdns_class):
            result = await agent._discover_master()
        assert result is True
        assert agent.config.master_host == "10.0.1.100"

    @pytest.mark.asyncio
    async def test_discover_master_not_found(self):
        agent = NodeAgent()
        mock_mdns_class = MagicMock()
        mock_mdns_instance = MagicMock()
        mock_mdns_instance.find_master_async = AsyncMock(return_value=None)
        mock_mdns_class.return_value = mock_mdns_instance

        with patch("fusion_multi_node.discovery.MDNSDiscovery", mock_mdns_class):
            result = await agent._discover_master()
        assert result is False

    @pytest.mark.asyncio
    async def test_discover_master_exception(self):
        agent = NodeAgent()
        with patch(
            "fusion_multi_node.discovery.MDNSDiscovery",
            side_effect=ImportError("no module"),
        ):
            result = await agent._discover_master()
        assert result is False


class TestAgentSandboxAssembly:
    # #107 demo-fleet: env opt-in sandbox assembly — default off keeps the
    # existing fail-visible posture (test dispatch returns sandbox_unavailable).

    def test_default_no_sandbox(self, monkeypatch):
        monkeypatch.delenv("FUSION_NODE_SANDBOX", raising=False)
        agent = NodeAgent(AgentConfig(test_exec_enabled=True))
        assert agent._sandbox is None

    def test_env_assembles_composite_sandbox(self, monkeypatch):
        monkeypatch.setenv("FUSION_NODE_TEST_EXEC", "1")
        monkeypatch.setenv("FUSION_NODE_SANDBOX", "1")
        monkeypatch.setenv("FUSION_NODE_SANDBOX_PATHS", "/tmp:/srv/demo")
        agent = NodeAgent(AgentConfig(test_exec_enabled=True))
        assert agent._sandbox is not None
        assert agent._sandbox.check_path_access("/tmp/x", write=False) is True
        assert agent._sandbox.check_path_access("/etc/passwd", write=False) is False
        # gate + exec contracts both satisfied on the composed object
        assert hasattr(agent._sandbox, "execute_in_sandbox")

    def test_env_ignored_when_test_exec_disabled(self, monkeypatch):
        monkeypatch.setenv("FUSION_NODE_SANDBOX", "1")
        agent = NodeAgent(AgentConfig(test_exec_enabled=False))
        assert agent._sandbox is None

    def test_explicit_sandbox_not_overridden(self, monkeypatch):
        from fusion_multi_node.security.sandbox import SandboxConfig, WorkerSandbox

        monkeypatch.setenv("FUSION_NODE_SANDBOX", "1")
        injected = WorkerSandbox(SandboxConfig())
        agent = NodeAgent(AgentConfig(test_exec_enabled=True), sandbox=injected)
        assert agent._sandbox is injected


class TestMLXDefaultPort:
    #130: fusion-mlx default port aligned to the monorepo fixed core port 11434 (11432 is fusion-gateway).

    def test_backend_default_base_url(self):
        from fusion_multi_node.agent.node_agent import FusionMLXBackend

        backend = FusionMLXBackend()
        assert backend.base_url == "http://localhost:11434"

    def test_agent_config_default_mlx_port(self):
        cfg = AgentConfig()
        assert cfg.fusion_mlx_port == 11434


class TestWebExtraImportGuard:
    #129: uvicorn missing (bare core install) → actionable RuntimeError, not a bare ModuleNotFoundError.

    @pytest.mark.asyncio
    async def test_agent_server_start_without_uvicorn_hint(self):
        import sys

        from fusion_multi_node.server.agent_server import AgentServer

        agent = NodeAgent()
        server = AgentServer(agent=agent)
        with patch.dict(sys.modules, {"uvicorn": None}):
            with pytest.raises(RuntimeError, match=r"\[web\]"):
                await server.start(host="127.0.0.1", port=0)


class TestHeartbeatFailStreak:
    # 138: heartbeat failure leveled logging — first failure WARNING, consecutive failures DEBUG (anti-spam), recovery
    # INFO;
    # streak counter exposed at /api/health/deep; node flapping offline is no longer untraceable.

    @pytest.mark.asyncio
    async def test_first_failure_warning_streak_one(self, caplog):
        import logging

        agent = NodeAgent()
        mock_ac_class = _make_mock_client(side_effect=Exception("connection refused"))
        with patch("httpx.AsyncClient", mock_ac_class):
            with caplog.at_level(logging.DEBUG, logger="fusion_multi_node.agent.node_agent"):
                ok = await agent.send_heartbeat()
        assert ok is False
        assert agent._hb_fail_streak == 1
        assert any(r.levelno == logging.WARNING and "心跳发送失败" in r.message for r in caplog.records)

    @pytest.mark.asyncio
    async def test_steady_failure_no_repeated_warning(self, caplog):
        import logging

        agent = NodeAgent()
        agent._hb_fail_streak = 3
        mock_ac_class = _make_mock_client(side_effect=Exception("down"))
        with patch("httpx.AsyncClient", mock_ac_class):
            with caplog.at_level(logging.DEBUG, logger="fusion_multi_node.agent.node_agent"):
                await agent.send_heartbeat()
        assert agent._hb_fail_streak == 4
        assert not any(r.levelno == logging.WARNING for r in caplog.records)

    @pytest.mark.asyncio
    async def test_recovery_info_and_reset(self, caplog):
        import logging

        agent = NodeAgent()
        agent._hb_fail_streak = 2
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_ac_class = _make_mock_client(mock_resp)
        with patch("httpx.AsyncClient", mock_ac_class):
            with caplog.at_level(logging.INFO, logger="fusion_multi_node.agent.node_agent"):
                ok = await agent.send_heartbeat()
        assert ok is True
        assert agent._hb_fail_streak == 0
        assert any(r.levelno == logging.INFO and "心跳恢复" in r.message for r in caplog.records)

    @pytest.mark.asyncio
    async def test_non_200_rejection_warning(self, caplog):
        import logging

        agent = NodeAgent()
        mock_resp = MagicMock()
        mock_resp.status_code = 503
        mock_ac_class = _make_mock_client(mock_resp)
        with patch("httpx.AsyncClient", mock_ac_class):
            with caplog.at_level(logging.DEBUG, logger="fusion_multi_node.agent.node_agent"):
                ok = await agent.send_heartbeat()
        assert ok is False
        assert agent._hb_fail_streak == 1
        assert any(r.levelno == logging.WARNING and "503" in r.message for r in caplog.records)


class TestHttpPoolSelfHeal:
    #139: long-lived shared client connection-failure self-healing — keepalive_expiry 2s below the master keep-alive;
    # after a ConnectError, _reset_http_client drops the pool and the next request gets a fresh client.

    @pytest.mark.asyncio
    async def test_reset_closes_and_clears_client(self):
        agent = NodeAgent()
        mock_client = AsyncMock()
        mock_client.is_closed = False
        agent._http_client = mock_client
        await agent._reset_http_client()
        mock_client.aclose.assert_awaited()
        assert agent._http_client is None

    @pytest.mark.asyncio
    async def test_reset_noop_when_no_client(self):
        agent = NodeAgent()
        agent._http_client = None
        await agent._reset_http_client()
        assert agent._http_client is None

    @pytest.mark.asyncio
    async def test_heartbeat_failure_resets_pool(self):
        agent = NodeAgent()
        mock_ac_class = _make_mock_client(side_effect=Exception("connection refused"))
        with patch("httpx.AsyncClient", mock_ac_class):
            await agent.send_heartbeat()
        assert agent._http_client is None

    @pytest.mark.asyncio
    async def test_report_hardware_failure_resets_pool(self):
        agent = NodeAgent()
        mock_ac_class = _make_mock_client(side_effect=Exception("connection refused"))
        with patch("httpx.AsyncClient", mock_ac_class):
            ok = await agent.report_hardware()
        assert ok is False
        assert agent._http_client is None


class TestEngineAuthProbe:
    # #152: startup probe warns on engine-auth mismatch instead of failing mid-dispatch.

    def _agent(self):
        cfg = AgentConfig(node_id="n1", fusion_mlx_api_key="")
        agent = NodeAgent(cfg)
        return agent

    @pytest.mark.asyncio
    async def test_401_without_key_warns_with_config_surface(self, caplog):
        import logging

        agent = self._agent()
        resp = MagicMock(status_code=401)
        with patch("fusion_multi_node.agent.node_agent.httpx.get", return_value=resp):
            with caplog.at_level(logging.WARNING, logger="fusion_multi_node.agent.node_agent"):
                await agent._probe_engine_auth()
        assert any("mlx.fusion_mlx_api_key" in r.message for r in caplog.records)

    @pytest.mark.asyncio
    async def test_401_with_key_warns_mismatch(self, caplog):
        import logging

        cfg = AgentConfig(node_id="n1", fusion_mlx_api_key="k")
        agent = NodeAgent(cfg)
        resp = MagicMock(status_code=401)
        with patch("fusion_multi_node.agent.node_agent.httpx.get", return_value=resp):
            with caplog.at_level(logging.WARNING, logger="fusion_multi_node.agent.node_agent"):
                await agent._probe_engine_auth()
        assert any("401" in r.message and "一致" in r.message for r in caplog.records)

    @pytest.mark.asyncio
    async def test_200_no_warning(self, caplog):
        import logging

        agent = self._agent()
        resp = MagicMock(status_code=200)
        with patch("fusion_multi_node.agent.node_agent.httpx.get", return_value=resp):
            with caplog.at_level(logging.WARNING, logger="fusion_multi_node.agent.node_agent"):
                await agent._probe_engine_auth()
        assert not any(r.levelno == logging.WARNING for r in caplog.records)

    @pytest.mark.asyncio
    async def test_engine_down_silent(self, caplog):
        import logging

        agent = self._agent()
        with patch("fusion_multi_node.agent.node_agent.httpx.get", side_effect=OSError("down")):
            with caplog.at_level(logging.WARNING, logger="fusion_multi_node.agent.node_agent"):
                await agent._probe_engine_auth()
        # unrelated fusion_core client_key warning may propagate — only the probe must stay silent
        assert not any("#152" in r.message for r in caplog.records)


class TestHeartbeat404Reregister:
    # #160: heartbeat 404 = master lost node state (restart/prune) — fall back to the
    # registration path instead of failing forever until an agent restart.

    def _agent_404(self):
        agent = NodeAgent()
        mock_resp = MagicMock()
        mock_resp.status_code = 404
        return agent, _make_mock_client(mock_resp)

    @pytest.mark.asyncio
    async def test_404_triggers_reregister(self, caplog):
        import logging

        agent, mock_ac_class = self._agent_404()
        # patches stay active while the registration task runs — otherwise the loop would
        # fall through to the real report_hardware and hit the network
        with patch("httpx.AsyncClient", mock_ac_class):
            with patch.object(NodeAgent, "report_hardware", new=AsyncMock(return_value=True)) as rh:
                with caplog.at_level(logging.WARNING, logger="fusion_multi_node.agent.node_agent"):
                    ok = await agent.send_heartbeat()
                    assert ok is False
                    assert agent._hb_fail_streak == 0
                    assert agent._registration_task is not None
                    agent._running = True  # the retry loop only runs while _running (start() sets it)
                    await agent._registration_task
        assert rh.await_count >= 1
        assert any("重新进入注册流程" in r.message for r in caplog.records)

    @pytest.mark.asyncio
    async def test_404_no_duplicate_registration_loop(self):
        agent, mock_ac_class = self._agent_404()
        existing = asyncio.create_task(asyncio.sleep(3600))
        agent._registration_task = existing
        with patch("httpx.AsyncClient", mock_ac_class):
            ok = await agent.send_heartbeat()
        assert ok is False
        assert agent._registration_task is existing
        existing.cancel()

    @pytest.mark.asyncio
    async def test_403_keeps_fail_streak_no_reregister(self):
        agent = NodeAgent()
        mock_resp = MagicMock()
        mock_resp.status_code = 403
        with patch("httpx.AsyncClient", _make_mock_client(mock_resp)):
            ok = await agent.send_heartbeat()
        assert ok is False
        assert agent._hb_fail_streak == 1
        assert agent._registration_task is None
