# CLI tests — covering all commands and async functions.
#
# User directive: require test coverage 90%+.

import time
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from click.testing import CliRunner

from fusion_multi_node.cli import (
    _async_caveman_test,
    _async_cluster_start,
    _async_cluster_stop,
    _async_kv_warm,
    _async_list_nodes,
    _async_network_detect,
    _async_node_discover,
    _async_task_submit,
    _get_master,
    cli,
)
from fusion_multi_node.master.cluster_master import (
    ClusterMaster,
    ClusterTask,
    NodeInfo,
    NodeStatus,
    ParallelMode,
)


@pytest.fixture
def runner():
    return CliRunner()


@pytest.fixture
def master_with_nodes():
    # Write directly into master.nodes to avoid calling async register_node()
    m = ClusterMaster()
    for i in range(3):
        info = NodeInfo(
            node_id=f"n{i}",
            hostname=f"mac{i}",
            ip_address=f"10.0.0.{i}",
            port=11458,
            status=NodeStatus.ONLINE,
            last_heartbeat=time.time(),
            available_memory_gb=50.0 - i * 10,
            total_memory_gb=64.0,
            active_tasks=i,
            max_tasks=4,
        )
        m.nodes[f"n{i}"] = info
    return m


class TestCLIBase:
    def test_help(self, runner):
        result = runner.invoke(cli, ["--help"])
        assert result.exit_code == 0
        assert "Fusion-Multi-Node" in result.output

    def test_version(self, runner):
        result = runner.invoke(cli, ["--version"])
        assert result.exit_code == 0

    def test_verbose(self, runner):
        result = runner.invoke(cli, ["-v", "--help"])
        assert result.exit_code == 0


class TestNodeCommands:
    #126: node list/info now goes through the Master HTTP API (_master_http), no longer reads local _get_master().
    @staticmethod
    def _nodes_payload():
        return {
            "total": 3,
            "online": 2,
            "nodes": [
                {
                    "node_id": "n0",
                    "hostname": "mac0",
                    "ip_address": "10.0.0.0",
                    "port": 11458,
                    "status": "online",
                    "role": "worker",
                    "total_memory_gb": 64.0,
                    "available_memory_gb": 50.0,
                    "cpu_cores": 10,
                    "gpu_cores": 16,
                    "device_model": "Mac14,2",
                    "active_tasks": 0,
                    "max_tasks": 4,
                    "score": 0.5,
                    "draining": False,
                    "drivers": [],
                },
                {
                    "node_id": "n1",
                    "hostname": "mac1",
                    "ip_address": "10.0.0.1",
                    "port": 11458,
                    "status": "online",
                    "role": "worker",
                    "total_memory_gb": 64.0,
                    "available_memory_gb": 40.0,
                    "cpu_cores": 10,
                    "gpu_cores": 16,
                    "device_model": "Mac14,2",
                    "active_tasks": 1,
                    "max_tasks": 4,
                    "score": 0.4,
                    "draining": False,
                    "drivers": [],
                },
                {
                    "node_id": "n2",
                    "hostname": "mac2",
                    "ip_address": "10.0.0.2",
                    "port": 11458,
                    "status": "offline",
                    "role": "worker",
                    "total_memory_gb": 64.0,
                    "available_memory_gb": 30.0,
                    "cpu_cores": 10,
                    "gpu_cores": 16,
                    "device_model": "Mac14,2",
                    "active_tasks": 2,
                    "max_tasks": 4,
                    "score": 0.3,
                    "draining": False,
                    "drivers": [],
                },
            ],
        }

    def test_node_help(self, runner):
        result = runner.invoke(cli, ["node", "--help"])
        assert result.exit_code == 0

    def test_node_list_empty(self, runner):
        with patch(
            "fusion_multi_node.cli._master_http",
            new_callable=AsyncMock,
            return_value={"total": 0, "online": 0, "nodes": []},
        ):
            result = runner.invoke(cli, ["node", "list"])
            assert result.exit_code == 0
            assert "暂无节点" in result.output

    def test_node_list_with_nodes(self, runner):
        with patch(
            "fusion_multi_node.cli._master_http",
            new_callable=AsyncMock,
            return_value=self._nodes_payload(),
        ):
            result = runner.invoke(cli, ["node", "list"])
            assert result.exit_code == 0
            assert "n0" in result.output
            assert "总计: 3 节点" in result.output

    def test_node_list_online_only(self, runner):
        with patch(
            "fusion_multi_node.cli._master_http",
            new_callable=AsyncMock,
            return_value=self._nodes_payload(),
        ):
            result = runner.invoke(cli, ["node", "list", "--online"])
            assert result.exit_code == 0
            assert "n0" in result.output
            assert "n2" not in result.output

    @pytest.mark.asyncio
    async def test_async_list_nodes_with_nodes(self):
        with patch(
            "fusion_multi_node.cli._master_http",
            new_callable=AsyncMock,
            return_value=self._nodes_payload(),
        ):
            await _async_list_nodes(online_only=False)

    @pytest.mark.asyncio
    async def test_async_list_nodes_online_only(self):
        with patch(
            "fusion_multi_node.cli._master_http",
            new_callable=AsyncMock,
            return_value=self._nodes_payload(),
        ):
            await _async_list_nodes(online_only=True)

    @pytest.mark.asyncio
    async def test_async_list_nodes_empty(self):
        with patch(
            "fusion_multi_node.cli._master_http",
            new_callable=AsyncMock,
            return_value={"total": 0, "online": 0, "nodes": []},
        ):
            await _async_list_nodes(online_only=False)

    def test_node_info_existing(self, runner):
        with patch(
            "fusion_multi_node.cli._master_http",
            new_callable=AsyncMock,
            return_value=self._nodes_payload(),
        ):
            result = runner.invoke(cli, ["node", "info", "n0"])
            assert result.exit_code == 0
            assert "n0" in result.output
            assert "Mac14,2" in result.output

    def test_node_info_missing(self, runner):
        with patch(
            "fusion_multi_node.cli._master_http",
            new_callable=AsyncMock,
            return_value=self._nodes_payload(),
        ):
            result = runner.invoke(cli, ["node", "info", "missing"])
            assert result.exit_code == 0
            assert "节点不存在" in result.output

    def test_node_start_help(self, runner):
        result = runner.invoke(cli, ["node", "start", "--help"])
        assert result.exit_code == 0

    def test_node_start_master(self, runner):
        mock_master = AsyncMock()
        mock_master.stop = AsyncMock()
        with (
            patch("fusion_multi_node.cli.ClusterMaster", return_value=mock_master),
            patch("fusion_multi_node.cli._async_node_start", new_callable=AsyncMock),
        ):
            result = runner.invoke(cli, ["node", "start", "--role", "master"])
            assert result.exit_code == 0

    def test_node_start_agent(self, runner):
        with patch("fusion_multi_node.cli._async_node_start", new_callable=AsyncMock):
            result = runner.invoke(cli, ["node", "start", "--role", "agent"])
            assert result.exit_code == 0

    def test_node_discover(self, runner):
        with patch("fusion_multi_node.cli._async_node_discover", new_callable=AsyncMock):
            result = runner.invoke(cli, ["node", "discover"])
            assert result.exit_code == 0

    @pytest.mark.asyncio
    async def test_async_node_discover_no_nodes(self):
        mock_mdns = MagicMock()
        mock_mdns.browse_async = AsyncMock(return_value=[])
        with patch("fusion_multi_node.discovery.MDNSDiscovery", return_value=mock_mdns):
            await _async_node_discover(timeout=0.01)

    @pytest.mark.asyncio
    async def test_async_node_discover_with_nodes(self):
        from fusion_multi_node.discovery.mdns_discovery import DiscoveryInfo

        mock_mdns = MagicMock()
        nodes = [DiscoveryInfo(name="m1", host="10.0.0.1", port=11450, properties={"role": "master"})]
        mock_mdns.browse_async = AsyncMock(return_value=nodes)
        with patch("fusion_multi_node.discovery.MDNSDiscovery", return_value=mock_mdns):
            await _async_node_discover(timeout=0.01)


class TestClusterCommands:
    def test_cluster_help(self, runner):
        result = runner.invoke(cli, ["cluster", "--help"])
        assert result.exit_code == 0

    def test_cluster_status(self, runner):
        #126: cluster status now goes through the Master HTTP API.
        stats_payload = {
            "total_nodes": 3,
            "online_nodes": 2,
            "total_tasks": 5,
            "active_tasks": 1,
            "completed_tasks": 3,
            "failed_tasks": 1,
            "kv_cache_entries": 7,
            "total_memory_gb": 192.0,
            "available_memory_gb": 120.0,
        }
        with patch("fusion_multi_node.cli._master_http", new_callable=AsyncMock, return_value=stats_payload):
            result = runner.invoke(cli, ["cluster", "status"])
            assert result.exit_code == 0
            assert "总节点:     3" in result.output
            assert "在线节点:   2" in result.output

    def test_cluster_stop(self, runner):
        with patch("fusion_multi_node.cli._async_cluster_stop", new_callable=AsyncMock):
            result = runner.invoke(cli, ["cluster", "stop"])
            assert result.exit_code == 0

    @pytest.mark.asyncio
    async def test_async_cluster_stop_with_services(self):
        import fusion_multi_node.cli as cli_mod

        old_master = cli_mod._master
        old_agent = cli_mod._agent
        try:
            mock_m = AsyncMock()
            mock_a = AsyncMock()
            cli_mod._master = mock_m
            cli_mod._agent = mock_a
            await _async_cluster_stop()
            mock_m.stop.assert_called_once()
            mock_a.stop.assert_called_once()
        finally:
            cli_mod._master = old_master
            cli_mod._agent = old_agent

    @pytest.mark.asyncio
    async def test_async_cluster_stop_no_services(self):
        import fusion_multi_node.cli as cli_mod

        old_master = cli_mod._master
        old_agent = cli_mod._agent
        try:
            cli_mod._master = None
            cli_mod._agent = None
            await _async_cluster_stop()
        finally:
            cli_mod._master = old_master
            cli_mod._agent = old_agent

    def test_cluster_start_master(self, runner):
        with patch("fusion_multi_node.cli._async_cluster_start", new_callable=AsyncMock):
            result = runner.invoke(cli, ["cluster", "start", "--mode", "master"])
            assert result.exit_code == 0

    @pytest.mark.asyncio
    async def test_async_cluster_start_master(self):
        import fusion_multi_node.cli as cli_mod

        old_master = cli_mod._master
        try:
            mock_master = AsyncMock()
            mock_master.port = 11452
            mock_obs = AsyncMock()
            with (
                patch("fusion_multi_node.cli.ClusterMaster", return_value=mock_master),
                patch("fusion_multi_node.cli.ClusterObservability", return_value=mock_obs),
            ):
                await _async_cluster_start("master", "http")
            # P0-8: obs attaches to master._observability (not a standalone global); start() hands it to master.start
            assert mock_master._observability is mock_obs
        finally:
            cli_mod._master = old_master

    @pytest.mark.asyncio
    async def test_async_cluster_start_agent(self):
        import fusion_multi_node.cli as cli_mod

        old_agent = cli_mod._agent
        try:
            mock_agent = AsyncMock()
            mock_agent.config = MagicMock()
            mock_agent.config.node_id = "test-agent"
            mock_config = MagicMock()
            mock_config.to_node_agent_config.return_value = MagicMock()
            with patch("fusion_multi_node.cli.NodeAgent", return_value=mock_agent):
                with patch("fusion_multi_node.cli._config", mock_config):
                    await _async_cluster_start("agent", "http")
        finally:
            cli_mod._agent = old_agent


class TestTaskCommands:
    def test_task_help(self, runner):
        result = runner.invoke(cli, ["task", "--help"])
        assert result.exit_code == 0

    def test_task_list_empty(self, runner):
        with patch("fusion_multi_node.cli._get_master", return_value=ClusterMaster()):
            result = runner.invoke(cli, ["task", "list"])
            assert result.exit_code == 0

    def test_task_list_with_tasks(self, runner, master_with_nodes):
        m = master_with_nodes
        task = ClusterTask(
            task_id="t1",
            name="infer",
            mode=ParallelMode.PIPELINE,
            model_name="test",
            timeout_seconds=300.0,
        )
        m.tasks["t1"] = task
        with patch("fusion_multi_node.cli._get_master", return_value=m):
            result = runner.invoke(cli, ["task", "list"])
            assert result.exit_code == 0

    def test_task_submit_help(self, runner):
        result = runner.invoke(cli, ["task", "submit", "--help"])
        assert result.exit_code == 0

    def test_task_submit(self, runner, master_with_nodes):
        with patch("fusion_multi_node.cli._get_master", return_value=master_with_nodes):
            result = runner.invoke(cli, ["task", "submit", "-n", "test_task", "-m", "llama"])
            assert result.exit_code == 0

    @pytest.mark.asyncio
    async def test_async_task_submit_success(self, master_with_nodes):
        with patch("fusion_multi_node.cli._get_master", return_value=master_with_nodes):
            await _async_task_submit("test", "model", "pipeline", "hello", 300)

    @pytest.mark.asyncio
    async def test_async_task_submit_fail_no_nodes(self):
        m = ClusterMaster()
        with patch("fusion_multi_node.cli._get_master", return_value=m):
            await _async_task_submit("test", "model", "pipeline", "hello", 300)

    def test_task_cancel_existing(self, runner, master_with_nodes):
        m = master_with_nodes
        task = ClusterTask(
            task_id="t1",
            name="infer",
            mode=ParallelMode.PIPELINE,
            model_name="test",
        )
        m.tasks["t1"] = task
        with patch("fusion_multi_node.cli._get_master", return_value=m):
            result = runner.invoke(cli, ["task", "cancel", "t1"])
            assert result.exit_code == 0

    def test_task_cancel_missing(self, runner):
        with patch("fusion_multi_node.cli._get_master", return_value=ClusterMaster()):
            result = runner.invoke(cli, ["task", "cancel", "nope"])
            assert result.exit_code == 0


class TestConfigCommands:
    def test_config_help(self, runner):
        result = runner.invoke(cli, ["config", "--help"])
        assert result.exit_code == 0

    def test_config_list(self, runner):
        result = runner.invoke(cli, ["config", "list"])
        assert result.exit_code == 0

    def test_config_get(self, runner):
        result = runner.invoke(cli, ["config", "get", "cluster.master_port"])
        assert result.exit_code == 0

    def test_config_get_missing(self, runner):
        result = runner.invoke(cli, ["config", "get", "nonexistent.key"])
        assert result.exit_code == 0

    def test_config_set_string(self, runner):
        result = runner.invoke(cli, ["config", "set", "test.key", "hello"])
        assert result.exit_code == 0

    def test_config_set_json(self, runner):
        result = runner.invoke(cli, ["config", "set", "test.json_key", '{"a": 1}'])
        assert result.exit_code == 0


class TestNetworkCommands:
    def test_network_help(self, runner):
        result = runner.invoke(cli, ["network", "--help"])
        assert result.exit_code == 0

    def test_network_detect(self, runner):
        with patch("fusion_multi_node.cli._async_network_detect", new_callable=AsyncMock):
            result = runner.invoke(cli, ["network", "detect"])
            assert result.exit_code == 0

    @pytest.mark.asyncio
    async def test_async_network_detect_with_interfaces(self):
        from fusion_multi_node.utils.network_topology import LinkInfo, LinkType

        mock_detector = MagicMock()
        link = LinkInfo(
            interface="en0",
            type=LinkType.ETHERNET_1G,
            bandwidth_mbps=1000,
            latency_ms=1.0,
            is_rdma=False,
            priority=5,
        )
        mock_detector.detect = AsyncMock(return_value={"en0": link})
        mock_detector.get_best_link.return_value = link
        mock_detector.get_recommended_compression.return_value = "zlib"
        mock_detector.is_thunderbolt_available.return_value = False
        with patch("fusion_multi_node.cli.NetworkTopologyDetector", return_value=mock_detector):
            await _async_network_detect()

    @pytest.mark.asyncio
    async def test_async_network_detect_no_interfaces(self):
        mock_detector = MagicMock()
        mock_detector.detect = AsyncMock(return_value={})
        with patch("fusion_multi_node.cli.NetworkTopologyDetector", return_value=mock_detector):
            await _async_network_detect()

    @pytest.mark.asyncio
    async def test_async_network_detect_thunderbolt(self):
        from fusion_multi_node.utils.network_topology import LinkInfo, LinkType

        mock_detector = MagicMock()
        link = LinkInfo(
            interface="bridge0",
            type=LinkType.THUNDERBOLT_3,
            bandwidth_mbps=10000,
            latency_ms=0.1,
            is_rdma=True,
            priority=1,
        )
        mock_detector.detect = AsyncMock(return_value={"bridge0": link})
        mock_detector.get_best_link.return_value = link
        mock_detector.get_recommended_compression.return_value = "dict"
        mock_detector.is_thunderbolt_available.return_value = True
        with patch("fusion_multi_node.cli.NetworkTopologyDetector", return_value=mock_detector):
            await _async_network_detect()


class TestCavemanCommands:
    def test_caveman_help(self, runner):
        result = runner.invoke(cli, ["caveman", "--help"])
        assert result.exit_code == 0

    def test_caveman_test(self, runner):
        with patch("fusion_multi_node.cli._async_caveman_test", new_callable=AsyncMock):
            result = runner.invoke(cli, ["caveman", "test"])
            assert result.exit_code == 0

    def test_caveman_test_custom_data(self, runner):
        with patch("fusion_multi_node.cli._async_caveman_test", new_callable=AsyncMock):
            result = runner.invoke(cli, ["caveman", "test", "custom data"])
            assert result.exit_code == 0

    @pytest.mark.asyncio
    async def test_async_caveman_test(self):
        await _async_caveman_test("test data for compression")


class TestKVCommands:
    def test_kv_help(self, runner):
        result = runner.invoke(cli, ["kv", "--help"])
        assert result.exit_code == 0

    def test_kv_stats(self, runner):
        with patch("fusion_multi_node.cli._get_master", return_value=ClusterMaster()):
            result = runner.invoke(cli, ["kv", "stats"])
            assert result.exit_code == 0

    def test_kv_warm_no_prompts(self, runner):
        result = runner.invoke(cli, ["kv", "warm"])
        assert result.exit_code == 0

    def test_kv_warm_with_prompts(self, runner):
        with patch("fusion_multi_node.cli._async_kv_warm", new_callable=AsyncMock):
            result = runner.invoke(cli, ["kv", "warm", "-p", "hello", "-n", "n1"])
            assert result.exit_code == 0

    @pytest.mark.asyncio
    async def test_async_kv_warm_no_prompts(self):
        await _async_kv_warm([], [])

    @pytest.mark.asyncio
    async def test_async_kv_warm_with_nodes(self, master_with_nodes):
        mock_manager = MagicMock()
        mock_manager.warm_cache = AsyncMock(return_value={"success": 1, "failed": 0})
        with (
            patch("fusion_multi_node.cli.KVSharingManager", return_value=mock_manager),
            patch("fusion_multi_node.cli._get_master", return_value=master_with_nodes),
        ):
            await _async_kv_warm(["hello"], ["n0"])


class TestGetMaster:
    def test_creates_master(self):
        import fusion_multi_node.cli as cli_mod

        old_master = cli_mod._master
        try:
            cli_mod._master = None
            m = _get_master()
            assert m is not None
        finally:
            cli_mod._master = old_master

    def test_returns_existing(self):
        import fusion_multi_node.cli as cli_mod

        old_master = cli_mod._master
        test_master = ClusterMaster()
        try:
            cli_mod._master = test_master
            m = _get_master()
            assert m is test_master
        finally:
            cli_mod._master = old_master


# ── Node approval CLI commands ──


class TestClusterApprovalCLI:
    def test_cluster_approve(self, runner):
        with patch(
            "fusion_multi_node.cli._master_http",
            new=AsyncMock(return_value={"status": "ok", "node_id": "n1", "approved_by": "admin"}),
        ):
            result = runner.invoke(cli, ["cluster", "approve", "n1", "--by", "admin"])
        assert result.exit_code == 0
        assert "n1" in result.output
        assert "审批通过" in result.output

    def test_cluster_reject(self, runner):
        with patch(
            "fusion_multi_node.cli._master_http",
            new=AsyncMock(return_value={"status": "ok", "node_id": "n2", "rejected": True}),
        ):
            result = runner.invoke(cli, ["cluster", "reject", "n2", "--reason", "bad"])
        assert result.exit_code == 0
        assert "n2" in result.output

    def test_cluster_pending_empty(self, runner):
        with patch("fusion_multi_node.cli._master_http", new=AsyncMock(return_value={"pending": []})):
            result = runner.invoke(cli, ["cluster", "pending"])
        assert result.exit_code == 0
        assert "暂无待审批节点" in result.output

    def test_cluster_pending_with_nodes(self, runner):
        with patch(
            "fusion_multi_node.cli._master_http",
            new=AsyncMock(
                return_value={
                    "pending": [
                        {
                            "node_id": "p1",
                            "hostname": "mac1",
                            "ip_address": "10.0.0.1",
                            "port": 11458,
                            "requested_at": 1.0,
                        },
                    ]
                }
            ),
        ):
            result = runner.invoke(cli, ["cluster", "pending"])
        assert result.exit_code == 0
        assert "p1" in result.output

    def test_cluster_approve_error(self, runner):
        import click

        with patch(
            "fusion_multi_node.cli._master_http",
            new=AsyncMock(side_effect=click.ClickException("Master 返回 404: nope")),
        ):
            result = runner.invoke(cli, ["cluster", "approve", "ghost"])
        assert result.exit_code != 0

    def test_master_http_env_override(self):
        import os
        from unittest.mock import patch

        import fusion_multi_node.cli as cli_mod

        captured = {}

        class FakeResp:
            status_code = 200

            def json(self):
                return {}

        class FakeClient:
            def __init__(self, *a, **k):
                captured["headers"] = k.get("headers", {})
                captured["base_url"] = a[0] if a else ""

            async def __aenter__(self):
                return self

            async def __aexit__(self, *x):
                return False

            async def get(self, url):
                captured["url"] = url
                return FakeResp()

            async def post(self, url, **k):
                captured["url"] = url
                return FakeResp()

        with (
            patch.dict(os.environ, {"FUSION_MULTINODE_PORT": "11999", "FUSION_MULTINODE_HOST": "1.2.3.4"}),
            patch("fusion_multi_node.utils.auth.load_or_create_token", return_value="tok"),
            patch("httpx.AsyncClient", new=FakeClient),
        ):
            import asyncio

            asyncio.run(cli_mod._master_http("GET", "/api/nodes/pending"))
        assert "1.2.3.4:11999" in captured["url"]
        assert captured["headers"].get("Authorization") == "Bearer tok"


class TestNetworkDoctor:
    #137: master reachability self-check — separate probes for loopback vs LAN IP to distinguish bind/firewall issues.

    def test_doctor_help(self, runner):
        result = runner.invoke(cli, ["network", "doctor", "--help"])
        assert result.exit_code == 0
        assert "master" in result.output

    def test_doctor_unreachable_master(self, runner):
        # Port 1 — loopback is surely unreachable, exercising the "master unreachable locally" branch; must exit
        # gracefully
        result = runner.invoke(cli, ["network", "doctor", "--port", "1"])
        assert result.exit_code == 0
        assert "不可达" in result.output or "可达" in result.output
