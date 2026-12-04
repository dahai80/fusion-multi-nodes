# Fusion-Multi-Node CLI 入口 — 集群管理命令行工具。

from __future__ import annotations

import asyncio
import json
import logging
import os
import tarfile
import time
import uuid
from pathlib import Path

import click
from fusion_core.config import service_port

from . import __app_name__, __version__
from .agent import NodeAgent
from .config import ClusterConfig
from .distributed_mlx import CavemanManager, KVSharingManager
from .master import ClusterMaster, ClusterTask, ParallelMode, TaskStatus
from .observability import ClusterObservability
from .utils import NetworkTopologyDetector, setup_logger

logger = logging.getLogger(__name__)

# 延迟初始化 — 避免模块导入时解析 Path.home() (config.json 路径)。
# 导入即实例化会缓存真实 HOME 路径, 测试隔离 (HOME 重定向) 无法覆盖,
# 且对运行时改 HOME 的进程也是潜在 bug。首次访问时才实例化。
_config: ClusterConfig | None = None
_master: ClusterMaster | None = None
_agent: NodeAgent | None = None


def _get_config() -> ClusterConfig:
    global _config
    if _config is None:
        _config = ClusterConfig()
    return _config


# Fusion-Multi-Node — 分布式 Apple Silicon MLX 集群调度核心。
@click.group(help="Fusion-Multi-Node — 分布式 Apple Silicon MLX 集群调度核心。")
@click.option("--verbose", "-v", is_flag=True, help="详细输出")
@click.version_option(version=__version__, prog_name=__app_name__)
def cli(verbose: bool):
    level = logging.DEBUG if verbose else logging.INFO
    setup_logger(level=level, verbose=verbose)


# ── 节点管理 ──


# 节点管理：发现、注册、状态查看。
@cli.group(help="节点管理：发现、注册、状态查看。")
def node():
    pass


# 列出集群所有节点。
@node.command("list", help="列出集群所有节点。")
@click.option("--online", is_flag=True, help="仅显示在线节点")
def list_nodes(online: bool):
    asyncio.run(_async_list_nodes(online))


async def _async_list_nodes(online_only: bool):
    #126: 原用 _get_master() 本地实例 — agent/远程机上恒空集群。改走 Master HTTP API (带 Bearer)。
    data = await _master_http("GET", "/api/nodes")
    nodes = data.get("nodes", [])
    if online_only:
        nodes = [n for n in nodes if n.get("status") == "online"]

    if not nodes:
        click.echo("暂无节点")
        return

    click.echo()
    click.echo(f"{'节点ID':<20} {'主机名':<20} {'IP':<16} {'状态':<10} {'内存(GB)':<12} {'负载':<8}")
    click.echo("-" * 90)

    for n in nodes:
        status = n.get("status", "unknown")
        status_icon = {
            "online": "🟢",
            "offline": "🔴",
            "busy": "🟡",
            "error": "⛔",
        }.get(status, "⚪")
        mem_str = f"{n.get('available_memory_gb', 0.0):.1f}/{n.get('total_memory_gb', 0.0):.1f}"
        load_str = f"{n.get('active_tasks', 0)}/{n.get('max_tasks', 0)}"
        if n.get("draining"):
            status = f"{status} (draining)"
        click.echo(
            f"{n.get('node_id', ''):<20} {n.get('hostname', ''):<20} {n.get('ip_address', ''):<16} "
            f"{status_icon} {status:<8} {mem_str:<12} {load_str:<8}"
        )

    click.echo()
    click.echo(f"总计: {len(nodes)} 节点 (在线 {data.get('online', '?')})")


# 查看节点详细信息。
@node.command("info", help="查看节点详细信息。")
@click.argument("node_id")
def node_info(node_id: str):
    asyncio.run(_async_node_info(node_id))


async def _async_node_info(node_id: str):
    #126: 原读本地 _get_master().nodes — 改走 Master HTTP API。
    data = await _master_http("GET", "/api/nodes")
    node = next((n for n in data.get("nodes", []) if n.get("node_id") == node_id), None)
    if not node:
        click.echo(f"节点不存在: {node_id}")
        return

    click.echo()
    click.echo(f"节点信息: {node_id}")
    click.echo(f"  主机名:      {node.get('hostname', '')}")
    click.echo(f"  IP:          {node.get('ip_address', '')}:{node.get('port', '')}")
    click.echo(f"  设备型号:    {node.get('device_model') or '未知'}")
    click.echo(f"  角色:        {node.get('role', 'worker')}")
    click.echo(f"  GPU 核心:    {node.get('gpu_cores', 0)}")
    click.echo(f"  CPU 核心:    {node.get('cpu_cores', 0)}")
    click.echo(f"  总内存:      {node.get('total_memory_gb', 0.0):.1f} GB")
    click.echo(f"  可用内存:    {node.get('available_memory_gb', 0.0):.1f} GB")
    click.echo(f"  状态:        {node.get('status', '')}")
    click.echo(f"  活跃任务:    {node.get('active_tasks', 0)}/{node.get('max_tasks', 0)}")
    click.echo(f"  调度分:      {node.get('score', 0.0):.3f}")
    click.echo(f"  驱动:        {', '.join(node.get('drivers', [])) or '无'}")


# 启动节点服务。
@node.command("start")
@click.option("--role", type=click.Choice(["master", "agent"]), required=True, help="节点角色")
@click.option("--host", default=None, help="监听地址 (缺省读 config.json)")
@click.option("--port", default=0, help="监听端口 (0=默认)")
@click.option("--master-host", default=None, help="Master 地址 (agent, 缺省读 config.json)")
@click.option("--master-port", default=None, type=int, help="Master 端口 (agent, 缺省读 config.json)")
@click.option(
    "--transport",
    type=click.Choice(["http", "fmp"]),
    default="http",
    help="通信协议: http 或 fmp",
)
@click.option("--no-mdns", is_flag=True, help="禁用 mDNS 发现")
@click.option("--auto-discover", is_flag=True, help="Agent 自动发现 Master")
def node_start(
    role: str,
    host: str | None,
    port: int,
    master_host: str | None,
    master_port: int | None,
    transport: str,
    no_mdns: bool,
    auto_discover: bool,
):
    asyncio.run(
        _async_node_start(
            role,
            host,
            port,
            master_host,
            master_port,
            transport,
            no_mdns,
            auto_discover,
        )
    )


async def _async_node_start(
    role: str,
    host: str | None,
    port: int,
    master_host: str | None,
    master_port: int | None,
    transport: str,
    no_mdns: bool,
    auto_discover: bool,
):
    global _master, _agent

    click.echo(f"🚀 启动 {role} 节点 (transport={transport})")
    #136: 记录进程组/会话 id — 事后分辨 "operator 会话回收组杀" 与 "应用崩溃"
    # (组杀无任何应用日志, 只有 pid 文件留死 pid; 崩溃必有 traceback/shutdown 日志)。
    logger.info(
        f"进程生命周期标识: pid={os.getpid()} pgid={os.getpgrp()} sid={os.getsid(0)} "
        f"(无崩溃日志的进程消失 = 会话回收组杀, 长期运行应走 launchd/fusion-sv 托管)"
    )

    if role == "master":
        host = host or "127.0.0.1"
        actual_port = port or 11452
        _master = ClusterMaster(host=host, port=actual_port)
        with_mdns = not no_mdns
        cfg = _get_config()
        # v0.14.0 item 4: mTLS config 段 → env 桥 (启动前应用, lazy is_enabled 即时生效)。
        try:
            from .security.mtls import configure_from_config as _mtls_cfg

            _mtls_cfg(cfg)
        except Exception as e:
            logger.warning(f"mTLS config 桥应用失败: {e}")
        # v0.14.0 item 2: node start 路径注入 observability config (消除裸构造兜底忽略 config)。
        _master._observability = ClusterObservability(
            retention_hours=cfg.get("observability.retention_hours", 24.0),
            persist=cfg.get("observability.persist", True),
        )
        # P4: 读 HA 配置接入 start() (默认关闭 → 单 Master)
        try:
            ha_config = cfg.get_ha_config()
        except Exception:
            ha_config = None
        await _master.start(
            with_server=True,
            with_mdns=with_mdns,
            ha_config=ha_config,
            config=cfg,  # P2-20 §6.8: 传 ClusterConfig 供 /api/v1/config/reload 热加载
        )

        if transport == "fmp":
            from .protocol import FMPServer

            fmp_server = FMPServer()
            await fmp_server.start(host=host, port=11446)
            _master._fmp_server = fmp_server
            click.echo(f"  FMP 服务已启动: {host}:11446")

        click.echo(
            f"✅ Master 已启动: {host}:{actual_port} (mDNS={'ON' if with_mdns else 'OFF'}, transport={transport})"
        )
    else:
        #125: agent 分支原先裸构造 AgentConfig — config.json (mlx 鉴权/node_id/心跳间隔等) 全被绕过。
        # 现在 config.json 为基线, CLI 显式 flag 覆盖 (flag 缺省 None = 未传)。
        cfg = _get_config()
        config = cfg.to_node_agent_config()
        if host:
            config.agent_host = host
        if port:
            config.agent_port = port
        if master_host:
            config.master_host = master_host
        if master_port:
            config.master_port = master_port
        _agent = NodeAgent(config)
        await _agent.start(with_server=True, auto_discover=auto_discover)

        if transport == "fmp":
            from .protocol import FMPConnectionManager

            fmp_conn = FMPConnectionManager()
            await fmp_conn.connect(master_host, 11446)
            _agent._fmp_conn = fmp_conn
            click.echo(f"  FMP 已连接 Master: {master_host}:11446")

        click.echo(f"✅ Agent 已启动: {_agent.config.node_id} (auto_discover={auto_discover}, transport={transport})")

    click.echo("按 Ctrl+C 停止...")
    stop_event = asyncio.Event()

    def _signal_handler():
        logger.info("收到停止信号, 开始优雅关停 drain...")
        stop_event.set()

    loop = asyncio.get_running_loop()
    import signal as _signal

    for sig in (_signal.SIGTERM, _signal.SIGINT):
        try:
            loop.add_signal_handler(sig, _signal_handler)
        except (NotImplementedError, RuntimeError):
            # 某些平台 (Windows) 不支持 add_signal_handler, 退回 KeyboardInterrupt
            pass

    try:
        await stop_event.wait()
    except KeyboardInterrupt:
        pass
    finally:
        # 优雅关停: drain 在途任务 (Master.stop / Agent.stop 内部 await 关停)
        if _agent:
            try:
                await _agent.stop()
            except Exception as e:
                logger.warning(f"Agent 关停异常: {e}")
        if _master:
            try:
                await _master.stop()
            except Exception as e:
                logger.warning(f"Master 关停异常: {e}")
        click.echo("⏹️  已停止")


# 通过 mDNS 发现局域网内节点。
@node.command("discover", help="通过 mDNS 发现局域网内节点。")
@click.option("--timeout", default=5.0, help="发现超时(秒)")
def node_discover(timeout: float):
    asyncio.run(_async_node_discover(timeout))


async def _async_node_discover(timeout: float):
    from .discovery import MDNSDiscovery

    click.echo(f"🔍 mDNS 发现中... (超时: {timeout}s)")
    mdns = MDNSDiscovery()
    nodes = await mdns.browse_async(timeout=timeout)

    if not nodes:
        click.echo("未发现任何节点")
        return

    click.echo()
    click.echo(f"{'名称':<24} {'IP':<16} {'端口':<8} {'角色':<10} {'属性'}")
    click.echo("-" * 80)

    for n in nodes:
        role = n.properties.get("role", "unknown")
        props_str = " ".join(f"{k}={v}" for k, v in n.properties.items() if k != "role")
        click.echo(f"{n.name:<24} {n.host:<16} {n.port:<8} {role:<10} {props_str}")

    click.echo()
    click.echo(f"发现 {len(nodes)} 个节点")


# ── 集群管理 ──


# 集群管理：启动、停止、状态。
@cli.group(help="集群管理：启动、停止、状态。")
def cluster():
    pass


# 启动集群服务。
@cluster.command("start", help="启动集群服务。")
@click.option("--mode", type=click.Choice(["master", "agent", "both"]), default="master")
@click.option("--transport", type=click.Choice(["http", "fmp"]), default="http")
def cluster_start(mode: str, transport: str):
    asyncio.run(_async_cluster_start(mode, transport))


async def _async_cluster_start(mode: str, transport: str = "http"):
    global _master, _agent

    if mode in ("master", "both"):
        cfg = _get_config()
        _master = ClusterMaster(
            host=cfg.get("cluster.master_host", "127.0.0.1"),
            port=cfg.get("cluster.master_port", 11452),
        )
        # v0.14.0 item 4: mTLS config 段 → env 桥 (启动前应用)。
        try:
            from .security.mtls import configure_from_config as _mtls_cfg

            _mtls_cfg(cfg)
        except Exception as e:
            logger.warning(f"mTLS config 桥应用失败: {e}")
        # P1-H 注入租户并发配额 (DEFAULT_CONFIG scheduling.tenant_max_concurrent)。
        # P1-19: 注入优先级队列上限 (scheduling.max_pending_queue, 0=不限, 默认 1000)。
        _master.configure_scheduling(
            cfg.get("scheduling.tenant_max_concurrent", 4),
            max_pending_queue=cfg.get("scheduling.max_pending_queue", 1000),
            idempotency_ttl_seconds=cfg.get("scheduling.idempotency_ttl_seconds", 86400.0),
            drain_long_task_threshold=cfg.get("drain.long_task_threshold_seconds", 300.0),
        )
        # P0-8: 注入带配置 retention 的 Observability (master.start 接生命周期 + 路由)。
        # v0.14.0 item 2: persist 默认 True (企业生产跨重启保留)。
        _master._observability = ClusterObservability(
            retention_hours=cfg.get("observability.retention_hours", 168.0),
            persist=cfg.get("observability.persist", True),
        )
        # v0.14.0 item 1: 修 HA 接线漏 — cluster start 路径原调 _master.start() 不带 ha_config,
        # 该路径永不启 HA。与 node start 对齐, 读 get_ha_config() 传入。
        try:
            ha_config = cfg.get_ha_config()
        except Exception:
            ha_config = None
        await _master.start(ha_config=ha_config, config=cfg)

        if transport == "fmp":
            from .protocol import FMPServer

            fmp_server = FMPServer()
            await fmp_server.start(host=_master.host, port=11446)
            _master._fmp_server = fmp_server

        click.echo(f"✅ Cluster Master 已启动 (端口 {_master.port}, transport={transport})")

    if mode in ("agent", "both"):
        agent_config = _get_config().to_node_agent_config()
        _agent = NodeAgent(agent_config)
        await _agent.start()
        click.echo(f"✅ Node Agent 已启动: {_agent.config.node_id}")


# 停止集群服务。
@cluster.command("stop", help="停止集群服务。")
def cluster_stop():
    asyncio.run(_async_cluster_stop())


async def _async_cluster_stop():
    global _master, _agent

    if _agent:
        await _agent.stop()
    if _master:
        await _master.stop()

    click.echo("⏹️  集群服务已停止")


# 查看集群状态。
@cluster.command("status", help="查看集群状态。")
def cluster_status():
    asyncio.run(_async_cluster_status())


async def _async_cluster_status():
    #126: 原用 _get_master() 本地实例 — agent/远程机上恒空集群。改走 Master HTTP API。
    stats = await _master_http("GET", "/api/cluster/stats")

    click.echo()
    click.echo("📊 集群状态")
    click.echo(f"  总节点:     {stats['total_nodes']}")
    click.echo(f"  在线节点:   {stats['online_nodes']}")
    click.echo(f"  总任务:     {stats['total_tasks']}")
    click.echo(f"  活跃任务:   {stats['active_tasks']}")
    click.echo(f"  已完成:     {stats['completed_tasks']}")
    click.echo(f"  失败:       {stats['failed_tasks']}")
    click.echo(f"  KV 缓存:    {stats['kv_cache_entries']} 条目")
    click.echo(f"  总内存:     {stats['total_memory_gb']:.1f} GB")
    click.echo(f"  可用内存:   {stats['available_memory_gb']:.1f} GB")


# ── 节点审批 ──


# 通过 HTTP 调用远程 Master（带 Bearer token）。
async def _master_http(method: str, path: str, json_body: dict | None = None) -> dict:
    import httpx

    from fusion_multi_node.utils.auth import load_or_create_token

    host = os.environ.get("FUSION_MULTINODE_HOST") or _get_config().get("cluster.master_host", "127.0.0.1")
    port = service_port("multinode", _get_config().get("cluster.master_port", 11452))
    token = load_or_create_token()
    headers = {"Authorization": f"Bearer {token}"}
    url = f"http://{host}:{port}{path}"
    async with httpx.AsyncClient(trust_env=False, timeout=10.0, headers=headers) as client:
        if method == "GET":
            resp = await client.get(url)
        else:
            resp = await client.post(url, json=json_body or {})
        if resp.status_code >= 400:
            raise click.ClickException(f"Master 返回 {resp.status_code}: {resp.text}")
        return resp.json()


# 审批通过待加入节点。
@cluster.command("approve", help="审批通过待加入节点。")
@click.argument("node_id")
@click.option("--by", "approved_by", default="admin", help="审批人")
def cluster_approve(node_id: str, approved_by: str):
    result = asyncio.run(_master_http("POST", "/api/nodes/approve", {"node_id": node_id, "approved_by": approved_by}))
    click.echo(f"✅ 节点 {result.get('node_id')} 审批通过 (by {result.get('approved_by')})")


# 拒绝待加入节点。
@cluster.command("reject", help="拒绝待加入节点。")
@click.argument("node_id")
@click.option("--reason", default="", help="拒绝原因")
def cluster_reject(node_id: str, reason: str):
    result = asyncio.run(_master_http("POST", "/api/nodes/reject", {"node_id": node_id, "reason": reason}))
    click.echo(f"❌ 节点 {result.get('node_id')} 已拒绝")


# 列出待审批节点。
@cluster.command("pending", help="列出待审批节点。")
def cluster_pending():
    result = asyncio.run(_master_http("GET", "/api/nodes/pending"))
    pending = result.get("pending", [])
    if not pending:
        click.echo("暂无待审批节点")
        return
    click.echo(f"待审批节点 ({len(pending)}):")
    for p in pending:
        click.echo(f"  {p['node_id']:<20} {p.get('hostname', ''):<16} {p.get('ip_address', '')}")


# #63/#69: 标记节点排水 (停止接新任务, 在途任务继续)。
#
# --wait: 轮询 drain-status 直到 ready=true 或超时。长任务 (timeout > 阈值) 活跃时
# 不会变 ready, --wait 超时 (MVP refuse-long, 不做 checkpoint 迁移)。
#
@cluster.command(
    "drain",
    help="标记节点排水 (停止接新任务, 在途任务继续); --wait 轮询 drain-status 直到 ready 或超时。",
)
@click.argument("node_id")
@click.option("--wait", is_flag=True, help="#69: 等待在途任务排空 (ready=true) 再返回")
@click.option("--timeout", "wait_timeout", default=600, help="#69: --wait 超时秒 (默认 600)")
def cluster_drain(node_id: str, wait: bool, wait_timeout: int):
    asyncio.run(_master_http("POST", f"/api/nodes/{node_id}/drain"))
    click.echo(f"✅ 节点 {node_id} 已排水 (停止接新任务)")
    if not wait:
        return
    asyncio.run(_drain_wait(node_id, wait_timeout))


# #69: 轮询 /api/nodes/{id}/drain-status 直到 ready 或超时。
async def _drain_wait(node_id: str, wait_timeout: int):
    import time as _time

    deadline = _time.monotonic() + max(0, int(wait_timeout))
    interval = 2.0
    while _time.monotonic() < deadline:
        try:
            st = await _master_http("GET", f"/api/nodes/{node_id}/drain-status")
        except click.ClickException as e:
            click.echo(f"⚠️  查询 drain-status 失败: {e}")
            raise
        if st.get("ready"):
            click.echo(f"✅ 节点 {node_id} 在途任务已排空 (ready), 可安全停服务")
            return
        in_flight = st.get("in_flight", 0)
        long_task = st.get("long_task_active", False)
        click.echo(f"⏳ 等待排空: in_flight={in_flight} long_task_active={long_task}")
        await asyncio.sleep(interval)
    st = await _master_http("GET", f"/api/nodes/{node_id}/drain-status")
    click.echo(
        f"❌ --wait 超时 ({wait_timeout}s): in_flight={st.get('in_flight', 0)} "
        f"long_task_active={st.get('long_task_active', False)} — 节点未排空, "
        f"长任务阻塞或超时过短"
    )
    raise SystemExit(1)


# #63: 取消节点排水 (恢复接新任务)。
@cluster.command("undrain", help="63: 取消节点排水 (恢复接新任务)。")
@click.argument("node_id")
def cluster_undrain(node_id: str):
    asyncio.run(_master_http("POST", f"/api/nodes/{node_id}/undrain"))
    click.echo(f"✅ 节点 {node_id} 已恢复接新任务")


# #73: 转发 supervisor 操作到指定节点 (经 master → 对端 agent → 本机 fusion-sv)。
@cluster.command("supervisor", help="73: 转发 supervisor 操作到指定节点 (经 master → 对端 agent → 本机 fusion-sv)。")
@click.argument("op", type=click.Choice(["status", "drain", "rollout", "shutdown", "backup"]))
@click.argument("node_id")
@click.option("--svc", "-s", default="", help="supervisor 服务名 (可选)")
def cluster_supervisor(op: str, node_id: str, svc: str):
    query = f"?svc={svc}" if svc else ""
    r = asyncio.run(_master_http("POST", f"/api/nodes/{node_id}/supervisor/{op}{query}"))
    ok = r.get("ok")
    available = r.get("available")
    if not available:
        click.echo(f"⚠️  节点 {node_id} supervisor 不可用 (fusion-sv 未安装/不可达): {r.get('error', '')}")
        raise SystemExit(1)
    if not ok:
        click.echo(f"❌ supervisor {op} 失败: {r.get('error', '')}")
        raise SystemExit(1)
    click.echo(f"✅ 节点 {node_id} supervisor {op} 完成")
    out = r.get("output")
    if out is not None:
        click.echo(out)


# #73: 节点滚动发布 — drain (排空) → supervisor rollout (重启服务) → undrain (恢复)。
#
# MVP 顺序执行, 不做跨节点并行编排。长任务阻塞 drain --wait 时中止 (不 rollout)。
#
@cluster.command(
    "rollout-node",
    help="节点滚动发布: drain → supervisor rollout → undrain (MVP 顺序执行)。",
)
@click.argument("node_id")
@click.option("--svc", "-s", default="", help="supervisor 服务名 (可选)")
@click.option("--wait/--no-wait", default=True, help="#73: drain 前先等在途排空 (默认等)")
@click.option("--timeout", "wait_timeout", default=600, help="#73: drain --wait 超时秒 (默认 600)")
def cluster_rollout_node(node_id: str, svc: str, wait: bool, wait_timeout: int):
    asyncio.run(_master_http("POST", f"/api/nodes/{node_id}/drain"))
    click.echo(f"✅ 节点 {node_id} 已排水")
    if wait:
        try:
            asyncio.run(_drain_wait(node_id, wait_timeout))
        except SystemExit:
            click.echo("❌ drain --wait 未排空, 中止 rollout (节点仍 drain, 不会接新任务)")
            raise
    query = f"?svc={svc}" if svc else ""
    r = asyncio.run(_master_http("POST", f"/api/nodes/{node_id}/supervisor/rollout{query}"))
    if not r.get("ok"):
        click.echo(f"❌ supervisor rollout 失败: {r.get('error', '')} (节点仍 drain)")
        raise SystemExit(1)
    click.echo(f"✅ 节点 {node_id} supervisor rollout 完成")
    asyncio.run(_master_http("POST", f"/api/nodes/{node_id}/undrain"))
    click.echo(f"✅ 节点 {node_id} 已恢复接新任务 — rollout 完成")


# ── 任务管理 ──


# 任务管理：提交、查看、取消。
@cli.group(help="任务管理：提交、查看、取消。")
def task():
    pass


# 提交任务到集群。
@task.command("submit", help="提交任务到集群。")
@click.option("--name", "-n", required=True, help="任务名称")
@click.option("--model", "-m", default="", help="模型名称")
@click.option("--mode", type=click.Choice(["pipeline", "data"]), default="pipeline")
@click.option("--prompt", "-p", default="", help="推理 prompt")
@click.option("--timeout", "-t", default=300, help="超时秒数")
def task_submit(name: str, model: str, mode: str, prompt: str, timeout: int):
    asyncio.run(_async_task_submit(name, model, mode, prompt, timeout))


async def _async_task_submit(name: str, model: str, mode: str, prompt: str, timeout: int):
    master = _get_master()

    task = ClusterTask(
        task_id=f"task_{uuid.uuid4().hex[:12]}",
        name=name,
        mode=ParallelMode.PIPELINE if mode == "pipeline" else ParallelMode.DATA,
        model_name=model,
        timeout_seconds=float(timeout),
    )

    if await master.assign_task(task):
        click.echo(f"✅ 任务已提交: {task.task_id}")
        click.echo(f"   名称:     {name}")
        click.echo(f"   模式:     {mode}")
        click.echo(f"   模型:     {model or '默认'}")
        click.echo(f"   节点:     {', '.join(task.assigned_nodes)}")
    else:
        click.echo("❌ 任务提交失败: 可用节点不足")


# 列出所有任务。
@task.command("list", help="列出所有任务。")
def task_list():
    master = _get_master()
    tasks = list(master.tasks.values())

    if not tasks:
        click.echo("暂无任务")
        return

    click.echo()
    click.echo(f"{'任务ID':<16} {'名称':<20} {'模式':<10} {'状态':<12} {'耗时':<10}")
    click.echo("-" * 70)

    for t in tasks:
        duration = ""
        if t.started_at > 0:
            end = t.completed_at or time.time()
            duration = f"{end - t.started_at:.1f}s"
        status_icon = {
            TaskStatus.PENDING: "⏳",
            TaskStatus.RUNNING: "🔄",
            TaskStatus.COMPLETED: "✅",
            TaskStatus.FAILED: "❌",
            TaskStatus.MIGRATED: "➡️",
            TaskStatus.TIMEOUT: "⏰",
            TaskStatus.PARTIAL: "🟡",
        }.get(t.status, "⚪")
        click.echo(
            f"{t.task_id[:14]:<16} {t.name:<20} {t.mode.value:<10} {status_icon} {t.status.value:<10} {duration:<10}"
        )

    click.echo()
    click.echo(f"总计: {len(tasks)} 任务")


# 取消任务。
@task.command("cancel", help="取消任务。")
@click.argument("task_id")
def task_cancel(task_id: str):
    asyncio.run(_async_task_cancel(task_id))


async def _async_task_cancel(task_id: str):
    master = _get_master()
    task = await master.get_task(task_id)
    if not task:
        click.echo(f"任务不存在: {task_id}")
        return
    ok = await master.cancel_task(task_id, reason="cancelled by user", cancel_sub_tasks=True)
    if ok:
        click.echo(f"已取消任务: {task_id}")
    else:
        click.echo(f"取消任务失败 (状态不允许): {task_id}")


# ── 配置管理 ──


# 配置管理。
@cli.group(help="配置管理。")
def config():
    pass


# 列出所有配置。
@config.command("list", help="列出所有配置。")
def config_list():
    click.echo()
    click.echo("⚙️  Fusion-Multi-Node 配置")
    click.echo(f"  配置文件: {_get_config().config_path}")
    click.echo()
    click.echo(json.dumps(_get_config()._data, indent=2, ensure_ascii=False))


# 获取配置项。
@config.command("get", help="获取配置项。")
@click.argument("key")
def config_get(key: str):
    value = _get_config().get(key)
    if value is not None:
        click.echo(f"{key} = {json.dumps(value, ensure_ascii=False)}")
    else:
        click.echo(f"未知配置项: {key}")


# 设置配置项。
@config.command("set", help="设置配置项。")
@click.argument("key")
@click.argument("value")
def config_set(key: str, value: str):
    try:
        parsed = json.loads(value)
    except (json.JSONDecodeError, TypeError):
        parsed = value
    try:
        _get_config().set(key, parsed)
    except Exception as e:
        click.echo(f"配置校验失败: {e}", err=True)
        raise SystemExit(1)
    click.echo(f"已设置 {key} = {json.dumps(parsed, ensure_ascii=False)}")


def _get_master() -> ClusterMaster:
    global _master
    if _master is None:
        _master = ClusterMaster(
            host=_get_config().get("cluster.master_host", "127.0.0.1"),
            port=_get_config().get("cluster.master_port", 11452),
        )
    return _master


# ── 网络拓扑命令 ──


# 网络拓扑检测与链路优化。
@cli.group(help="网络拓扑检测与链路优化。")
def network():
    pass


# 检测本机网络拓扑和链路类型。
@network.command("detect", help="检测本机网络拓扑和链路类型。")
def network_detect():
    asyncio.run(_async_network_detect())


async def _async_network_detect():
    click.echo()
    click.echo("🌐 网络拓扑检测")
    click.echo()

    detector = NetworkTopologyDetector()
    interfaces = await detector.detect()

    if not interfaces:
        click.echo("  未检测到网络接口")
        return

    click.echo(f"{'接口':<12} {'类型':<20} {'带宽':<12} {'延迟':<10} {'RDMA':<8}")
    click.echo("-" * 65)

    for name, link in sorted(interfaces.items(), key=lambda x: x[1].priority):
        rdma = "✅" if link.is_rdma else "❌"
        click.echo(
            f"{name:<12} {link.type.value:<20} {link.bandwidth_mbps:.0f}Mbps{'':<4} "
            f"{link.latency_ms:<10.2f}ms {rdma:<8}"
        )

    click.echo()
    best = detector.get_best_link()
    if best:
        click.echo(f"✅ 最优链路: {best.interface} ({best.type.value})")
        click.echo(f"   推荐压缩策略: {detector.get_recommended_compression()}")
    if detector.is_thunderbolt_available():
        click.echo("⚡ Thunderbolt 高速链路可用，推荐 RDMA 传输")


#137: master 跨机可达性自检 — loopback 通但本机 LAN IP 不通 = 绑定回环/防火墙问题。
@network.command(
    "doctor",
    help="master 可达性自检: 分别经 loopback 与本机 LAN IP 连 master 端口, 区分绑定/防火墙问题。",
)
@click.option("--host", default=None, help="Master 地址 (缺省读 config cluster.master_host)")
@click.option("--port", default=None, type=int, help="Master 端口 (缺省读 config cluster.master_port)")
def network_doctor(host: str | None, port: int | None):
    asyncio.run(_async_network_doctor(host, port))


async def _async_network_doctor(host: str | None, port: int | None):
    import socket

    cfg = _get_config()
    master_host = host or os.environ.get("FUSION_MULTINODE_HOST") or cfg.get("cluster.master_host", "127.0.0.1")
    master_port = port or service_port("multinode", cfg.get("cluster.master_port", 11452))

    click.echo()
    click.echo("🩺 Master 可达性自检")
    click.echo(f"  master: {master_host}:{master_port}")

    # 本机 LAN IP — UDP connect 选路由 (无包发出, 只取源地址), 失败不致命。
    lan_ip = ""
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.settimeout(2.0)
        s.connect(("10.255.255.255", 1))
        lan_ip = s.getsockname()[0]
        s.close()
    except Exception as e:
        logger.debug(f"LAN IP 探测失败: {e}")
    click.echo(f"  本机 LAN IP: {lan_ip or '未知'}")

    loopback_ok = False
    lan_ok = False
    try:
        reader, writer = await asyncio.wait_for(asyncio.open_connection("127.0.0.1", master_port), timeout=3.0)
        writer.close()
        loopback_ok = True
        click.echo(f"  loopback 127.0.0.1:{master_port} → 可达")
    except Exception as e:
        click.echo(f"  loopback 127.0.0.1:{master_port} → 不可达 ({type(e).__name__})")
    if lan_ip:
        try:
            reader, writer = await asyncio.wait_for(asyncio.open_connection(lan_ip, master_port), timeout=3.0)
            writer.close()
            lan_ok = True
            click.echo(f"  LAN {lan_ip}:{master_port} → 可达")
        except Exception as e:
            click.echo(f"  LAN {lan_ip}:{master_port} → 不可达 ({type(e).__name__})")

    click.echo()
    if loopback_ok and lan_ok:
        click.echo("✅ 两种路径均可达 — master 绑定与防火墙无阻断")
    elif loopback_ok and lan_ip and not lan_ok:
        click.echo("⚠️  loopback 可达但 LAN IP 不可达 — 远端节点将 ECONNREFUSED。排查:")
        click.echo("  1. master 绑定: config cluster.bind_host 应为 0.0.0.0 (多机部署), 当前绑定回环只听本机")
        click.echo("  2. macOS 应用防火墙按 python 解释器逐个放行 — 检查并放行当前解释器:")
        click.echo("     sudo /usr/libexec/ApplicationFirewall/socketfilterfw --listapps")
        click.echo("     sudo /usr/libexec/ApplicationFirewall/socketfilterfw --add <python> && --unblockapp <python>")
    elif not loopback_ok:
        click.echo("⚠️  master 本机即不可达 — 服务未启动或端口不符 (./start.sh status)")



# ── Caveman 压缩命令 ──


# Caveman Token 压缩管理。
@cli.group(help="Caveman Token 压缩管理。")
def caveman():
    pass


# 测试 Caveman 压缩效果。
@caveman.command("test", help="测试 Caveman 压缩效果。")
@click.argument("data", default="The quick brown fox jumps over the lazy dog. " * 10)
def caveman_test(data: str):
    asyncio.run(_async_caveman_test(data))


async def _async_caveman_test(data: str):
    click.echo()
    click.echo("🔧 Caveman 压缩测试")
    click.echo()

    raw_bytes = data.encode("utf-8")
    manager = CavemanManager()

    for method in ["zlib", "diff", "dict"]:
        _compressed, _used_method, stats = await manager.compress_tensor(raw_bytes, link_type="ethernet_1g")
        click.echo(
            f"  {method:<10} 原始: {stats.original_bytes:>8} bytes → "
            f"压缩: {stats.compressed_bytes:>8} bytes "
            f"({stats.ratio * 100:.1f}%) 耗时: {stats.time_ms:.1f}ms"
        )

    click.echo()
    overall = manager.get_stats()
    click.echo(f"  总体压缩率: {overall['overall_ratio'] * 100:.1f}%")
    click.echo(f"  节省带宽:   {overall['savings_percent']:.1f}%")


# ── KV 缓存命令 ──


# KV 缓存共享管理。
@cli.group(help="KV 缓存共享管理。")
def kv():
    pass


# 查看 KV 缓存统计。
@kv.command("stats", help="查看 KV 缓存统计。")
def kv_stats():
    asyncio.run(_async_kv_stats())


async def _async_kv_stats():
    master = _get_master()
    stats = await master.get_stats()
    click.echo()
    click.echo("📦 KV 缓存统计")
    click.echo(f"  缓存条目: {stats.get('kv_cache_entries', 0)}")


# 预热 KV 缓存。
@kv.command("warm", help="预热 KV 缓存。")
@click.option("--prompt", "-p", multiple=True, help="预热 prompt")
@click.option("--nodes", "-n", multiple=True, help="目标节点")
def kv_warm(prompt: list, nodes: list):
    asyncio.run(_async_kv_warm(list(prompt), list(nodes)))


async def _async_kv_warm(prompts: list, nodes: list):
    if not prompts:
        click.echo("请指定 --prompt")
        return
    if not nodes:
        nodes = list(await _get_master().get_online_nodes())
        nodes = [n.node_id for n in nodes]

    manager = KVSharingManager()
    results = await manager.warm_cache("default", prompts, nodes)
    click.echo(f"预热完成: {results['success']} 成功, {results['failed']} 失败")


# ── v0.14.0 item 6: 数据备份/恢复 ──

# 备份范围 — ~/.fusion/multi-node/ 下全部状态文件 (生产数据跨重启/迁移必备)。
# 含 .cluster_token 明文 (备份须含 token 才能恢复), 备份文件 0600 + 日志警告妥善保管。
_BACKUP_PATTERNS = (
    "config.json",
    "tasks.json",
    "election_state.json",
    "rule_epoch.json",
    "kv_cache.json",
    "users.json",
    "audit.log",
    "observability.jsonl",
    ".cluster_token",
)


def _multi_node_dir() -> Path:
    return Path.home() / ".fusion" / "multi-node"


# 数据备份/恢复 (config/tasks/kv/users/audit/tls/cluster_token)。
@cli.group(help="数据备份/恢复 (config/tasks/kv/users/audit/tls/cluster_token)。")
def backup():
    pass


# 打包 ~/.fusion/multi-node/ 全量状态 → tar.gz (原子 tmp+rename, 0600)。
@backup.command("create")
@click.option(
    "--out",
    "-o",
    type=click.Path(file_okay=False),
    default="",
    help="输出目录 (默认 ~/.fusion/multi-node/backups/)",
)
def backup_create(out: str):
    src = _multi_node_dir()
    out_dir = Path(out) if out else src / "backups"
    out_dir.mkdir(parents=True, exist_ok=True)
    ts = time.strftime("%Y%m%d-%H%M%S")
    dest = out_dir / f"mn-{ts}.tar.gz"
    tmp = dest.with_suffix(dest.suffix + ".tmp")
    included: list[str] = []
    try:
        with tarfile.open(tmp, "w:gz") as tar:
            for name in _BACKUP_PATTERNS:
                fpath = src / name
                if fpath.exists():
                    tar.add(fpath, arcname=name)
                    included.append(name)
            # tls/ + kv/ 子目录全量打包 (证书 + KV 持久化数据)
            for subdir in ("tls", "kv"):
                d = src / subdir
                if d.exists() and d.is_dir():
                    tar.add(d, arcname=subdir)
                    included.append(f"{subdir}/")
        os.chmod(tmp, 0o600)
        os.replace(tmp, dest)
    except Exception as e:
        logger.error(f"备份创建失败: {e}")
        if tmp.exists():
            tmp.unlink(missing_ok=True)
        click.echo(f"❌ 备份失败: {e}", err=True)
        raise click.Abort()
    click.echo(f"✅ 备份已创建: {dest}")
    click.echo(f"   含 {len(included)} 项: {', '.join(included) if included else '(空)'}")
    if ".cluster_token" in included:
        click.echo("⚠️  备份含 .cluster_token 明文, 妥善保管 (0600 权限)")


# 从 tar.gz 恢复 — 覆盖 ~/.fusion/multi-node/ (建议先停服)。
@backup.command("restore", help="从 tar.gz 恢复 — 覆盖 ~/.fusion/multi-node/ (建议先停服)。")
@click.option("--in", "in_file", required=True, type=click.Path(exists=True, dir_okay=False), help="备份 tar.gz 路径")
@click.option("--yes", "-y", is_flag=True, help="跳过确认")
def backup_restore(in_file: str, yes: bool):
    dest = _multi_node_dir()
    if not yes:
        click.echo(f"将解包覆盖: {dest}")
        click.echo("建议先停服 (./start.sh stop) 再恢复, 避运行态文件竞争。")
        click.confirm("确认继续恢复?", abort=True)
    dest.mkdir(parents=True, exist_ok=True)
    restored: list[str] = []
    try:
        with tarfile.open(in_file, "r:gz") as tar:
            # 安全校验: 拒路径逃逸 (.. / 绝对路径 / symlink-linkname 越界), 防解包写任意位置。
            # extractall filter='data' (PEP 706, py3.12+) 再兜底拒 symlink/hardlink/device,
            # 双层防护: 显式校验 + filter。恶意 tar symlink → /etc/passwd 不越界写入。
            for member in tar.getmembers():
                if member.name.startswith("/") or ".." in Path(member.name).parts:
                    logger.error(f"备份含不安全路径, 拒解包: {member.name}")
                    click.echo(f"❌ 备份含不安全路径: {member.name}", err=True)
                    raise click.Abort()
                # symlink/hardlink 目标越界校验 (linkname 指向 dest 外 = TarSlip 变种)
                if member.issym() or member.islnk():
                    link = member.linkname
                    if link.startswith("/") or ".." in Path(link).parts:
                        logger.error(f"备份含不安全链接目标, 拒解包: {member.name} → {link}")
                        click.echo(f"❌ 备份含不安全链接: {member.name}", err=True)
                        raise click.Abort()
            tar.extractall(dest, filter="data")
            restored = [m.name for m in tar.getmembers() if not (m.issym() or m.islnk())]
    except tarfile.ReadError as e:
        logger.error(f"备份文件损坏: {e}")
        click.echo(f"❌ 备份文件损坏或非 tar.gz: {e}", err=True)
        raise click.Abort()
    # 恢复后敏感文件权限复原
    token_file = dest / ".cluster_token"
    if token_file.exists():
        try:
            os.chmod(token_file, 0o600)
        except OSError:
            pass
    click.echo(f"✅ 恢复完成: {dest}")
    click.echo(f"   还原 {len(restored)} 项: {', '.join(restored[:8])}{'...' if len(restored) > 8 else ''}")


def main():
    cli()


if __name__ == "__main__":
    main()
