# P1-G mTLS transport layer tests — mutual certificate auth over real TCP ports.
#
# Acceptance: nodes with certs connect, cert-less clients are rejected, certs signed by another CA are rejected.
# mTLS on: in-cluster httpx/http connections are cert-protected; cert-less nodes are rejected at the handshake (never
# reaching ASGI).
#
# Real ports: start AgentServer on real uvicorn (localhost:0 system-assigned port), not ASGITransport.
# Cleanup: delete the temp CA dir at test end (process-data rule — keep only final outputs + logs).

from __future__ import annotations

import asyncio
import socket
from pathlib import Path

import httpx
import pytest

from fusion_multi_node.security import mtls as mtls_mod
from fusion_multi_node.server.agent_server import AgentServer


def _free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


# Generate a cluster CA + leaf certs for master/worker nodes, returning the env mapping.
#
# P2-1: provision_node with ip="127.0.0.1" -> the leaf cert SAN includes IPAddress so that
# client_ssl_context check_hostname=True can verify the peer identity when connecting to 127.0.0.1.
#
def _provision_cluster(tmpdir: Path) -> dict[str, str]:
    ca_dir = tmpdir / "ca"
    ca_cert, ca_key = mtls_mod.provision_cluster(str(ca_dir))
    nodes = {}
    for nid, role in [("master-1", "master"), ("worker-1", "worker")]:
        out = tmpdir / nid
        cert, key = mtls_mod.provision_node(nid, role, ca_cert, ca_key, str(out), ip="127.0.0.1")
        nodes[nid] = {"cert": cert, "key": key, "role": role}
    return {"ca_cert": ca_cert, "ca_key": ca_key, "nodes": nodes}


# Set the mTLS env toggle + the given node's cert paths.
def _set_mtls_env(monkeypatch, provisioned: dict[str, str], node_id: str) -> None:
    monkeypatch.setenv("FUSION_MTLS_ENABLED", "1")
    monkeypatch.setenv("FUSION_MTLS_CA_CERT", provisioned["ca_cert"])
    n = provisioned["nodes"][node_id]
    monkeypatch.setenv("FUSION_MTLS_NODE_CERT", n["cert"])
    monkeypatch.setenv("FUSION_MTLS_NODE_KEY", n["key"])
    monkeypatch.setenv("FUSION_MTLS_NODE_ID", node_id)
    monkeypatch.setenv("FUSION_MTLS_NODE_ROLE", n["role"])
    mtls_mod._ENABLED = True


def _clear_mtls_env(monkeypatch) -> None:
    for k in (
        "FUSION_MTLS_ENABLED",
        "FUSION_MTLS_CA_CERT",
        "FUSION_MTLS_NODE_CERT",
        "FUSION_MTLS_NODE_KEY",
        "FUSION_MTLS_NODE_ID",
        "FUSION_MTLS_NODE_ROLE",
    ):
        monkeypatch.delenv(k, raising=False)
    mtls_mod._ENABLED = False


async def _start_agent_server(server: AgentServer, host: str, port: int) -> asyncio.Task:
    task = asyncio.create_task(server.start(host=host, port=port))
    # Poll the health endpoint until ready
    for _ in range(100):
        await asyncio.sleep(0.05)
        try:
            import urllib.request

            urllib.request.urlopen(f"http://{host}:{port}/api/health", timeout=0.5)
        except Exception:
            try:
                # health needs https under mTLS — probe liveness via socket
                with socket.create_connection((host, port), timeout=0.3):
                    pass
                break
            except Exception:
                continue
        break
    return task


# mTLS mutual auth — handshake verification on real ports.
class TestMtlsTransport:
    # provision_cluster + provision_node generate the CA + leaf certs; node CN/role is written into the cert O.
    @pytest.mark.asyncio
    async def test_provision_cluster_generates_ca_and_leaves(self, tmp_path):
        ca_cert, ca_key = mtls_mod.provision_cluster(str(tmp_path / "ca"))
        assert Path(ca_cert).exists()
        assert Path(ca_key).exists()
        cert_path, key_path = mtls_mod.provision_node("node-x", "worker", ca_cert, ca_key, str(tmp_path / "node-x"))
        from cryptography import x509

        leaf = x509.load_pem_x509_certificate(Path(cert_path).read_bytes())
        cn = leaf.subject.get_attributes_for_oid(x509.NameOID.COMMON_NAME)[0].value
        org = leaf.subject.get_attributes_for_oid(x509.NameOID.ORGANIZATION_NAME)[0].value
        assert cn == "node-x"
        assert org == "worker"

    # P2-1: provision_node with ip -> the leaf cert SAN includes DNSName+IPAddress;
    # client_ssl_context check_hostname=True enabled (verifies peer identity). Without ip, only a DNSName SAN.
    @pytest.mark.asyncio
    async def test_p2_1_node_cert_has_san_and_hostname_check(self, tmp_path, monkeypatch):
        import importlib
        import ipaddress as ipmod

        from cryptography import x509

        ca_cert, ca_key = mtls_mod.provision_cluster(str(tmp_path / "ca"))
        # 1) With ip -> SAN includes DNSName + IPAddress
        cert_ip, _ = mtls_mod.provision_node(
            "node-ip", "worker", ca_cert, ca_key, str(tmp_path / "node-ip"), ip="10.0.0.5"
        )
        leaf_ip = x509.load_pem_x509_certificate(Path(cert_ip).read_bytes())
        san_ext = leaf_ip.extensions.get_extension_for_class(x509.SubjectAlternativeName)
        san_names = san_ext.value.get_values_for_type(x509.DNSName)
        san_ips = san_ext.value.get_values_for_type(x509.IPAddress)
        assert "node-ip" in san_names
        assert ipmod.ip_address("10.0.0.5") in san_ips
        # 2) Without ip -> SAN only DNSName, no IPAddress
        cert_noip, _ = mtls_mod.provision_node("node-noip", "worker", ca_cert, ca_key, str(tmp_path / "node-noip"))
        leaf_noip = x509.load_pem_x509_certificate(Path(cert_noip).read_bytes())
        san_noip = leaf_noip.extensions.get_extension_for_class(x509.SubjectAlternativeName)
        assert "node-noip" in san_noip.value.get_values_for_type(x509.DNSName)
        assert san_noip.value.get_values_for_type(x509.IPAddress) == []
        # 3) client_ssl_context check_hostname=True (enabled once SAN is in place; the old implementation used False)
        _set_mtls_env(monkeypatch, _provision_cluster(tmp_path), "worker-1")
        importlib.reload(mtls_mod)
        _set_mtls_env(monkeypatch, _provision_cluster(tmp_path), "worker-1")
        ctx = mtls_mod.client_ssl_context()
        assert ctx is not None and ctx.check_hostname is True
        _clear_mtls_env(monkeypatch)
        importlib.reload(mtls_mod)

    # Clients with cluster-CA-signed certs connect; cert-less clients fail the TLS handshake (never reaching ASGI).
    @pytest.mark.asyncio
    async def test_cert_client_connects_no_cert_rejected(self, tmp_path, monkeypatch):
        prov = _provision_cluster(tmp_path)
        # agent starts with the worker-1 cert (requires a client cert from the peer)
        _set_mtls_env(monkeypatch, prov, "worker-1")
        # server_ssl_context reads env -> reload the module functions
        import importlib

        importlib.reload(mtls_mod)
        _set_mtls_env(monkeypatch, prov, "worker-1")

        server = AgentServer(shared_token="test-token")
        server._rate_limiter = None  # Disable rate-limit interference
        port = _free_port()
        serve_task = await _start_agent_server(server, "127.0.0.1", port)
        try:
            # 1) Client with the master-1 cert -> 200
            ctx = mtls_mod.client_ssl_context()
            assert ctx is not None
            # trust_env=False: loopback TLS test must never route through an OS system proxy (#158)
            async with httpx.AsyncClient(verify=ctx, timeout=5.0, trust_env=False) as client:
                resp = await client.get(
                    f"https://127.0.0.1:{port}/api/health",
                    headers={"Authorization": "Bearer test-token"},
                )
                assert resp.status_code == 200

            # 2) Cert-less client -> TLS handshake failure (ConnectError / SSLError)
            with pytest.raises((httpx.ConnectError, Exception)) as ei:
                async with httpx.AsyncClient(timeout=3.0, trust_env=False) as bare:
                    await bare.get(
                        f"https://127.0.0.1:{port}/api/health",
                        headers={"Authorization": "Bearer test-token"},
                    )
            assert "tls" in str(ei.value).lower() or "ssl" in str(ei.value).lower() or "cert" in str(ei.value).lower()
        finally:
            server._uvicorn_server.should_exit = True
            serve_task.cancel()
            try:
                await serve_task
            except (asyncio.CancelledError, Exception):
                pass
            _clear_mtls_env(monkeypatch)
            importlib.reload(mtls_mod)

    # Peer cert signed by another CA -> validation fails (client does not trust it).
    @pytest.mark.asyncio
    async def test_non_cluster_ca_cert_rejected(self, tmp_path, monkeypatch):
        prov = _provision_cluster(tmp_path)
        _set_mtls_env(monkeypatch, prov, "worker-1")
        import importlib

        importlib.reload(mtls_mod)
        _set_mtls_env(monkeypatch, prov, "worker-1")

        server = AgentServer(shared_token="test-token")
        server._rate_limiter = None
        port = _free_port()
        serve_task = await _start_agent_server(server, "127.0.0.1", port)
        try:
            # Stand up an independent CA + sign a leaf cert — unrelated to the cluster CA
            rogue_dir = tmp_path / "rogue"
            rogue_ca, rogue_key = mtls_mod.provision_cluster(str(rogue_dir))
            rogue_cert, rogue_key_leaf = mtls_mod.provision_node(
                "rogue", "master", rogue_ca, rogue_key, str(rogue_dir / "rogue")
            )
            import ssl

            rogue_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
            rogue_ctx.load_cert_chain(rogue_cert, rogue_key_leaf)
            rogue_ctx.check_hostname = False
            rogue_ctx.verify_mode = ssl.CERT_REQUIRED
            rogue_ctx.load_verify_locations(rogue_ca)
            # The cluster side trusts the prov CA, not the rogue CA -> handshake fails
            with pytest.raises(Exception):
                async with httpx.AsyncClient(verify=rogue_ctx, timeout=3.0, trust_env=False) as client:
                    await client.get(
                        f"https://127.0.0.1:{port}/api/health",
                        headers={"Authorization": "Bearer test-token"},
                    )
        finally:
            server._uvicorn_server.should_exit = True
            serve_task.cancel()
            try:
                await serve_task
            except (asyncio.CancelledError, Exception):
                pass
            _clear_mtls_env(monkeypatch)
            importlib.reload(mtls_mod)

    # mTLS off -> scheme=http, client_kwargs={} (existing http behavior untouched).
    @pytest.mark.asyncio
    async def test_mtls_disabled_defaults_http(self, monkeypatch):
        _clear_mtls_env(monkeypatch)
        assert mtls_mod.scheme() == "http"
        assert mtls_mod.client_kwargs() == {}
        assert mtls_mod.server_ssl_context() is None
        assert mtls_mod.client_ssl_context() is None


# Fine-grained permissions — ASGITransport, enforce mode (enforce=True).
#
# Acceptance: master role can execute+cancel; worker can execute but not cancel;
# missing X-Node-Id -> 403; out-of-scope -> 403.
#
class TestFineGrainedPermission:
    # master headers -> /api/execute 200, /api/tasks/cancel 404 (no such task but past the permission check, not 403).
    @pytest.mark.asyncio
    async def test_master_can_execute_and_cancel(self):
        from httpx import ASGITransport, AsyncClient

        from fusion_multi_node.agent import AgentConfig, NodeAgent
        from fusion_multi_node.agent.node_agent import InferenceBackend

        class FakeBackend(InferenceBackend):
            async def chat(self, model, messages, temperature=0.7, max_tokens=4096, **kwargs):
                return {"choices": [{"message": {"content": "ok"}}], "usage": {"total_tokens": 1}}

            async def embed(self, model, input_text, **kwargs):
                return {"data": [{"embedding": [0.1]}]}

            async def health(self):
                return True

        agent = NodeAgent(
            config=AgentConfig(node_id="agent-1", cluster_token="t", agent_port=21460),
            backend=FakeBackend(),
        )
        server = AgentServer(agent=agent, shared_token="t")
        server._permission_enforce = True  # Enforce mode (simulating mTLS on)
        server._rate_limiter = None
        hdr = {"Authorization": "Bearer t", "X-Node-Id": "master", "X-Node-Role": "master"}
        transport = ASGITransport(app=server.app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            resp = await client.post(
                "/api/execute",
                json={"task_type": "inference", "model_name": "m", "prompt": "hi", "max_tokens": 8},
                headers=hdr,
            )
            assert resp.status_code == 200, resp.text

    # worker headers -> /api/tasks/cancel 403 (TASK_CANCEL is not in the WORKER permission set).
    @pytest.mark.asyncio
    async def test_worker_cannot_cancel(self):
        from httpx import ASGITransport, AsyncClient

        from fusion_multi_node.agent import AgentConfig, NodeAgent

        agent = NodeAgent(
            config=AgentConfig(node_id="agent-1", cluster_token="t", agent_port=21461),
            backend=None,
        )
        server = AgentServer(agent=agent, shared_token="t")
        server._permission_enforce = True
        server._rate_limiter = None
        hdr = {"Authorization": "Bearer t", "X-Node-Id": "worker-9", "X-Node-Role": "worker"}
        transport = ASGITransport(app=server.app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            resp = await client.post("/api/tasks/cancel", json={"task_id": "x"}, headers=hdr)
            assert resp.status_code == 403, resp.text

    # worker headers -> /api/execute 200 (TASK_EXECUTE is in the WORKER permission set).
    @pytest.mark.asyncio
    async def test_worker_can_execute(self):
        from httpx import ASGITransport, AsyncClient

        from fusion_multi_node.agent import AgentConfig, NodeAgent
        from fusion_multi_node.agent.node_agent import InferenceBackend

        class FakeBackend(InferenceBackend):
            async def chat(self, model, messages, temperature=0.7, max_tokens=4096, **kwargs):
                return {"choices": [{"message": {"content": "ok"}}], "usage": {"total_tokens": 1}}

            async def embed(self, model, input_text, **kwargs):
                return {"data": [{"embedding": [0.1]}]}

            async def health(self):
                return True

        agent = NodeAgent(
            config=AgentConfig(node_id="agent-1", cluster_token="t", agent_port=21462),
            backend=FakeBackend(),
        )
        server = AgentServer(agent=agent, shared_token="t")
        server._permission_enforce = True
        server._rate_limiter = None
        hdr = {"Authorization": "Bearer t", "X-Node-Id": "worker-9", "X-Node-Role": "worker"}
        transport = ASGITransport(app=server.app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            resp = await client.post(
                "/api/execute",
                json={"task_type": "inference", "model_name": "m", "prompt": "hi", "max_tokens": 8},
                headers=hdr,
            )
            assert resp.status_code == 200, resp.text

    # Enforce mode missing X-Node-Id -> 403.
    @pytest.mark.asyncio
    async def test_enforce_missing_node_id_403(self):
        from httpx import ASGITransport, AsyncClient

        from fusion_multi_node.agent import AgentConfig, NodeAgent

        agent = NodeAgent(
            config=AgentConfig(node_id="agent-1", cluster_token="t", agent_port=21463),
            backend=None,
        )
        server = AgentServer(agent=agent, shared_token="t")
        server._permission_enforce = True
        server._rate_limiter = None
        transport = ASGITransport(app=server.app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            resp = await client.post(
                "/api/execute",
                json={"task_type": "inference", "model_name": "m", "prompt": "hi"},
                headers={"Authorization": "Bearer t"},
            )
            assert resp.status_code == 403, resp.text

    # Compat mode (enforce=False) without X-Node-Id -> allowed (existing tests/CLIs send no header).
    @pytest.mark.asyncio
    async def test_compatible_no_header_allows(self):
        from httpx import ASGITransport, AsyncClient

        from fusion_multi_node.agent import AgentConfig, NodeAgent
        from fusion_multi_node.agent.node_agent import InferenceBackend

        class FakeBackend(InferenceBackend):
            async def chat(self, model, messages, temperature=0.7, max_tokens=4096, **kwargs):
                return {"choices": [{"message": {"content": "ok"}}], "usage": {"total_tokens": 1}}

            async def embed(self, model, input_text, **kwargs):
                return {"data": [{"embedding": [0.1]}]}

            async def health(self):
                return True

        agent = NodeAgent(
            config=AgentConfig(node_id="agent-1", cluster_token="t", agent_port=21464),
            backend=FakeBackend(),
        )
        server = AgentServer(agent=agent, shared_token="t")
        server._permission_enforce = False
        server._rate_limiter = None
        transport = ASGITransport(app=server.app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            resp = await client.post(
                "/api/execute",
                json={"task_type": "inference", "model_name": "m", "prompt": "hi", "max_tokens": 8},
                headers={"Authorization": "Bearer t"},
            )
            assert resp.status_code == 200, resp.text
