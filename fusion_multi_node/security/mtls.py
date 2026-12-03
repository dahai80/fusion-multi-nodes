# Cluster mTLS — private CA + node leaf certs, mutual TLS auth for in-cluster HTTP.
#
# Env switches (default off, so existing http + ASGITransport tests keep working):
# FUSION_MTLS_ENABLED=1            enable mTLS (server requires client certs, client presents a cert)
# FUSION_MTLS_CA_CERT=<path>       cluster CA cert PEM (all nodes share the same CA)
# FUSION_MTLS_NODE_CERT=<path>     this node's leaf cert PEM
# FUSION_MTLS_NODE_KEY=<path>      this node's leaf private key PEM
# FUSION_MTLS_NODE_ID=<id>         this node's id (written into the cert CN)
# FUSION_MTLS_NODE_ROLE=<role>     this node's role master|worker (written into the cert O)
#
# Design:
# - Private CA self-signed (provision_cluster generates ca.crt/ca.key once).
# - Each node's leaf cert is issued by the CA, CN=node_id, O=role.
# - server ssl_context: loads this node's leaf cert, verify_mode=CERT_REQUIRED, trusts the CA →
# TLS handshake fails for clients without a cert (rejected at the uvicorn layer, never reaches ASGI).
# - client ssl_context: loads this node's leaf cert, validates the peer chain up to the CA.
# - Role binding: uvicorn does not expose the peer cert in the ASGI scope (only client host:port),
# so runtime role validation goes through the X-Node-Id header + PermissionManager registered roles, not a direct cert
# O read.
# The transport layer still only admits CA-signed nodes (non-cluster nodes cannot connect).

from __future__ import annotations

import ipaddress
import logging
import os
import ssl
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

_DEFAULT_DIR = Path.home() / ".fusion" / "multi-node" / "tls"
# v0.14.0 item 4: no more import-time one-shot cache — read env lazily so configure_from_config can flip the default at
# runtime.
# The old import-time _ENABLED cache made config enabled=True a no-op (silent security gap, Rule 12).
_TRUTHY = ("1", "true", "yes")


# Whether mTLS is enabled — reads env FUSION_MTLS_ENABLED lazily (the config bridge writes env via
# configure_from_config).
def is_enabled() -> bool:
    return os.environ.get("FUSION_MTLS_ENABLED", "").lower() in _TRUTHY


# v0.14.0 item 4: config section → env bridge. Called at CLI/server startup (after config load, before uvicorn).
#
# Writes the security.mtls config section back to env (env wins: already-set non-empty env is not
# overwritten, keeping legacy env-only deployments intact).
# After writing, is_enabled() reflects it immediately (lazy, no import-time cache issue). fail-closed unchanged:
# enabled=True
# but incomplete cert paths → server_ssl_kwargs/client_kwargs raise (no plaintext fallback).
#
def configure_from_config(cfg: Any) -> None:
    mtls = cfg.get_mtls_config() if hasattr(cfg, "get_mtls_config") else {}
    if not mtls:
        return
    if mtls.get("enabled"):
        # Write only when env is unset (env wins, never overrides explicit env deployments).
        if not os.environ.get("FUSION_MTLS_ENABLED"):
            os.environ["FUSION_MTLS_ENABLED"] = "1"
    # Cert paths: write back when config is non-empty and env is unset (env wins).
    for cfg_key, env_name in (
        ("ca_cert", "FUSION_MTLS_CA_CERT"),
        ("node_cert", "FUSION_MTLS_NODE_CERT"),
        ("node_key", "FUSION_MTLS_NODE_KEY"),
        ("node_id", "FUSION_MTLS_NODE_ID"),
        ("node_role", "FUSION_MTLS_NODE_ROLE"),
    ):
        val = mtls.get(cfg_key, "")
        if val and not os.environ.get(env_name):
            os.environ[env_name] = str(val)
    logger.info(f"mTLS config 桥已应用: enabled={is_enabled()}")


def _env_path(name: str) -> str | None:
    v = os.environ.get(name)
    return v if v else None


# Whether all three cert paths are present when mTLS is enabled (CA + this node's cert + key).
#
# GAP-2 fix (re-audit 2026-08-26): the old implementation silently fell back to plaintext when certs were
# incomplete (fail-open), leaving default deployments with zero node identity verification. Now fail-closed —
# enabled but incomplete certs raise immediately, no plaintext fallback.
#
def certs_available() -> bool:
    if not is_enabled():
        return True
    ca = _env_path("FUSION_MTLS_CA_CERT")
    cert = _env_path("FUSION_MTLS_NODE_CERT")
    key = _env_path("FUSION_MTLS_NODE_KEY")
    return bool(ca and cert and key)


# Returns cert paths when mTLS is enabled; raises if incomplete (fail-closed, no plaintext fallback).
def _require_certs() -> tuple[str, str, str]:
    ca = _env_path("FUSION_MTLS_CA_CERT")
    cert = _env_path("FUSION_MTLS_NODE_CERT")
    key = _env_path("FUSION_MTLS_NODE_KEY")
    if not (ca and cert and key):
        raise RuntimeError(
            "mTLS 已开启 (FUSION_MTLS_ENABLED=1) 但证书路径不全 "
            "(FUSION_MTLS_CA_CERT/NODE_CERT/NODE_KEY); fail-closed 拒绝回退明文。"
            " 设全三路径或关闭 FUSION_MTLS_ENABLED。"
        )
    return ca, cert, key


def _build_ssl_context(verify_ca: str | None, cert: str | None, key: str | None) -> ssl.SSLContext:
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER if verify_ca else ssl.PROTOCOL_TLS_CLIENT)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    ctx.set_ciphers("ECDHE+AESGCM:ECDHE+CHACHA20")
    if cert and key:
        ctx.load_cert_chain(cert, key)
    return ctx


def server_ssl_context() -> ssl.SSLContext | None:
    if not is_enabled():
        return None
    ca, cert, key = _require_certs()
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    ctx.set_ciphers("ECDHE+AESGCM:ECDHE+CHACHA20")
    ctx.load_cert_chain(cert, key)
    ctx.load_verify_locations(ca)
    ctx.verify_mode = ssl.CERT_REQUIRED
    logger.info(f"mTLS server 上下文就绪: 要求客户端证书, CA={ca}")
    return ctx


def client_ssl_context() -> ssl.SSLContext | None:
    if not is_enabled():
        return None
    ca, cert, key = _require_certs()
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    ctx.set_ciphers("ECDHE+AESGCM:ECDHE+CHACHA20")
    ctx.load_cert_chain(cert, key)
    ctx.load_verify_locations(ca)
    # P2-1 (audit §3.4): leaf certs now carry SANs (provision_node adds DNSName+IPAddress when ip is given),
    # so hostname verification is enabled — prevents MITM redirecting to non-cluster nodes (the old
    # check_hostname=False gave up peer identity verification).
    ctx.check_hostname = True
    ctx.verify_mode = ssl.CERT_REQUIRED
    logger.info(f"mTLS client 上下文就绪: 带本节点证书, 校验对端 CA={ca} (hostname 校验开)")
    return ctx


# httpx.AsyncClient mTLS kwargs — empty dict when off (callers **unpack it, default behavior unchanged).
#
# httpx verify accepts an ssl.SSLContext: it both validates the peer chain and uses the ctx's loaded
# cert_chain as the client certificate. So a single verify=ctx argument covers mutual auth.
# Enabled but incomplete certs → raise (fail-closed).
#
def client_kwargs() -> dict:
    ctx = client_ssl_context()
    if ctx is None:
        return {}
    return {"verify": ctx}


# uvicorn.Config mTLS kwargs — empty dict when off.
#
# uvicorn.Config does not accept an ssl_context object, so pass individual ssl_* params:
# ssl_certfile/ssl_keyfile (this node's leaf cert), ssl_ca_certs (cluster CA),
# ssl_cert_reqs=CERT_REQUIRED (require client certs). Enabled but incomplete certs → raise (fail-closed).
#
def server_ssl_kwargs() -> dict:
    if not is_enabled():
        return {}
    ca, cert, key = _require_certs()
    return {
        "ssl_certfile": cert,
        "ssl_keyfile": key,
        "ssl_ca_certs": ca,
        "ssl_cert_reqs": ssl.CERT_REQUIRED,
        "ssl_version": ssl.PROTOCOL_TLS_SERVER,
    }


# In-cluster URL scheme — https when mTLS is on, otherwise http.
def scheme() -> str:
    return "https" if is_enabled() else "http"


# ── Certificate provisioning (provision_cluster / provision_node) ──


# Generates the cluster private CA (ca.crt + ca.key). One-time; all nodes share ca.crt.
def provision_cluster(ca_dir: str | None = None) -> tuple[str, str]:
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import rsa
    from cryptography.x509.oid import NameOID

    d = Path(ca_dir) if ca_dir else _DEFAULT_DIR
    d.mkdir(parents=True, exist_ok=True)
    ca_crt = d / "ca.crt"
    ca_key = d / "ca.key"
    if ca_crt.exists() and ca_key.exists():
        logger.info(f"集群 CA 已存在: {ca_crt}")
        return str(ca_crt), str(ca_key)

    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    name = x509.Name(
        [
            x509.NameAttribute(NameOID.COMMON_NAME, "fusion-multi-node-cluster-ca"),
            x509.NameAttribute(NameOID.ORGANIZATION_NAME, "FusionCluster"),
        ]
    )
    now = datetime.now(UTC)
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now)
        .not_valid_after(now + timedelta(days=3650))
        .add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True)
        .sign(key, hashes.SHA256())
    )
    ca_key.write_bytes(
        key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.TraditionalOpenSSL,
            serialization.NoEncryption(),
        )
    )
    ca_crt.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    os.chmod(ca_key, 0o600)
    os.chmod(ca_crt, 0o644)
    logger.info(f"集群私有 CA 已生成: {ca_crt}")
    return str(ca_crt), str(ca_key)


# Issues a node leaf cert from the cluster CA (CN=node_id, O=role). Returns (cert_path, key_path).
#
# P2-1 (audit §3.4): when ip is non-empty the leaf cert gets a SubjectAlternativeName — DNSName(node_id) +
# IPAddress(ip) — so client_ssl_context can enable check_hostname=True (verify peer identity, prevent MITM).
# Old leaf certs had no SAN → check_hostname had to stay off → zero peer identity verification.
# The CA (provision_cluster) needs no SAN.
#
def provision_node(
    node_id: str,
    role: str,
    ca_cert: str,
    ca_key: str,
    out_dir: str | None = None,
    ip: str | None = None,
) -> tuple[str, str]:
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import rsa
    from cryptography.x509.oid import NameOID

    d = Path(out_dir) if out_dir else _DEFAULT_DIR / node_id
    d.mkdir(parents=True, exist_ok=True)
    cert_path = d / "node.crt"
    key_path = d / "node.key"
    if cert_path.exists() and key_path.exists():
        return str(cert_path), str(key_path)

    ca_cert_obj = x509.load_pem_x509_certificate(Path(ca_cert).read_bytes())
    ca_key_obj = serialization.load_pem_private_key(Path(ca_key).read_bytes(), password=None)
    ca_name = ca_cert_obj.subject

    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    subject = x509.Name(
        [
            x509.NameAttribute(NameOID.COMMON_NAME, node_id),
            x509.NameAttribute(NameOID.ORGANIZATION_NAME, role),
        ]
    )
    # P2-1: SAN extension — DNSName(node_id) + IPAddress(ip) (when ip parses), critical=False.
    san_list = [x509.DNSName(node_id)]
    if ip:
        try:
            san_list.append(x509.IPAddress(ipaddress.ip_address(ip)))
        except ValueError:
            logger.warning(f"provision_node ip={ip!r} 非合法 IP, 仅写 DNSName SAN (无 IP SAN)")
    now = datetime.now(UTC)
    cert = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(ca_name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now)
        .not_valid_after(now + timedelta(days=365))
        .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
        .add_extension(x509.SubjectAlternativeName(san_list), critical=False)
        .sign(ca_key_obj, hashes.SHA256())
    )
    key_path.write_bytes(
        key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.TraditionalOpenSSL,
            serialization.NoEncryption(),
        )
    )
    cert_path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    os.chmod(key_path, 0o600)
    os.chmod(cert_path, 0o644)
    logger.info(f"节点叶证书已签发: node_id={node_id} role={role} ip={ip} SAN={len(san_list)} → {cert_path}")
    return str(cert_path), str(key_path)
