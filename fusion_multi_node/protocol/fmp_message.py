# FMP three-layer protocol message definitions + AES-GCM encryption.
#
# Three-layer structure:
# - LinkLayer: link layer (routing, hop_count, source/target)
# - BusinessLayer: business layer (payload type, serialized data)
# - ControlLayer: control layer (heartbeat, ACK, flow control)
#
# Encryption:
# - AES-GCM full-message encryption
# - Supports pre-shared key mode

from __future__ import annotations

import base64
import json
import logging
import os
import struct
import time
import uuid
from dataclasses import dataclass, field
from enum import Enum
from typing import Any

logger = logging.getLogger(__name__)

FMP_MAGIC = b"\x46\x4d\x50\x01"
FMP_HEADER_SIZE = 12
MAX_HOP_COUNT = 3
MAX_ROUNDS = 10
FMP_VERSION = 1
FMP_MAX_PAYLOAD_SIZE = 16 * 1024 * 1024


class PayloadType(Enum):
    HEARTBEAT = "heartbeat"
    REGISTER = "register"
    TASK_ASSIGN = "task_assign"
    TASK_RESULT = "task_result"
    KV_TRANSFER = "kv_transfer"
    KV_LOOKUP = "kv_lookup"
    FAULT_REPORT = "fault_report"
    CHAT_COMPLETION = "chat_completion"
    EMBEDDING = "embedding"
    CONTROL = "control"
    ACK = "ack"
    NACK = "nack"
    SHARD_SYNC = "shard_sync"
    SHARD_ACK = "shard_ack"
    KV_GET = "kv_get"
    KV_GET_RESP = "kv_get_resp"
    KV_PUT = "kv_put"
    KV_PUT_ACK = "kv_put_ack"


class ControlType(Enum):
    HEARTBEAT = "heartbeat"
    ACK = "ack"
    NACK = "nack"
    FLOW_CONTROL = "flow_control"
    DISCONNECT = "disconnect"


# Link layer — routing and hop-count control.
@dataclass
class FMPLinkLayer:
    source_id: str
    target_id: str
    hop_count: int = 0
    max_hops: int = MAX_HOP_COUNT
    trace: list = field(default_factory=list)

    def can_forward(self) -> bool:
        return self.hop_count < self.max_hops

    def forward(self, next_node: str) -> None:
        if not self.can_forward():
            raise ValueError(f"hop_count={self.hop_count} 已达上限 {self.max_hops}")
        self.hop_count += 1
        self.trace.append(next_node)

    def to_dict(self) -> dict[str, Any]:
        return {
            "source_id": self.source_id,
            "target_id": self.target_id,
            "hop_count": self.hop_count,
            "max_hops": self.max_hops,
            "trace": self.trace,
        }

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> FMPLinkLayer:
        return cls(
            source_id=d["source_id"],
            target_id=d["target_id"],
            hop_count=d.get("hop_count", 0),
            max_hops=d.get("max_hops", MAX_HOP_COUNT),
            trace=d.get("trace", []),
        )


# Business layer — payload type and serialized data.
@dataclass
class FMPBusinessLayer:
    payload_type: PayloadType
    payload: bytes
    round_id: str = ""
    round_number: int = 0
    max_rounds: int = MAX_ROUNDS

    def can_next_round(self) -> bool:
        return self.round_number < self.max_rounds

    def next_round(self) -> None:
        if not self.can_next_round():
            raise ValueError(f"round_number={self.round_number} 已达上限 {self.max_rounds}")
        self.round_number += 1

    def payload_as_json(self) -> Any:
        return json.loads(self.payload.decode("utf-8"))

    @classmethod
    def from_json_payload(cls, payload_type: PayloadType, data: Any, **kwargs) -> FMPBusinessLayer:
        return cls(
            payload_type=payload_type,
            payload=json.dumps(data).encode("utf-8"),
            **kwargs,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "payload_type": self.payload_type.value,
            "payload": base64.b64encode(self.payload).decode("ascii"),
            "round_id": self.round_id,
            "round_number": self.round_number,
            "max_rounds": self.max_rounds,
        }

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> FMPBusinessLayer:
        raw = d["payload"]
        if isinstance(raw, str):
            payload = base64.b64decode(raw)
        elif isinstance(raw, (bytes, bytearray)):
            payload = bytes(raw)
        else:
            payload = bytes(raw)
        return cls(
            payload_type=PayloadType(d["payload_type"]),
            payload=payload,
            round_id=d.get("round_id", ""),
            round_number=d.get("round_number", 0),
            max_rounds=d.get("max_rounds", MAX_ROUNDS),
        )


# Control layer — heartbeat, ACK, flow control.
@dataclass
class FMPControlLayer:
    control_type: ControlType
    sequence: int = 0
    timestamp: float = 0.0
    ack_seq: int = 0
    flow_window: int = 64

    def to_dict(self) -> dict[str, Any]:
        return {
            "control_type": self.control_type.value,
            "sequence": self.sequence,
            "timestamp": self.timestamp,
            "ack_seq": self.ack_seq,
            "flow_window": self.flow_window,
        }

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> FMPControlLayer:
        return cls(
            control_type=ControlType(d["control_type"]),
            sequence=d.get("sequence", 0),
            timestamp=d.get("timestamp", 0.0),
            ack_seq=d.get("ack_seq", 0),
            flow_window=d.get("flow_window", 64),
        )


# Complete FMP message — three-layer envelope.
@dataclass
class FMPMessage:
    message_id: str
    link: FMPLinkLayer
    business: FMPBusinessLayer
    control: FMPControlLayer
    encrypted: bool = False

    @classmethod
    def create(
        cls,
        source_id: str,
        target_id: str,
        payload_type: PayloadType,
        payload: Any,
        control_type: ControlType = ControlType.HEARTBEAT,
        round_id: str = "",
    ) -> FMPMessage:
        msg_id = f"fmp_{uuid.uuid4().hex[:12]}"
        link = FMPLinkLayer(source_id=source_id, target_id=target_id)
        raw = payload if isinstance(payload, bytes) else json.dumps(payload).encode("utf-8")
        business = FMPBusinessLayer(
            payload_type=payload_type,
            payload=raw,
            round_id=round_id or msg_id,
        )
        control = FMPControlLayer(
            control_type=control_type,
            sequence=uuid.uuid4().int >> 96,
            timestamp=time.time(),
        )
        return cls(message_id=msg_id, link=link, business=business, control=control)

    def to_dict(self) -> dict[str, Any]:
        return {
            "message_id": self.message_id,
            "link": self.link.to_dict(),
            "business": self.business.to_dict(),
            "control": self.control.to_dict(),
            "encrypted": self.encrypted,
        }

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> FMPMessage:
        return cls(
            message_id=d["message_id"],
            link=FMPLinkLayer.from_dict(d["link"]),
            business=FMPBusinessLayer.from_dict(d["business"]),
            control=FMPControlLayer.from_dict(d["control"]),
            encrypted=d.get("encrypted", False),
        )

    # Serialize to binary frame: [MAGIC][VERSION][FLAGS][PAYLOAD_LEN][RESERVED][PAYLOAD]
    #
    # FLAGS: bit0=encrypted, bit1=msgpack(1)/json(0)
    #
    def serialize(self, use_msgpack: bool = False) -> bytes:
        payload_dict = self.to_dict()
        flags = 0x01 if self.encrypted else 0x00

        if use_msgpack:
            try:
                import msgpack

                payload_bytes = msgpack.packb(payload_dict, use_bin_type=True)
                flags |= 0x02
            except ImportError:
                logger.debug("msgpack 未安装，回退 JSON 序列化")
                payload_bytes = json.dumps(payload_dict).encode("utf-8")
        else:
            payload_bytes = json.dumps(payload_dict).encode("utf-8")

        header = struct.pack(
            "!4sBBIH",
            FMP_MAGIC,
            FMP_VERSION,
            flags,
            len(payload_bytes),
            0,
        )
        return header + payload_bytes

    # Deserialize from binary frame.
    @classmethod
    def deserialize(cls, data: bytes) -> FMPMessage:
        if len(data) < FMP_HEADER_SIZE:
            raise ValueError(f"数据过短: {len(data)} < {FMP_HEADER_SIZE}")

        magic, version, flags, payload_len, _ = struct.unpack("!4sBBIH", data[:FMP_HEADER_SIZE])
        if magic != FMP_MAGIC:
            raise ValueError(f"无效 MAGIC: {magic}")
        if version != FMP_VERSION:
            raise ValueError(f"版本不匹配: {version}")
        if payload_len > FMP_MAX_PAYLOAD_SIZE:
            raise ValueError(f"payload 超限: {payload_len} > {FMP_MAX_PAYLOAD_SIZE}")

        expected_total = FMP_HEADER_SIZE + payload_len
        if len(data) < expected_total:
            raise ValueError(f"数据不足: 声明 {payload_len} 字节, 实际 {len(data) - FMP_HEADER_SIZE} 字节")
        if len(data) > expected_total:
            logger.warning(f"帧含尾部数据: {len(data) - expected_total} 字节将被忽略")

        payload_bytes = data[FMP_HEADER_SIZE:expected_total]
        is_msgpack = bool(flags & 0x02)

        if is_msgpack:
            try:
                import msgpack

                d = msgpack.unpackb(payload_bytes, raw=False)
            except ImportError:
                raise ValueError("收到 msgpack 帧，但 msgpack 未安装")
        else:
            d = json.loads(payload_bytes.decode("utf-8"))

        d["encrypted"] = bool(flags & 0x01)
        return cls.from_dict(d)


@dataclass
class KVCacheSyncMessage:
    cache_id: str
    model_name: str
    source_node_id: str
    size_mb: float
    protocol: str = "fmp"

    def to_dict(self) -> dict[str, Any]:
        return {
            "cache_id": self.cache_id,
            "model_name": self.model_name,
            "source_node_id": self.source_node_id,
            "size_mb": self.size_mb,
            "protocol": self.protocol,
        }

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> KVCacheSyncMessage:
        return cls(
            cache_id=d["cache_id"],
            model_name=d["model_name"],
            source_node_id=d["source_node_id"],
            size_mb=d["size_mb"],
            protocol=d.get("protocol", "fmp"),
        )


# AES-GCM encryptor.
class FMPCrypto:
    def __init__(self, key: bytes | None = None):
        if key and len(key) != 32:
            raise ValueError("AES-256-GCM 需要 32 字节密钥")
        self._key = key
        self._aesgcm = None
        if key:
            try:
                from cryptography.hazmat.primitives.ciphers.aead import AESGCM

                self._aesgcm = AESGCM(key)
            except ImportError:
                pass

    @classmethod
    def generate_key(cls) -> bytes:
        return os.urandom(32)

    def encrypt(self, plaintext: bytes, aad: bytes | None = None) -> bytes:
        if not self._aesgcm:
            raise RuntimeError("FMPCrypto: 加密密钥未设置，拒绝明文传输")
        nonce = os.urandom(12)
        ciphertext = self._aesgcm.encrypt(nonce, plaintext, aad)
        return nonce + ciphertext

    def decrypt(self, data: bytes, aad: bytes | None = None) -> bytes:
        if not self._aesgcm:
            raise RuntimeError("FMPCrypto: 解密密钥未设置，拒绝明文处理")
        nonce = data[:12]
        ciphertext = data[12:]
        return self._aesgcm.decrypt(nonce, ciphertext, aad)

    def encrypt_message(self, msg: FMPMessage) -> FMPMessage:
        raw_payload = msg.business.payload
        aad = f"{msg.link.source_id}:{msg.link.target_id}".encode()
        encrypted_payload = self.encrypt(raw_payload, aad=aad)
        encrypted_business = FMPBusinessLayer(
            payload_type=msg.business.payload_type,
            payload=encrypted_payload,
            round_id=msg.business.round_id,
            round_number=msg.business.round_number,
            max_rounds=msg.business.max_rounds,
        )
        return FMPMessage(
            message_id=msg.message_id,
            link=msg.link,
            business=encrypted_business,
            control=msg.control,
            encrypted=True,
        )

    def decrypt_message(self, msg: FMPMessage) -> FMPMessage:
        if not msg.encrypted:
            return msg
        encrypted_payload = msg.business.payload
        aad = f"{msg.link.source_id}:{msg.link.target_id}".encode()
        decrypted_payload = self.decrypt(encrypted_payload, aad=aad)
        msg.business.payload = decrypted_payload
        msg.encrypted = False
        return msg
