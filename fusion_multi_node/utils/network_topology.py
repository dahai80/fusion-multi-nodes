# Network Topology — Thunderbolt RDMA network topology detection and link optimization.
#
# Automatically detects the network connection types between Macs:
# - Thunderbolt 5 (40Gbps+) / Thunderbolt 4 (20Gbps) / Thunderbolt 3 (10Gbps)
# - Ethernet 10GbE / 1GbE / 100Mbps
# - Prefers high-speed links for tensor data transfer

from __future__ import annotations

import asyncio
import logging
import subprocess
import time
from dataclasses import dataclass, field
from enum import Enum

logger = logging.getLogger(__name__)


# Network link types.
class LinkType(Enum):
    THUNDERBOLT_5 = "thunderbolt_5"  # 40Gbps+
    THUNDERBOLT_4 = "thunderbolt_4"  # 20Gbps
    THUNDERBOLT_3 = "thunderbolt_3"  # 10Gbps
    ETHERNET_10G = "ethernet_10g"  # 10Gbps
    ETHERNET_1G = "ethernet_1g"  # 1Gbps
    ETHERNET_100M = "ethernet_100m"  # 100Mbps
    WIFI_6E = "wifi_6e"  # WiFi 6E
    WIFI_6 = "wifi_6"  # WiFi 6
    UNKNOWN = "unknown"  # unknown


# Link info.
@dataclass
class LinkInfo:
    type: LinkType
    bandwidth_mbps: float
    latency_ms: float
    interface: str
    is_rdma: bool = False
    is_active: bool = False
    priority: int = 0


# Network path — the best link between two nodes.
@dataclass
class NetworkPath:
    source: str
    target: str
    links: list[LinkInfo] = field(default_factory=list)
    primary_link: LinkInfo | None = None
    aggregated_bandwidth_mbps: float = 0.0
    avg_latency_ms: float = 0.0


# Network topology detector — discovers inter-node links and picks the best path.
class NetworkTopologyDetector:
    def __init__(self):
        self._interfaces: dict[str, LinkInfo] = {}
        self._paths: dict[tuple[str, str], NetworkPath] = {}
        self._detected = False

    # Detect all local network interfaces.
    async def detect(self) -> dict[str, LinkInfo]:
        self._interfaces.clear()

        # Detect Thunderbolt bridge interfaces
        await self._detect_thunderbolt()
        # Detect Ethernet interfaces
        await self._detect_ethernet()
        # Detect WiFi interfaces
        await self._detect_wifi()
        # Loopback
        self._detect_loopback()

        self._detected = True
        logger.info(f"网络拓扑检测完成: {len(self._interfaces)} 个接口")
        for name, link in self._interfaces.items():
            logger.debug(f"  {name}: {link.type.value} ({link.bandwidth_mbps}Mbps, {link.latency_ms}ms)")

        return self._interfaces

    # Detect Thunderbolt bridge interfaces.
    async def _detect_thunderbolt(self) -> None:
        try:
            # P1-10: subprocess sync blocking (up to 10s) — moved off the event loop via to_thread (audit §4.5).
            result = await asyncio.to_thread(
                subprocess.run,
                ["system_profiler", "SPThunderboltDataType"],
                capture_output=True,
                text=True,
                timeout=10,
            )
            output = result.stdout

            # Parse Thunderbolt info
            has_thunderbolt = "Thunderbolt" in output
            if not has_thunderbolt:
                return

            # Detect Thunderbolt bridge interfaces
            iface_result = await asyncio.to_thread(
                subprocess.run,
                ["ifconfig", "-l"],
                capture_output=True,
                text=True,
                timeout=2,
            )
            interfaces = iface_result.stdout.strip().split()

            for iface in interfaces:
                if "bridge" in iface.lower() or "thunderbolt" in iface.lower() or "fw" in iface.lower():
                    speed = await self._measure_interface_speed(iface)
                    latency = await self._measure_latency(iface)
                    link_type = self._classify_thunderbolt(speed)
                    self._interfaces[iface] = LinkInfo(
                        type=link_type,
                        bandwidth_mbps=speed,
                        latency_ms=latency,
                        interface=iface,
                        is_rdma=True,
                        is_active=True,
                        priority=self._get_priority(link_type),
                    )

        except Exception as e:
            logger.debug(f"Thunderbolt 检测失败: {e}")

    # Detect Ethernet interfaces.
    async def _detect_ethernet(self) -> None:
        try:
            result = await asyncio.to_thread(
                subprocess.run,
                ["ifconfig", "-l"],
                capture_output=True,
                text=True,
                timeout=2,
            )
            interfaces = result.stdout.strip().split()

            for iface in interfaces:
                if iface.startswith("en") and iface not in self._interfaces:
                    # Check whether it is Ethernet (not WiFi)
                    iface_type = await self._get_interface_type(iface)
                    if iface_type in ("Ethernet", "USB Ethernet"):
                        speed = await self._measure_interface_speed(iface)
                        latency = await self._measure_latency(iface)
                        link_type = self._classify_ethernet(speed)
                        self._interfaces[iface] = LinkInfo(
                            type=link_type,
                            bandwidth_mbps=speed,
                            latency_ms=latency,
                            interface=iface,
                            is_rdma=False,
                            is_active=True,
                            priority=self._get_priority(link_type),
                        )

        except Exception as e:
            logger.debug(f"以太网检测失败: {e}")

    # Detect WiFi interfaces.
    async def _detect_wifi(self) -> None:
        try:
            # P1-10: subprocess sync blocking (up to 3s) — moved off the event loop via to_thread (audit §4.5).
            result = await asyncio.to_thread(
                subprocess.run,
                [
                    "/System/Library/PrivateFrameworks/Apple80211.framework/Versions/Current/Resources/airport",
                    "-I",
                ],
                capture_output=True,
                text=True,
                timeout=3,
            )
            output = result.stdout
            if "en0" in output or "en1" in output:
                for iface in ["en0", "en1"]:
                    if iface not in self._interfaces:
                        speed = await self._measure_interface_speed(iface)
                        latency = await self._measure_latency(iface)
                        link_type = self._classify_wifi(speed)
                        if speed > 0:
                            self._interfaces[iface] = LinkInfo(
                                type=link_type,
                                bandwidth_mbps=speed,
                                latency_ms=latency,
                                interface=iface,
                                is_rdma=False,
                                is_active=True,
                                priority=self._get_priority(link_type),
                            )
        except Exception as e:
            logger.debug(f"WiFi 检测失败: {e}")

    # Loopback interface.
    def _detect_loopback(self) -> None:
        self._interfaces["lo0"] = LinkInfo(
            type=LinkType.THUNDERBOLT_5,  # treated as the fastest
            bandwidth_mbps=40000,
            latency_ms=0.01,
            interface="lo0",
            is_rdma=False,
            is_active=True,
            priority=0,
        )

    # Get the interface type.
    async def _get_interface_type(self, iface: str) -> str:
        try:
            # P1-10: subprocess sync blocking (up to 5s) — moved off the event loop via to_thread (audit §4.5).
            result = await asyncio.to_thread(
                subprocess.run,
                ["system_profiler", "SPNetworkDataType"],
                capture_output=True,
                text=True,
                timeout=5,
            )
            # Simple parsing
            if "Thunderbolt" in result.stdout:
                return "Thunderbolt"
            if "USB 10/100/1000 LAN" in result.stdout or "Ethernet" in result.stdout:
                return "Ethernet"
        except Exception:
            pass
        return "Unknown"

    def _classify_thunderbolt(self, speed_mbps: float) -> LinkType:
        if speed_mbps >= 40000:
            return LinkType.THUNDERBOLT_5
        elif speed_mbps >= 20000:
            return LinkType.THUNDERBOLT_4
        elif speed_mbps >= 10000:
            return LinkType.THUNDERBOLT_3
        return LinkType.THUNDERBOLT_3

    def _classify_ethernet(self, speed_mbps: float) -> LinkType:
        if speed_mbps >= 10000:
            return LinkType.ETHERNET_10G
        elif speed_mbps >= 1000:
            return LinkType.ETHERNET_1G
        return LinkType.ETHERNET_100M

    def _classify_wifi(self, speed_mbps: float) -> LinkType:
        if speed_mbps >= 2400:
            return LinkType.WIFI_6E
        elif speed_mbps >= 1200:
            return LinkType.WIFI_6
        return LinkType.UNKNOWN

    # Get link priority (lower is higher priority).
    def _get_priority(self, link_type: LinkType) -> int:
        priorities = {
            LinkType.THUNDERBOLT_5: 0,
            LinkType.THUNDERBOLT_4: 1,
            LinkType.THUNDERBOLT_3: 2,
            LinkType.ETHERNET_10G: 3,
            LinkType.ETHERNET_1G: 4,
            LinkType.ETHERNET_100M: 5,
            LinkType.WIFI_6E: 6,
            LinkType.WIFI_6: 7,
            LinkType.UNKNOWN: 10,
        }
        return priorities.get(link_type, 10)

    # Measure interface speed (Mbps).
    async def _measure_interface_speed(self, iface: str) -> float:
        try:
            # P1-10: subprocess sync blocking (up to 2s) — moved off the event loop via to_thread (audit §4.5).
            result = await asyncio.to_thread(
                subprocess.run,
                ["ifconfig", iface],
                capture_output=True,
                text=True,
                timeout=2,
            )
            for line in result.stdout.split("\n"):
                if "media:" in line:
                    if "baseT" in line:
                        # Extract the rate, e.g. "media: autoselect (1000baseT <full-duplex>)"
                        import re

                        m = re.search(r"(\d+)baseT", line)
                        if m:
                            return float(m.group(1))
                    if "thunderbolt" in line.lower() or "40" in line:
                        return 40000.0
        except Exception:
            pass
        return 1000.0  # default 1Gbps

    # Measure interface latency (ms).
    async def _measure_latency(self, iface: str) -> float:
        # Loopback latency is extremely low
        if iface == "lo0":
            return 0.01
        return 0.1  # LAN default 0.1ms

    # Measure latency to a peer node.
    async def measure_peer_latency(self, peer_ip: str, count: int = 3) -> float:
        latencies = []
        for _ in range(count):
            try:
                start = time.time()
                _reader, writer = await asyncio.wait_for(
                    asyncio.open_connection(peer_ip, 11458),
                    timeout=2.0,
                )
                writer.close()
                await writer.wait_closed()
                latencies.append((time.time() - start) * 1000)
            except Exception:
                pass

        if not latencies:
            return 10.0  # default 10ms
        return sum(latencies) / len(latencies)

    # Get the best link.
    def get_best_link(self) -> LinkInfo | None:
        active = [lnk for lnk in self._interfaces.values() if lnk.is_active]
        if not active:
            return None
        return min(active, key=lambda lnk: lnk.priority)

    # Get the primary interface name.
    def get_primary_interface(self) -> str:
        best = self.get_best_link()
        return best.interface if best else "lo0"

    # Get the primary link type.
    def get_link_type(self) -> LinkType:
        best = self.get_best_link()
        return best.type if best else LinkType.UNKNOWN

    # Get the primary link speed (Mbps).
    def get_link_speed(self) -> float:
        best = self.get_best_link()
        return best.bandwidth_mbps if best else 1000.0

    # Check whether a high-speed Thunderbolt link is available.
    def is_thunderbolt_available(self) -> bool:
        return any(
            lnk.type in (LinkType.THUNDERBOLT_5, LinkType.THUNDERBOLT_4, LinkType.THUNDERBOLT_3)
            for lnk in self._interfaces.values()
        )

    # Recommend a compression policy based on the link type.
    def get_recommended_compression(self) -> str:
        link_type = self.get_link_type()
        if link_type in (LinkType.THUNDERBOLT_5, LinkType.THUNDERBOLT_4):
            return "none"
        elif link_type in (LinkType.THUNDERBOLT_3, LinkType.ETHERNET_10G):
            return "light"
        elif link_type == LinkType.ETHERNET_1G:
            return "normal"
        else:
            return "aggressive"
