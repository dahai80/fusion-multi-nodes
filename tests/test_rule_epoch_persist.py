# v0.14.0 item 7 — rule epoch/confirm persistence tests.
#
# Covers:
# - epoch value restored after advance + restart (new ClusterMaster instance).
# - stored confirms restored after restart.
# - corrupt-storage tolerance (missing file → default 0 / bad JSON → default 0, no raise).
# - throttled dirty flag (second high-frequency advance defers, _persist_loop as backstop).
# - HA standby receive_synced_state receives epoch/confirm.

from __future__ import annotations

import json
import time

import pytest

from fusion_multi_node.master import ClusterMaster

TEST_TOKEN = "test-epoch-persist-token"
M_PORT = 11452
AG_PORT = 11458


def _make_master(tmp_path, host="127.0.0.1", port=M_PORT) -> ClusterMaster:
    m = ClusterMaster(host=host, port=port, heartbeat_timeout=60.0)
    m._task_store_path = tmp_path / f"tasks-{port}.json"
    m._election_state_path = tmp_path / f"election-{port}.json"
    m._rule_epoch_path = tmp_path / f"rule_epoch-{port}.json"
    m._dispatch_token = TEST_TOKEN
    return m


class TestRuleEpochPersist:
    @pytest.mark.asyncio
    async def test_advance_persisted_across_restart(self, tmp_path):
        # first instance advances epoch → persisted
        m1 = _make_master(tmp_path)
        epoch = await m1.advance_rule_epoch("rule change A")
        assert epoch == 1
        # immediate persist (gap since last >= throttle, first write is always immediate)
        assert m1._rule_epoch_path.exists()
        data = json.loads(m1._rule_epoch_path.read_text())
        assert data["rule_epoch"] == 1

        # second instance restart → restored
        m2 = _make_master(tmp_path)
        m2._load_rule_epoch_state()
        assert await m2.get_rule_epoch() == 1

    @pytest.mark.asyncio
    async def test_confirm_persisted_across_restart(self, tmp_path):
        m1 = _make_master(tmp_path)
        # advance epoch (confirm depends on epoch) — first write persists immediately
        await m1.advance_rule_epoch("init")
        # reset throttle timestamp before confirm → confirm persists immediately (not throttle-deferred)
        m1._last_epoch_persist_ts = 0.0
        # store confirm — requires a valid MAC (derived via cluster_key)
        from fusion_multi_node.security.cluster_key import canonical_json, derive_confirm_relay_key, mac_payload

        token = m1._get_dispatch_token()
        key = derive_confirm_relay_key(token)
        record = {
            "confirm_id": "c1",
            "node_id": "n1",
            "action": "guard_check",
            "epoch": 1,
            "ts": "2026-08-28T00:00:00Z",
        }
        mac = mac_payload(key, canonical_json(record))
        res = await m1.receive_confirm(
            confirm_id="c1",
            node_id="n1",
            action="guard_check",
            epoch=1,
            ts="2026-08-28T00:00:00Z",
            mac=mac,
        )
        assert res["status"] == "ok"

        # second instance restart → confirm restored
        m2 = _make_master(tmp_path)
        m2._load_rule_epoch_state()
        confirms = await m2.get_confirms()
        assert any(c["confirm_id"] == "c1" and c["node_id"] == "n1" for c in confirms)
        assert await m2.get_rule_epoch() == 1

    @pytest.mark.asyncio
    async def test_missing_file_defaults_zero(self, tmp_path):
        m = _make_master(tmp_path)
        # no file → default 0/empty, no raise
        m._load_rule_epoch_state()
        assert await m.get_rule_epoch() == 0
        assert await m.get_confirms() == []

    @pytest.mark.asyncio
    async def test_corrupt_json_defaults_zero(self, tmp_path):
        m = _make_master(tmp_path)
        m._rule_epoch_path.write_text("{not valid json")
        # bad JSON → default 0/empty, no raise (fault tolerance, Rule 12)
        m._load_rule_epoch_state()
        assert await m.get_rule_epoch() == 0
        assert await m.get_confirms() == []

    @pytest.mark.asyncio
    async def test_throttle_defers_second_write(self, tmp_path):
        m = _make_master(tmp_path)
        # simulate a recent write (last_ts set near now) → advance should throttle-defer (code uses time.time)
        m._last_epoch_persist_ts = time.time()
        await m.advance_rule_epoch("first fast")
        # throttle window: sets dirty flag, does not persist the new value immediately
        assert m._rule_epoch_dirty is True

    @pytest.mark.asyncio
    async def test_persist_loop_flushes_dirty(self, tmp_path):
        m = _make_master(tmp_path)
        m._last_epoch_persist_ts = time.time()
        await m.advance_rule_epoch("deferred")
        assert m._rule_epoch_dirty is True
        # manually trigger the persistence backstop (single _persist_loop round)
        m._rule_epoch_dirty = False
        m._last_epoch_persist_ts = 0.0
        await m._persist_rule_epoch_async()
        assert m._rule_epoch_path.exists()
        data = json.loads(m._rule_epoch_path.read_text())
        assert data["rule_epoch"] == 1

    @pytest.mark.asyncio
    async def test_stop_final_persist(self, tmp_path):
        m = _make_master(tmp_path)
        m._running = True
        await m.advance_rule_epoch("before stop")
        # simulate the final-persist snippet of stop (skip full stop to avoid starting the server)
        await m._persist_rule_epoch_async()
        data = json.loads(m._rule_epoch_path.read_text())
        assert data["rule_epoch"] == 1


class TestRuleEpochHASync:
    @pytest.mark.asyncio
    async def test_standby_receives_epoch_via_sync(self, tmp_path):
        # leader advances epoch
        leader = _make_master(tmp_path, port=11460)
        await leader.advance_rule_epoch("leader rule")
        assert await leader.get_rule_epoch() == 1

        # standby receives state sync payload (containing rule_epoch_state)
        snapshot = leader._build_rule_epoch_snapshot()
        state = {"rule_epoch_state": snapshot, "saved_at": 0.0}
        standby = _make_master(tmp_path, port=11461)
        assert await standby.get_rule_epoch() == 0
        await standby.receive_synced_state(state)
        assert await standby.get_rule_epoch() == 1

    @pytest.mark.asyncio
    async def test_standby_receives_confirms_via_sync(self, tmp_path):
        leader = _make_master(tmp_path, port=11462)
        await leader.advance_rule_epoch("init")
        from fusion_multi_node.security.cluster_key import canonical_json, derive_confirm_relay_key, mac_payload

        key = derive_confirm_relay_key(leader._get_dispatch_token())
        record = {
            "confirm_id": "cx",
            "node_id": "nx",
            "action": "check",
            "epoch": 1,
            "ts": "2026-08-28T00:00:00Z",
        }
        mac = mac_payload(key, canonical_json(record))
        await leader.receive_confirm("cx", "nx", "check", 1, "2026-08-28T00:00:00Z", mac)

        snapshot = leader._build_rule_epoch_snapshot()
        state = {"rule_epoch_state": snapshot, "saved_at": 0.0}
        standby = _make_master(tmp_path, port=11463)
        await standby.receive_synced_state(state)
        confirms = await standby.get_confirms()
        assert any(c["confirm_id"] == "cx" for c in confirms)

    @pytest.mark.asyncio
    async def test_standby_rollback_protection(self, tmp_path):
        # standby already has a higher epoch → syncing a lower epoch does not regress
        standby = _make_master(tmp_path, port=11464)
        await standby.receive_rule_epoch(5, "prior leader")
        state = {"rule_epoch_state": {"rule_epoch": 2, "confirms": {}}, "saved_at": 0.0}
        await standby.receive_synced_state(state)
        assert await standby.get_rule_epoch() == 5
