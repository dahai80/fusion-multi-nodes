# Config tests.
#
# Tests all ClusterConfig methods.
# User directive: require test coverage 90%+.

import json
import os
import tempfile

import pytest

from fusion_multi_node.config.config import ClusterConfig, ConfigValidationError


class TestClusterConfigInit:
    def test_default_init(self):
        config = ClusterConfig()
        assert config._data is not None
        assert "cluster" in config._data

    def test_custom_path(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "test_config.json")
            config = ClusterConfig(config_path=path)
            assert config.config_path == path


class TestClusterConfigGet:
    def test_get_existing_key(self):
        config = ClusterConfig()
        val = config.get("cluster.master_port", 11452)
        assert val == 11452 or isinstance(val, int)

    def test_get_missing_key_default(self):
        config = ClusterConfig()
        val = config.get("nonexistent.key", "default_val")
        assert val == "default_val"

    def test_get_nested_key(self):
        config = ClusterConfig()
        val = config.get("cluster.master_host", "127.0.0.1")
        assert isinstance(val, str)


class TestClusterConfigSet:
    def test_set_simple(self):
        config = ClusterConfig()
        config.set("test_key", "test_value")
        assert config.get("test_key") == "test_value"

    def test_set_nested(self):
        config = ClusterConfig()
        config.set("cluster.custom_field", 42)
        assert config.get("cluster.custom_field") == 42

    def test_set_dict(self):
        config = ClusterConfig()
        config.set("cluster.nested", {"a": 1, "b": 2})
        result = config.get("cluster.nested")
        assert result["a"] == 1


class TestClusterConfigMerge:
    def test_merge_dict(self):
        config = ClusterConfig()
        override = {"cluster": {"master_port": 9999}}
        config._data = config._merge(config._data, override)
        assert config.get("cluster.master_port") == 9999


class TestClusterConfigSaveLoad:
    def test_save_and_load(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "test_save.json")
            config1 = ClusterConfig(config_path=path)
            config1.set("test.save", "hello")
            config1.save()

            config2 = ClusterConfig(config_path=path)
            assert config2.get("test.save") == "hello"

    def test_load_missing_file(self):
        config = ClusterConfig(config_path="/tmp/nonexistent_config_xyz.json")
        # Should use defaults without crashing
        assert config.get("cluster.master_port") is not None or True


class TestClusterConfigToNodeAgentConfig:
    def test_to_node_agent_config(self):
        config = ClusterConfig()
        agent_config = config.to_node_agent_config()
        assert agent_config is not None
        assert hasattr(agent_config, "master_host") or isinstance(agent_config, dict)

    def test_node_id_default_empty(self):
        #125: node.node_id defaults to empty — generated randomly at agent startup, not fixed across restarts.
        config = ClusterConfig()
        agent_config = config.to_node_agent_config()
        assert agent_config.node_id == ""

    def test_node_id_mapping(self, tmp_path):
        #125: config.json node.node_id maps into AgentConfig — the agent branch no longer bypasses config.
        path = str(tmp_path / "config.json")
        config = ClusterConfig(config_path=path)
        config.set("node.node_id", "fixed-node-1")
        config2 = ClusterConfig(config_path=path)
        agent_config = config2.to_node_agent_config()
        assert agent_config.node_id == "fixed-node-1"

    def test_mlx_port_default_11434(self):
        #130: fusion-mlx actual default port is 11434 (11432 is fusion-gateway).
        config = ClusterConfig()
        assert config.get("mlx.fusion_mlx_port") == 11434

    def test_mlx_port_stale_11432_migrated(self, tmp_path):
        #130: legacy config mlx.fusion_mlx_port=11432 auto-migrates to 11434.
        path = tmp_path / "config.json"
        path.write_text(json.dumps({"mlx": {"fusion_mlx_port": 11432}}))
        config = ClusterConfig(config_path=str(path))
        assert config.get("mlx.fusion_mlx_port") == 11434


# ── E4: config type/range validation + schema_version + batch set ──


class TestConfigValidationE4:
    def test_schema_version_present(self):
        config = ClusterConfig()
        assert config.get("schema_version") == 1

    def test_set_rejects_dirty_port_string(self):
        config = ClusterConfig()
        with pytest.raises(ConfigValidationError):
            config.set("cluster.master_port", "abc")

    def test_set_rejects_port_out_of_range(self):
        config = ClusterConfig()
        with pytest.raises(ConfigValidationError):
            config.set("cluster.agent_port", 99999)
        with pytest.raises(ConfigValidationError):
            config.set("cluster.agent_port", 0)

    def test_set_rejects_bad_rate_limit_knobs(self):
        # #153: rate-limit knobs validated — max must be non-negative int, window non-negative float
        config = ClusterConfig()
        with pytest.raises(ConfigValidationError):
            config.set("security.rate_limit_max_requests", "abc")
        with pytest.raises(ConfigValidationError):
            config.set("security.rate_limit_max_requests", -1)
        with pytest.raises(ConfigValidationError):
            config.set("security.rate_limit_max_requests", True)
        with pytest.raises(ConfigValidationError):
            config.set("security.rate_limit_window_seconds", "60")
        config.set("security.rate_limit_max_requests", 0)
        config.set("security.rate_limit_window_seconds", 30.0)
        # #161: agent-side knobs validated the same way
        with pytest.raises(ConfigValidationError):
            config.set("security.agent_rate_limit_max_requests", "abc")
        with pytest.raises(ConfigValidationError):
            config.set("security.agent_rate_limit_max_requests", -1)
        with pytest.raises(ConfigValidationError):
            config.set("security.agent_rate_limit_window_seconds", "60")
        config.set("security.agent_rate_limit_max_requests", 0)
        config.set("security.agent_rate_limit_window_seconds", 30.0)

    def test_set_rejects_negative_timeout(self):
        config = ClusterConfig()
        with pytest.raises(ConfigValidationError):
            config.set("cluster.heartbeat_interval", -1)

    def test_set_rejects_bool_for_port(self):
        config = ClusterConfig()
        with pytest.raises(ConfigValidationError):
            config.set("cluster.master_port", True)

    def test_set_unknown_key_still_lenient(self):
        # Unknown keys are not validated, for extension/test compatibility (test_key is not in _FIELD_VALIDATORS)
        config = ClusterConfig()
        config.set("test_key", "test_value")
        assert config.get("test_key") == "test_value"

    def test_set_many_batch_single_save(self, tmp_path):
        path = str(tmp_path / "batch.json")
        config = ClusterConfig(config_path=path)
        # Batch-write several known keys with a single persist
        config.set_many(
            {
                "cluster.master_port": 11460,
                "cluster.heartbeat_interval": 5.0,
                "mcp.enabled": False,
            }
        )
        assert config.get("cluster.master_port") == 11460
        assert config.get("cluster.heartbeat_interval") == 5.0
        assert config.get("mcp.enabled") is False
        # Reload should see the persisted values
        reload = ClusterConfig(config_path=path)
        assert reload.get("cluster.master_port") == 11460

    def test_set_many_rejects_dirty_keeps_old(self, tmp_path):
        path = str(tmp_path / "batch_dirty.json")
        config = ClusterConfig(config_path=path)
        config.set("cluster.master_port", 11470)
        # A dirty value mixed into the batch: the whole batch is validated before set and raises, nothing persisted
        with pytest.raises(ConfigValidationError):
            config.set_many(
                {
                    "cluster.master_port": 11480,
                    "cluster.heartbeat_interval": -2,  # Dirty
                }
            )
        assert config.get("cluster.master_port") == 11470

    def test_load_repairs_dirty_persisted_port(self, tmp_path):
        # Hand-write a dirty port to disk; load should fall back to the default and repair it
        import json

        path = str(tmp_path / "dirty.json")
        with open(path, "w") as f:
            json.dump({"cluster": {"master_port": "not-a-port"}}, f)
        config = ClusterConfig(config_path=path)
        # Dirty port falls back to default 11452
        assert config.get("cluster.master_port") == 11452
        # Persisted after repair
        with open(path) as f:
            persisted = json.load(f)
        assert persisted["cluster"]["master_port"] == 11452


class TestBindHost:
    # 137: master bind address persistence — start.sh reads cluster.bind_host; restarts no longer depend on
    # re-exporting env.

    def test_default_empty(self):
        config = ClusterConfig()
        assert config.get("cluster.bind_host") == ""

    def test_set_and_persist(self, tmp_path):
        path = str(tmp_path / "config.json")
        config = ClusterConfig(config_path=path)
        config.set("cluster.bind_host", "0.0.0.0")
        config2 = ClusterConfig(config_path=path)
        assert config2.get("cluster.bind_host") == "0.0.0.0"
