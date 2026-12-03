# v0.14.0 item 6 — CLI backup/restore tests.
#
# Covers:
# - create produces a tar.gz containing all data files with 0600 permissions.
# - restore unpacks and writes back.
# - --yes skips confirmation.
# - Empty directory tolerated (still produces an empty tar without raising when no data files exist).
# - Path escape validation (malicious tars with .. / absolute paths are rejected).

from __future__ import annotations

import os
import tarfile
from pathlib import Path

import pytest
from click.testing import CliRunner

from fusion_multi_node.cli import cli


# Isolate HOME to tmp; the backup command reads Path.home() / .fusion/multi-node.
@pytest.fixture
def isolated_home(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    return tmp_path


# Write test data files under ~/.fusion/multi-node/, return {name: content}.
def _seed_data(home: Path) -> dict[str, str]:
    mn = home / ".fusion" / "multi-node"
    mn.mkdir(parents=True, exist_ok=True)
    (mn / "tls").mkdir(exist_ok=True)
    (mn / "kv").mkdir(exist_ok=True)
    files = {
        "config.json": '{"cluster": {}}',
        "tasks.json": "[]",
        "rule_epoch.json": '{"rule_epoch": 3}',
        "users.json": '{"users": {}}',
        "audit.log": "line1\nline2\n",
        ".cluster_token": "secret-token-xyz",
        "tls/ca.crt": "FAKE-CA-CERT",
        "kv/shard.bin": "FAKE-SHARD",
    }
    for name, content in files.items():
        p = mn / name
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(content)
    os.chmod(mn / ".cluster_token", 0o600)
    return files


class TestBackupCreate:
    def test_create_generates_targz_with_all_files(self, isolated_home):
        _seed_data(isolated_home)
        runner = CliRunner()
        result = runner.invoke(cli, ["backup", "create"])
        assert result.exit_code == 0, result.output
        assert "备份已创建" in result.output
        # Locate the generated tar.gz
        backups_dir = isolated_home / ".fusion" / "multi-node" / "backups"
        archives = list(backups_dir.glob("mn-*.tar.gz"))
        assert len(archives) == 1
        # Permission 0600
        assert oct(archives[0].stat().st_mode)[-3:] == "600"
        # Untar and verify contents
        with tarfile.open(archives[0], "r:gz") as tar:
            names = tar.getnames()
        assert "config.json" in names
        assert "tasks.json" in names
        assert "rule_epoch.json" in names
        assert ".cluster_token" in names
        assert "tls/ca.crt" in names
        assert "kv/shard.bin" in names

    def test_create_custom_out_dir(self, isolated_home, tmp_path):
        _seed_data(isolated_home)
        out_dir = tmp_path / "custom-backups"
        runner = CliRunner()
        result = runner.invoke(cli, ["backup", "create", "--out", str(out_dir)])
        assert result.exit_code == 0, result.output
        assert len(list(out_dir.glob("mn-*.tar.gz"))) == 1

    def test_create_empty_dir_no_crash(self, isolated_home):
        # No data files -> still produces a tar (empty / subdirs only), no raise
        runner = CliRunner()
        result = runner.invoke(cli, ["backup", "create"])
        assert result.exit_code == 0, result.output
        backups_dir = isolated_home / ".fusion" / "multi-node" / "backups"
        assert len(list(backups_dir.glob("mn-*.tar.gz"))) == 1

    def test_create_warns_about_token(self, isolated_home):
        _seed_data(isolated_home)
        runner = CliRunner()
        result = runner.invoke(cli, ["backup", "create"])
        assert "cluster_token 明文" in result.output


class TestBackupRestore:
    def test_restore_roundtrip(self, isolated_home, tmp_path):
        files = _seed_data(isolated_home)
        # create
        runner = CliRunner()
        result = runner.invoke(cli, ["backup", "create"])
        assert result.exit_code == 0
        archive = list((isolated_home / ".fusion" / "multi-node" / "backups").glob("mn-*.tar.gz"))[0]
        # Wipe the original data (simulating data loss)
        mn = isolated_home / ".fusion" / "multi-node"
        for name in files:
            (mn / name).unlink()
        assert not (mn / "config.json").exists()
        # restore --yes
        result = runner.invoke(cli, ["backup", "restore", "--in", str(archive), "--yes"])
        assert result.exit_code == 0, result.output
        assert "恢复完成" in result.output
        # Verify write-back
        assert (mn / "config.json").read_text() == files["config.json"]
        assert (mn / "rule_epoch.json").read_text() == files["rule_epoch.json"]
        assert (mn / ".cluster_token").read_text() == files[".cluster_token"]
        # Token permission restored to 0600
        assert oct((mn / ".cluster_token").stat().st_mode)[-3:] == "600"

    def test_restore_confirm_prompt_aborted(self, isolated_home, tmp_path):
        _seed_data(isolated_home)
        runner = CliRunner()
        runner.invoke(cli, ["backup", "create"])
        archive = list((isolated_home / ".fusion" / "multi-node" / "backups").glob("mn-*.tar.gz"))[0]
        # Without --yes and answering n -> abort
        result = runner.invoke(cli, ["backup", "restore", "--in", str(archive)], input="n\n")
        assert result.exit_code != 0

    def test_restore_corrupt_file_aborts(self, isolated_home, tmp_path):
        bad = tmp_path / "bad.tar.gz"
        bad.write_text("not a tar file")
        runner = CliRunner()
        result = runner.invoke(cli, ["backup", "restore", "--in", str(bad), "--yes"])
        assert result.exit_code != 0
        assert "损坏" in result.output or "tar.gz" in result.output

    def test_restore_rejects_path_traversal(self, isolated_home, tmp_path):
        # Craft a malicious tar with .. paths -> restore refuses to unpack
        evil = tmp_path / "evil.tar.gz"
        with tarfile.open(evil, "w:gz") as tar:
            # Add one valid entry so the tar is non-empty
            info = tarfile.TarInfo("config.json")
            info.size = 2
            import io

            tar.addfile(info, io.BytesIO(b"{}"))
            # Malicious escape entry
            info2 = tarfile.TarInfo("../escape.txt")
            info2.size = 4
            tar.addfile(info2, io.BytesIO(b"evil"))
        runner = CliRunner()
        result = runner.invoke(cli, ["backup", "restore", "--in", str(evil), "--yes"])
        assert result.exit_code != 0
        assert "不安全路径" in result.output
        # Verify the escape file was not written
        assert not (tmp_path.parent / "escape.txt").exists()

    def test_restore_rejects_symlink_escape(self, isolated_home, tmp_path):
        # TarSlip variant: out-of-bounds symlink linkname -> restore refuses to unpack (dual protection: explicit
        # validation + filter='data')
        evil = tmp_path / "evil-symlink.tar.gz"
        with tarfile.open(evil, "w:gz") as tar:
            # Symlink pointing to an absolute path outside dest
            link = tarfile.TarInfo("evil-link")
            link.type = tarfile.SYMTYPE
            link.linkname = "/etc/passwd"
            tar.addfile(link)
        runner = CliRunner()
        result = runner.invoke(cli, ["backup", "restore", "--in", str(evil), "--yes"])
        assert result.exit_code != 0
        assert "不安全链接" in result.output
        # Verify the symlink was not created in dest
        assert not (isolated_home / ".fusion" / "multi-node" / "evil-link").exists()

    def test_restore_rejects_hardlink_escape(self, isolated_home, tmp_path):
        # Out-of-bounds hardlink linkname -> restore refuses to unpack (same validation path as symlink)
        evil = tmp_path / "evil-hardlink.tar.gz"
        with tarfile.open(evil, "w:gz") as tar:
            link = tarfile.TarInfo("evil-hard")
            link.type = tarfile.LNKTYPE
            link.linkname = "../escape-target"
            tar.addfile(link)
        runner = CliRunner()
        result = runner.invoke(cli, ["backup", "restore", "--in", str(evil), "--yes"])
        assert result.exit_code != 0
        assert "不安全链接" in result.output
