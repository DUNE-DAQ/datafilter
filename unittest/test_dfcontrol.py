import os
from pathlib import Path
import subprocess

import pytest


def make_config(path, enabled):
    path.write_text(
        '<oks-data><obj class="DataFilter" id="DataFilter_0">'
        f'<attr name="enable_df_influx" val="{int(enabled)}"/>'
        '<attr name="df_influx_poll_interval_s" val="1"/>'
        '</obj></oks-data>'
    )


def test_start_uses_drunc(tmp_path, monkeypatch):
    drunc = tmp_path / "drunc-unified-shell"
    drunc.write_text('#!/bin/sh\nprintf "%s\\n" "$@"\n')
    drunc.chmod(0o755)
    config = tmp_path / "example.data.xml"
    make_config(config, False)
    monkeypatch.setenv("PATH", f"{tmp_path}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setenv("DATAFILTER_OKS_DATA_XML", str(config))
    monkeypatch.setenv("DATAFILTER_CONFIG_SESSION", "config-session")
    monkeypatch.setenv("DATAFILTER_SESSION_NAME", "test-session")
    monkeypatch.setenv("DATAFILTER_PROCESS_MANAGER", "ssh-standalone")
    monkeypatch.setenv("DATAFILTER_RUN_NUMBER", "123")
    script = Path(__file__).resolve().parents[1] / "test/apps/dfcontrol.sh"

    result = subprocess.run([script, "start"], check=True, text=True, capture_output=True)

    assert result.stdout.splitlines() == [
        "ssh-standalone", str(config), "config-session", "test-session",
        "boot", "conf", "start", "--run-number", "123", "enable-triggers", "start-shell",
    ]


@pytest.mark.parametrize("drunc_exit", [0, 7])
def test_enabled_bridge_stops_when_drunc_exits(tmp_path, monkeypatch, drunc_exit):
    config = tmp_path / "example.data.xml"
    make_config(config, True)
    package = tmp_path / "influxdb_client"
    (package / "client").mkdir(parents=True)
    (package / "__init__.py").write_text(
        "import os\n"
        "class InfluxDBClient:\n"
        "    def __init__(self, **kwargs):\n"
        "        with open(os.environ['BRIDGE_READY'], 'w') as f:\n"
        "            f.write(str(os.getpid()))\n"
        "    def write_api(self, **kwargs):\n"
        "        return None\n"
    )
    (package / "client" / "__init__.py").write_text("")
    (package / "client" / "write_api.py").write_text("SYNCHRONOUS = None\n")
    drunc = tmp_path / "drunc-unified-shell"
    drunc.write_text(
        '#!/bin/sh\n'
        'for i in $(seq 1 100); do\n'
        f'    if [ -f "$BRIDGE_READY" ]; then exit {drunc_exit}; fi\n'
        '    sleep 0.05\n'
        'done\n'
        'exit 1\n'
    )
    drunc.chmod(0o755)
    ready = tmp_path / "bridge-ready"
    monkeypatch.setenv("PATH", f"{tmp_path}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setenv("PYTHONPATH", str(tmp_path))
    monkeypatch.setenv("DATAFILTER_OKS_DATA_XML", str(config))
    monkeypatch.setenv("BRIDGE_READY", str(ready))
    for key in ("INFLUXDB_URL", "INFLUXDB_TOKEN", "INFLUXDB_ORG", "INFLUXDB_BUCKET"):
        monkeypatch.setenv(key, "test")
    script = Path(__file__).resolve().parents[1] / "test/apps/dfcontrol.sh"

    result = subprocess.run([script, "start"], text=True, capture_output=True, timeout=15)

    assert result.returncode == drunc_exit
    pid = int(ready.read_text())
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        pass
    else:
        raise AssertionError("InfluxDB bridge is still running")


def test_resolves_config_from_db_path(tmp_path, monkeypatch):
    config = tmp_path / "config" / "datafilter" / "example-config.data.xml"
    config.parent.mkdir(parents=True)
    make_config(config, False)
    drunc = tmp_path / "drunc-unified-shell"
    drunc.write_text('#!/bin/sh\nprintf "%s\\n" "$@"\n')
    drunc.chmod(0o755)
    workdir = tmp_path / "work"
    workdir.mkdir()
    monkeypatch.chdir(workdir)
    monkeypatch.setenv("PATH", f"{tmp_path}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setenv("DUNEDAQ_DB_PATH", str(tmp_path))
    monkeypatch.delenv("DATAFILTER_OKS_DATA_XML", raising=False)
    script = Path(__file__).resolve().parents[1] / "test/apps/dfcontrol.sh"

    result = subprocess.run([script, "shell"], check=True, text=True, capture_output=True)

    assert result.stdout.splitlines()[1] == "config/datafilter/example-config.data.xml"


def test_enabled_bridge_rejects_missing_credentials(tmp_path, monkeypatch):
    config = tmp_path / "example.data.xml"
    make_config(config, True)
    monkeypatch.setenv("DATAFILTER_OKS_DATA_XML", str(config))
    for key in ("INFLUXDB_URL", "INFLUXDB_TOKEN", "INFLUXDB_ORG", "INFLUXDB_BUCKET"):
        monkeypatch.delenv(key, raising=False)
    script = Path(__file__).resolve().parents[1] / "test/apps/dfcontrol.sh"

    result = subprocess.run([script, "start"], text=True, capture_output=True)

    assert result.returncode != 0
    assert "missing required environment variable" in result.stderr


def test_bridge_failure_fails_session(tmp_path, monkeypatch):
    config = tmp_path / "example.data.xml"
    make_config(config, True)
    package = tmp_path / "influxdb_client"
    (package / "client").mkdir(parents=True)
    (package / "__init__.py").write_text(
        "import os\n"
        "class InfluxDBClient:\n"
        "    def __init__(self, **kwargs):\n"
        "        with open(os.environ['BRIDGE_READY'], 'w') as f:\n"
        "            f.write(str(os.getpid()))\n"
        "    def write_api(self, **kwargs):\n"
        "        raise RuntimeError('bridge failed')\n"
    )
    (package / "client" / "__init__.py").write_text("")
    (package / "client" / "write_api.py").write_text("SYNCHRONOUS = None\n")
    drunc = tmp_path / "drunc-unified-shell"
    drunc.write_text(
        '#!/bin/sh\n'
        'for i in $(seq 1 100); do\n'
        '    if [ -f "$BRIDGE_READY" ] && ! kill -0 "$(cat "$BRIDGE_READY")" 2>/dev/null; then exit 0; fi\n'
        '    sleep 0.05\n'
        'done\n'
        'exit 1\n'
    )
    drunc.chmod(0o755)
    monkeypatch.setenv("PATH", f"{tmp_path}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setenv("PYTHONPATH", str(tmp_path))
    monkeypatch.setenv("DATAFILTER_OKS_DATA_XML", str(config))
    monkeypatch.setenv("BRIDGE_READY", str(tmp_path / "bridge-ready"))
    for key in ("INFLUXDB_URL", "INFLUXDB_TOKEN", "INFLUXDB_ORG", "INFLUXDB_BUCKET"):
        monkeypatch.setenv(key, "test")
    script = Path(__file__).resolve().parents[1] / "test/apps/dfcontrol.sh"

    result = subprocess.run([script, "start"], text=True, capture_output=True, timeout=15)

    assert result.returncode != 0
    assert "InfluxDB bridge exited unexpectedly" in result.stderr
