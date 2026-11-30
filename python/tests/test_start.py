from __future__ import annotations

import gc
import json
import os
import socket
import subprocess
import sys
import threading
import time
import urllib.request
from collections.abc import Callable
from pathlib import Path

import pytest
from conftest import FAKE

import dynoxide
from dynoxide import DynoxideError, PortInUseError, Server

POSIX = sys.platform != "win32"
StartFake = Callable[..., Server]


def _gone(pid: int, within: float = 5.0) -> bool:
    """Whether the process has exited, checked by connecting rather than by
    pid where we can't reap it ourselves."""
    deadline = time.monotonic() + within
    while time.monotonic() < deadline:
        if not _alive(pid):
            return True
        time.sleep(0.05)
    return False


def _alive(pid: int) -> bool:
    if not POSIX:
        out = subprocess.run(["tasklist", "/FI", f"PID eq {pid}", "/NH"], capture_output=True, text=True).stdout
        return str(pid) in out
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    # A zombie still answers kill(0); ps knows better.
    state = subprocess.run(["ps", "-o", "stat=", "-p", str(pid)], capture_output=True, text=True).stdout
    return bool(state.strip()) and not state.strip().startswith("Z")


# Fakes: the error paths.


def test_ready_line_gives_the_endpoint(start_fake: StartFake) -> None:
    server = start_fake()
    assert server.port > 0
    assert server.endpoint == f"http://127.0.0.1:{server.port}"
    assert server.binary_source == "option"
    assert server.version == "1.8.0"
    assert server.is_running()


def test_ready_line_with_unknown_fields_is_accepted(start_fake: StartFake) -> None:
    assert start_fake("extra-fields").port > 0


def test_the_arguments_are_the_contracts(start_fake: StartFake, tmp_path: Path) -> None:
    record = tmp_path / "record.json"
    start_fake(env={"FAKE_RECORD": str(record)}, db_path="-odd.db", schema=tmp_path / "s.json")
    args = json.loads(record.read_text())["args"]
    assert args == [
        "serve",
        "--port",
        "0",
        "--ready-json",
        "--exit-with-parent",
        "--db-path=-odd.db",
        f"--schema={tmp_path / 's.json'}",
    ]


def test_strict_timing_passes_the_flag_and_false_passes_nothing(start_fake: StartFake, tmp_path: Path) -> None:
    plain = ["serve", "--port", "0", "--ready-json", "--exit-with-parent"]
    for given, expected in (
        ({"strict_timing": True}, [*plain, "--strict-timing"]),
        ({"strict_timing": False}, plain),
        ({}, plain),
    ):
        record = tmp_path / f"record-{len(given)}-{given.get('strict_timing')}.json"
        start_fake(env={"FAKE_RECORD": str(record)}, **given)
        assert json.loads(record.read_text())["args"] == expected


def test_the_encryption_key_does_not_reach_the_server(start_fake: StartFake, tmp_path: Path) -> None:
    record = tmp_path / "record.json"
    start_fake(env={"FAKE_RECORD": str(record), "DYNOXIDE_ENCRYPTION_KEY": "secret"})
    assert json.loads(record.read_text())["keyed"] == []


def test_no_ready_line_times_out_and_stops_the_server(start_fake: StartFake, tmp_path: Path) -> None:
    record = tmp_path / "record.json"
    began = time.monotonic()
    with pytest.raises(DynoxideError) as caught:
        start_fake("never-ready", ready_timeout=1.0, env={"FAKE_PID_FILE": str(record)})
    assert caught.value.code == "TIMEOUT"
    assert time.monotonic() - began < 5
    assert "still thinking" in caught.value.stderr_tail
    assert "still thinking" in str(caught.value)
    assert _gone(int(record.read_text()))


# What the engine writes to stderr before it upgrades a database an older
# Dynoxide wrote (src/storage_backend/schema.rs, `upgrading_line`).
UPGRADING = (
    "Dynoxide is upgrading this database: copying 3 secondary index tables (1200000 rows) into the layout this "
    "version reads. A large database can take a while, and nothing else can use it until this is done."
)


@pytest.mark.parametrize("mode", ["ready", "legacy"])
def test_a_server_upgrading_its_database_is_waited_for_past_the_timeout(start_fake: StartFake, mode: str) -> None:
    env = {"FAKE_STDERR": UPGRADING, "FAKE_DELAY": "1.5"}
    if mode == "legacy":
        env["FAKE_VERSION"] = "1.6.3"
    began = time.monotonic()
    server = start_fake(mode, ready_timeout=0.5, env=env)
    assert time.monotonic() - began >= 1.5
    assert server.endpoint.startswith("http://127.0.0.1:")


def test_only_a_line_that_starts_that_way_stops_the_timeout(start_fake: StartFake) -> None:
    with pytest.raises(DynoxideError) as caught:
        start_fake("ready", ready_timeout=0.5, env={"FAKE_STDERR": f"note: {UPGRADING}", "FAKE_DELAY": "1.5"})
    assert caught.value.code == "TIMEOUT"


def test_a_server_that_exits_while_upgrading_fails_as_one_that_exited(start_fake: StartFake) -> None:
    with pytest.raises(DynoxideError) as caught:
        start_fake("exit-3", ready_timeout=0.3, env={"FAKE_STDERR": UPGRADING, "FAKE_DELAY": "0.8"})
    assert caught.value.code == "EXITED"
    assert any(line.startswith("Dynoxide is upgrading this database") for line in caught.value.stderr_tail)


def test_exit_before_ready(start_fake: StartFake) -> None:
    with pytest.raises(DynoxideError) as caught:
        start_fake("exit-3")
    assert caught.value.code == "EXITED"
    assert "status 3" in str(caught.value)
    assert caught.value.stderr_tail == ["something broke"]


def test_exit_127_says_it_could_not_be_run(start_fake: StartFake) -> None:
    with pytest.raises(DynoxideError) as caught:
        start_fake("exit-127")
    assert caught.value.code == "EXITED"
    assert "couldn't run it" in str(caught.value)


def test_partial_line_then_exit_is_an_exit(start_fake: StartFake) -> None:
    with pytest.raises(DynoxideError) as caught:
        start_fake("partial-then-exit")
    assert caught.value.code == "EXITED"


def test_port_in_use_on_a_fixed_port(start_fake: StartFake) -> None:
    with pytest.raises(PortInUseError) as caught:
        start_fake("port-in-use", port=8123)
    assert caught.value.code == "PORT_IN_USE"
    assert caught.value.port == 8123
    assert "8123" in str(caught.value)
    # Written just before the exit, and still in the tail.
    assert any("already in use" in line for line in caught.value.stderr_tail)


def test_a_long_last_stderr_line_is_still_in_the_tail(start_fake: StartFake) -> None:
    with pytest.raises(DynoxideError) as caught:
        start_fake("long-stderr-then-exit")
    assert caught.value.code == "EXITED"
    assert caught.value.stderr_tail[-1].startswith("y" * 100)
    assert "wrote nothing" not in str(caught.value)


def test_a_first_line_with_no_end_fails_without_waiting(start_fake: StartFake) -> None:
    began = time.monotonic()
    with pytest.raises(DynoxideError) as caught:
        start_fake("endless-first-line", ready_timeout=10.0)
    assert caught.value.code == "BAD_READY_LINE"
    assert time.monotonic() - began < 5


def test_exit_4_with_port_0_is_just_an_exit(start_fake: StartFake) -> None:
    with pytest.raises(DynoxideError) as caught:
        start_fake("port-in-use")
    assert not isinstance(caught.value, PortInUseError)
    assert caught.value.code == "EXITED"


@pytest.mark.parametrize(("mode", "code"), [("garbage", "BAD_READY_LINE"), ("not-ready", "BAD_READY_LINE")])
def test_a_first_line_that_is_not_a_ready_line(start_fake: StartFake, mode: str, code: str) -> None:
    with pytest.raises(DynoxideError) as caught:
        start_fake(mode)
    assert caught.value.code == code


def test_port_zero_in_the_ready_line(start_fake: StartFake) -> None:
    with pytest.raises(DynoxideError) as caught:
        start_fake("port-zero")
    assert caught.value.code == "PORT_ZERO"


def test_legacy_binary_starts_through_the_stderr_line(start_fake: StartFake) -> None:
    server = start_fake("legacy", env={"FAKE_VERSION": "1.6.3"})
    assert server.version == "1.6.3"
    with urllib.request.urlopen(server.endpoint + "/") as response:
        assert response.status == 200
    server.stop()
    assert not server.is_running()


def test_legacy_binary_refuses_a_fixed_port(start_fake: StartFake) -> None:
    with pytest.raises(DynoxideError) as caught:
        start_fake("legacy", env={"FAKE_VERSION": "1.6.3"}, port=8123)
    assert caught.value.code == "TOO_OLD"


def test_stop_closes_stdin_and_the_server_exits(start_fake: StartFake, fake_env: dict[str, str]) -> None:
    server = start_fake()
    assert server.stop() == 0
    assert Path(fake_env["FAKE_MARKER"]).read_text() == "stdin"


def test_stop_twice_returns_the_same_status(start_fake: StartFake) -> None:
    server = start_fake()
    first = server.stop()
    assert server.stop() == first


@pytest.mark.skipif(not POSIX, reason="SIGTERM is a kill on Windows")
def test_a_server_ignoring_stdin_gets_sigterm(start_fake: StartFake, fake_env: dict[str, str]) -> None:
    server = start_fake("ignore-stdin", grace=0.3)
    server.stop()
    assert Path(fake_env["FAKE_MARKER"]).read_text() == "sigterm"


def test_a_server_ignoring_sigterm_is_killed(start_fake: StartFake) -> None:
    server = start_fake("ignore-term", grace=0.3)
    began = time.monotonic()
    status = server.stop()
    assert status is not None and status != 0
    assert time.monotonic() - began < 3
    assert not server.is_running()


def test_an_interrupted_stop_still_ends_the_server(start_fake: StartFake, monkeypatch: pytest.MonkeyPatch) -> None:
    server = start_fake("ignore-term", grace=5.0)
    process = server._process

    def interrupted(seconds: float) -> None:
        raise KeyboardInterrupt

    monkeypatch.setattr(process, "_wait", interrupted)
    with pytest.raises(KeyboardInterrupt):
        server.stop()
    process.popen.wait(timeout=5)
    assert not server.is_running()
    # A later stop() finishes the job, which the fixture's teardown checks by
    # leaving no pipe open.
    monkeypatch.undo()
    assert server.stop() is not None


def test_a_chatty_server_never_stalls(start_fake: StartFake) -> None:
    server = start_fake("flood")
    deadline = time.monotonic() + 10
    while True:
        with urllib.request.urlopen(server.endpoint + "/", timeout=5) as response:
            flushed = json.load(response)
        # 4 MB of each, far more than a pipe holds, all written: nothing
        # stalled the server's writes.
        if flushed == {"out": 4 << 20, "err": 4 << 20} or time.monotonic() > deadline:
            break
        time.sleep(0.1)
    assert flushed == {"out": 4 << 20, "err": 4 << 20}
    assert server.stop() == 0


def test_the_output_files_go_when_the_server_stops(start_fake: StartFake) -> None:
    server = start_fake()
    output = server._process.output
    folder = Path(output.dir)
    # POSIX removes them as soon as both sides have them open.
    assert folder.exists() == (sys.platform == "win32")
    server.stop()
    assert not folder.exists()
    assert output.stdout.closed and output.stderr.closed


def test_files_the_output_cannot_go_to_are_a_spawn_failure(
    start_fake: StartFake, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    import tempfile

    import dynoxide._server as server_module

    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    real_open = open
    calls = {"n": 0}

    def failing_open(path: str, mode: str = "r", *args: object, **kwargs: object) -> object:
        calls["n"] += 1
        if calls["n"] == 3:
            raise OSError(24, "Too many open files")
        return real_open(path, mode, *args, **kwargs)  # type: ignore[call-overload]

    monkeypatch.setattr(server_module, "open", failing_open, raising=False)
    with pytest.raises(DynoxideError) as caught:
        start_fake()
    assert caught.value.code == "SPAWN_FAILED"
    assert "Too many open files" in str(caught.value)
    assert list(tmp_path.iterdir()) == []


def test_a_failed_spawn_leaves_no_files(start_fake: StartFake, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    import subprocess as subprocess_module
    import tempfile

    import dynoxide._server as server_module

    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    real_checked = server_module.checked

    def refuse(*args: object, **kwargs: object) -> None:
        raise OSError(13, "Permission denied")

    def checked_then_break(*args: object) -> object:
        # The version check runs first and needs a working Popen.
        found = real_checked(*args)  # type: ignore[arg-type]
        monkeypatch.setattr(subprocess_module, "Popen", refuse)
        return found

    monkeypatch.setattr(server_module, "checked", checked_then_break)
    with pytest.raises(DynoxideError) as caught:
        start_fake()
    assert caught.value.code == "SPAWN_FAILED"
    assert list(tmp_path.iterdir()) == []


def test_start_leaves_no_thread_running(start_fake: StartFake) -> None:
    # Python 3.12+ warns on fork() while threads run, which fails suites that
    # make warnings errors, so the launcher runs none.
    before = set(threading.enumerate())
    server = start_fake()
    assert set(threading.enumerate()) == before
    server.stop()


def test_context_manager_stops_on_exit_and_on_error(start_fake: StartFake) -> None:
    with start_fake() as server:
        assert server.is_running()
    assert not server.is_running()
    with pytest.raises(RuntimeError), start_fake() as other:
        raise RuntimeError("boom")
    assert not other.is_running()


def test_a_server_nobody_keeps_runs_until_stop(start_fake: StartFake, fake_env: dict[str, str]) -> None:
    import weakref

    from dynoxide._server import _launch, _running

    env = {**fake_env, "FAKE_MODE": "ready"}
    kept = weakref.ref(_launch(binary=str(FAKE), command=[sys.executable], env=env, grace=0.5))
    gc.collect()
    server = kept()
    assert server is not None and server.is_running()
    assert server.stop() == 0
    assert server not in _running
    assert Path(fake_env["FAKE_MARKER"]).read_text() == "stdin"


def test_a_server_nobody_stops_is_stopped_at_exit(tmp_path: Path, fake_env: dict[str, str]) -> None:
    marker = tmp_path / "marker"
    script = (
        "import os, sys; from dynoxide._server import _launch; "
        f"_launch(binary={str(FAKE)!r}, command=[sys.executable], env=dict(os.environ, FAKE_MODE='ready'))"
    )
    env = {**fake_env, "FAKE_MARKER": str(marker)}
    subprocess.run([sys.executable, "-c", script], env=env, check=True, timeout=30)
    assert marker.read_text() == "stdin"


@pytest.mark.parametrize(
    ("options", "error"),
    [
        ({"port": -1}, ValueError),
        ({"port": 70000}, ValueError),
        ({"port": "8000"}, TypeError),
        ({"port": True}, TypeError),
        ({"ready_timeout": 0}, ValueError),
        ({"ready_timeout": float("nan")}, ValueError),
        ({"db_path": 5}, TypeError),
        ({"db_path": ""}, ValueError),
        ({"log": "print"}, TypeError),
    ],
)
def test_bad_arguments_raise_before_anything_starts(options: dict[str, object], error: type[Exception]) -> None:
    with pytest.raises(error):
        dynoxide.start(binary="/does/not/matter", **options)  # type: ignore[arg-type]


def test_log_gets_the_binary_and_endpoint(start_fake: StartFake) -> None:
    lines: list[str] = []
    server = start_fake(log=lines.append)
    assert len(lines) == 1
    assert str(FAKE) in lines[0] and "the binary argument" in lines[0] and server.endpoint in lines[0]


@pytest.mark.skipif(not POSIX, reason="process groups are a POSIX check")
def test_the_server_has_its_own_process_group(start_fake: StartFake) -> None:
    server = start_fake()
    assert os.getpgid(server.pid) != os.getpgid(0)


@pytest.mark.skipif(not POSIX, reason="process groups are a POSIX check")
def test_a_legacy_server_shares_the_callers_process_group(start_fake: StartFake) -> None:
    server = start_fake("legacy", env={"FAKE_VERSION": "1.6.3"})
    assert os.getpgid(server.pid) == os.getpgid(0)


def _interrupt_survivor(tmp_path: Path, start: str, env: dict[str, str]) -> str:
    """Runs a script that starts a server and waits, interrupts the script's
    whole process group as Ctrl+C in a terminal does, and returns what the
    script, having caught KeyboardInterrupt, says about the server."""
    import signal

    script = tmp_path / "repl.py"
    script.write_text(
        "import sys, time\n"
        f"{start}\n"
        "print('ready', flush=True)\n"
        "try:\n"
        "    time.sleep(60)\n"
        "except KeyboardInterrupt:\n"
        "    time.sleep(0.5)\n"
        "    print('running' if server.is_running() else 'stopped', flush=True)\n"
        "    server.stop()\n"
    )
    with subprocess.Popen(
        [sys.executable, str(script)], stdout=subprocess.PIPE, text=True, env=env, start_new_session=True
    ) as repl:
        assert repl.stdout is not None
        try:
            assert repl.stdout.readline().strip() == "ready"
            os.killpg(repl.pid, signal.SIGINT)
            return repl.stdout.readline().strip()
        finally:
            if repl.poll() is None:
                os.killpg(repl.pid, signal.SIGKILL)


@pytest.mark.skipif(not POSIX, reason="sends SIGINT to a process group")
def test_ctrl_c_in_the_caller_leaves_the_server_running(tmp_path: Path, fake_env: dict[str, str]) -> None:
    start = (
        "from dynoxide._server import _launch; "
        f"server = _launch(binary={str(FAKE)!r}, command=[sys.executable], grace=0.5)"
    )
    assert _interrupt_survivor(tmp_path, start, {**fake_env, "FAKE_MODE": "ready"}) == "running"


# The real binary.


def test_real_server_answers_boto3(real_binary: str) -> None:
    boto3 = pytest.importorskip("boto3")
    with dynoxide.start(binary=real_binary) as server:
        assert server.port > 0
        client = boto3.client("dynamodb", **server.client_kwargs())
        assert client.list_tables()["TableNames"] == []
    assert not server.is_running()


def test_real_server_persists_to_db_path(real_binary: str, tmp_path: Path) -> None:
    boto3 = pytest.importorskip("boto3")
    db = tmp_path / "data.db"
    with dynoxide.start(binary=real_binary, db_path=db) as server:
        client = boto3.client("dynamodb", **server.client_kwargs())
        client.create_table(
            TableName="kept",
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
            BillingMode="PAY_PER_REQUEST",
        )
    with dynoxide.start(binary=real_binary, db_path=db) as server:
        client = boto3.client("dynamodb", **server.client_kwargs())
        assert client.list_tables()["TableNames"] == ["kept"]


def test_real_server_holds_a_new_table_as_creating_only_with_strict_timing(real_binary: str) -> None:
    boto3 = pytest.importorskip("boto3")
    botocore = pytest.importorskip("botocore.exceptions")
    table = {
        "TableName": "made",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST",
    }
    item = {"TableName": "made", "Item": {"pk": {"S": "a"}}}

    with dynoxide.start(binary=real_binary, strict_timing=True) as server:
        client = boto3.client("dynamodb", **server.client_kwargs())
        client.create_table(**table)
        with pytest.raises(botocore.ClientError) as refused:
            client.put_item(**item)
        assert refused.value.response["Error"]["Code"] == "ResourceNotFoundException"
        assert client.describe_table(TableName="made")["Table"]["TableStatus"] == "CREATING"
        assert client.describe_table(TableName="made")["Table"]["TableStatus"] == "ACTIVE"
        client.put_item(**item)

    with dynoxide.start(binary=real_binary) as server:
        client = boto3.client("dynamodb", **server.client_kwargs())
        client.create_table(**table)
        client.put_item(**item)
        assert client.describe_table(TableName="made")["Table"]["TableStatus"] == "ACTIVE"


def test_real_server_stops_cleanly(real_binary: str) -> None:
    server = dynoxide.start(binary=real_binary)
    assert server.stop() == 0


def test_real_server_on_a_taken_port(real_binary: str) -> None:
    with socket.socket() as taken:
        taken.bind(("127.0.0.1", 0))
        taken.listen()
        port = taken.getsockname()[1]
        with pytest.raises(PortInUseError) as caught:
            dynoxide.start(binary=real_binary, port=port)
    assert caught.value.port == port


def test_real_server_on_a_fixed_free_port(real_binary: str) -> None:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    with dynoxide.start(binary=real_binary, port=port) as server:
        assert server.port == port


def test_real_server_outlives_nothing_when_the_parent_is_killed(real_binary: str, tmp_path: Path) -> None:
    script = tmp_path / "parent.py"
    script.write_text(
        "import sys, time, dynoxide\n"
        f"server = dynoxide.start(binary={real_binary!r})\n"
        "print(server.pid, flush=True)\n"
        "time.sleep(60)\n"
    )
    with subprocess.Popen([sys.executable, str(script)], stdout=subprocess.PIPE, text=True) as parent:
        assert parent.stdout is not None
        pid = int(parent.stdout.readline())
        assert _alive(pid)
        parent.kill()
    assert _gone(pid, within=10)


@pytest.mark.skipif(not POSIX, reason="sends SIGINT to a process group")
def test_real_server_survives_ctrl_c_in_the_caller(real_binary: str, tmp_path: Path) -> None:
    start = f"import dynoxide; server = dynoxide.start(binary={real_binary!r})"
    assert _interrupt_survivor(tmp_path, start, dict(os.environ)) == "running"
