import asyncio
import os
import sys
import time

from praxis_harness.sandbox import Sandbox

from conftest import requires_bwrap

pytestmark = requires_bwrap


def test_workspace_is_the_only_writable_place_and_network_is_off(tmp_path):
    async def go():
        box = Sandbox(tmp_path)
        script = ("import pathlib, socket\n"
                  "pathlib.Path('out.txt').write_text('inside')\n"
                  "try:\n    pathlib.Path('/usr/escape').write_text('x'); print('usr-writable')\n"
                  "except OSError:\n    print('usr-readonly')\n"
                  "print(sorted(n for _, n in socket.if_nameindex()))\n")
        return await box.run([sys.executable, "-c", script])
    result = asyncio.run(go())
    assert result.exit_code == 0, result.stderr
    assert (tmp_path / "out.txt").read_text() == "inside"
    assert "usr-readonly" in result.stdout
    assert "['lo']" in result.stdout


def test_network_capability_shares_the_host_network(tmp_path):
    command = Sandbox(tmp_path, network=True).command(["true"])
    assert command[command.index("--unshare-all") + 1] == "--share-net"
    assert "--share-net" not in Sandbox(tmp_path).command(["true"])


def test_kill_all_kills_the_whole_process_group_quickly(tmp_path):
    async def go():
        box = Sandbox(tmp_path)
        task = asyncio.create_task(box.run(["sh", "-c", "sleep 30 & sleep 30"], timeout=60))
        while not box.running:
            await asyncio.sleep(0.01)
        await asyncio.sleep(0.2)
        leader = box.running[0]
        start = time.monotonic()
        box.kill_all()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        while any(_in_group(leader)):
            assert time.monotonic() - start < 0.25
            await asyncio.sleep(0.005)
        return time.monotonic() - start
    assert asyncio.run(go()) < 0.25


def _in_group(pgid: int):
    for entry in os.listdir("/proc"):
        if entry.isdigit():
            try:
                fields = open(f"/proc/{entry}/stat").read().rsplit(")", 1)[1].split()
            except OSError:
                continue
            if int(fields[2]) == pgid and fields[0] != "Z":
                yield int(entry)


def test_the_worker_environment_never_reaches_the_sandbox(tmp_path, monkeypatch):
    monkeypatch.setenv("PRAXIS_HARNESS_KERNEL_TOKEN", "kernel-secret")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-ant-secret")

    async def go():
        return await Sandbox(tmp_path, environment={"GRANTED": "yes"}).run(["env"])
    result = asyncio.run(go())
    assert result.exit_code == 0
    variables = dict(line.split("=", 1) for line in result.stdout.splitlines() if "=" in line)
    assert "kernel-secret" not in result.stdout and "sk-ant-secret" not in result.stdout
    assert variables["GRANTED"] == "yes" and variables["HOME"] == "/tmp"
