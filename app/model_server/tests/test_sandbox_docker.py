from dataclasses import replace

import docker
import pytest

from model_server.sandbox import SandboxLimits, SandboxTimeout, run_sandboxed

try:
    c = docker.from_env()
    c.ping()
except Exception:
    pytest.skip("Docker not available", allow_module_level=True)

IMAGE = "alpine:3.20"
LIMITS = SandboxLimits(memory="4g", cpus=2.0, pids=256, timeout_seconds=600, tmp_size="1g")


@pytest.fixture(scope="module", autouse=True)
def alpine():
    try:
        c.images.get(IMAGE)
    except docker.errors.ImageNotFound:
        c.images.pull(IMAGE)


def test_no_network():
    r = run_sandboxed(c, IMAGE, ["sh", "-c", "wget -q -T 3 -O- http://1.1.1.1"], [], LIMITS)
    assert r.exit_code != 0


def test_root_filesystem_is_read_only():
    r = run_sandboxed(c, IMAGE, ["sh", "-c", "touch /etc/x"], [], LIMITS)
    assert r.exit_code != 0


def test_tmp_and_io_are_writable_and_output_returned():
    r = run_sandboxed(
        c, IMAGE, ["sh", "-c", "touch /tmp/x && cp /io/run/input.json /io/run/output.json"], {"a": 1}, LIMITS
    )
    assert r.exit_code == 0 and r.output == {"a": 1}


def test_non_root_user_can_write_output():
    r = run_sandboxed(c, IMAGE, ["sh", "-c", "echo 1 > /io/run/output.json"], [], LIMITS, user="nobody")
    assert r.output == 1


def test_timeout_kills_and_cleans_up():
    before = {x.id for x in c.containers.list(all=True)}
    with pytest.raises(SandboxTimeout):
        run_sandboxed(c, IMAGE, ["sleep", "60"], [], replace(LIMITS, timeout_seconds=2))
    assert {x.id for x in c.containers.list(all=True)} == before
