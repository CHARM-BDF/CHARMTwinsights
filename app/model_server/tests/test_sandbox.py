import io
import json
import tarfile

import pytest

from model_server.sandbox import (
    SandboxLimits,
    SandboxTimeout,
    read_image_files,
    resolve_image_ref,
    run_sandboxed,
)

LIMITS = SandboxLimits(memory="4g", cpus=2.0, pids=256, timeout_seconds=600, tmp_size="1g")
COMMAND = ["./predict", "/io/run/input.json", "/io/run/output.json"]


def make_tar(name: str, content: str) -> bytes:
    return make_tar_bytes(name, content.encode())


def make_tar_bytes(name: str, data: bytes) -> bytes:
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as tar:
        info = tarfile.TarInfo(name)
        info.size = len(data)
        tar.addfile(info, io.BytesIO(data))
    return buf.getvalue()


class FakeContainer:
    def __init__(self, files=None, stdout=b"", stderr=b"", start_raises=None, wait_raises=None, oom_killed=False):
        self.oom_killed = oom_killed
        self.reloaded = False
        self.attrs = {"State": {"OOMKilled": False}}
        self.files = files or {}
        self.stdout = stdout
        self.stderr = stderr
        self.start_raises = start_raises
        self.wait_raises = wait_raises
        self.put_archive_calls = []
        self.started = False
        self.killed = False
        self.removed_with = None

    def reload(self):
        self.reloaded = True
        self.attrs = {"State": {"OOMKilled": self.oom_killed}}

    def put_archive(self, path, data):
        self.put_archive_calls.append((path, data))
        return True

    def start(self):
        if self.start_raises:
            raise self.start_raises
        self.started = True

    def wait(self, timeout=None):
        if self.wait_raises:
            raise self.wait_raises
        return {"StatusCode": 0}

    def logs(self, stdout=True, stderr=True):
        return self.stdout if stdout else self.stderr

    def get_archive(self, path):
        import docker.errors

        if path not in self.files:
            raise docker.errors.NotFound("missing")
        name = path.rsplit("/", 1)[-1]
        return iter([make_tar(name, self.files[path])]), {}

    def kill(self):
        self.killed = True

    def remove(self, v=False, force=False):
        self.removed_with = {"v": v, "force": force}


class FakeClient:
    def __init__(self, container):
        self.container = container
        self.create_calls = []
        self.containers = self

    def create(self, image, **kwargs):
        self.create_calls.append((image, kwargs))
        return self.container


def run_with_fake(output="__none__", stdout=b"", stderr=b"", start_raises=None, wait_raises=None, expect=None):
    files = {}
    if output != "__none__" and output is not None:
        files["/io/run/output.json"] = json.dumps(output)
    container = FakeContainer(files, stdout, stderr, start_raises, wait_raises)
    client = FakeClient(container)
    run_with_fake.container = container
    run_with_fake.client = client
    if expect:
        with pytest.raises(expect):
            run_sandboxed(client, "img", COMMAND, [1], LIMITS)
        return None
    return run_sandboxed(client, "img", COMMAND, [1], LIMITS)


def test_create_uses_sandbox_settings():
    run_with_fake()
    kw = run_with_fake.client.create_calls[0][1]
    assert kw["network_mode"] == "none"
    assert kw["read_only"] is True
    assert kw["tmpfs"] == {"/tmp": "rw,size=1g"}
    assert kw["cap_drop"] == ["ALL"]
    assert kw["security_opt"] == ["no-new-privileges"]
    assert kw["mem_limit"] == "4g" and kw["nano_cpus"] == 2_000_000_000 and kw["pids_limit"] == 256
    assert kw["memswap_limit"] == "4g"
    assert [m["Target"] for m in kw["mounts"]] == ["/io"]
    assert kw["command"] == COMMAND


def test_input_copied_in_and_output_parsed():
    res = run_with_fake(output={"y": 2})
    path, data = run_with_fake.container.put_archive_calls[0]
    assert path == "/io"
    with tarfile.open(fileobj=io.BytesIO(data)) as tar:
        members = {m.name: m for m in tar.getmembers()}
        assert members["run"].isdir() and members["run"].mode == 0o777
        assert json.load(tar.extractfile("run/input.json")) == [1]
    assert res.output == {"y": 2}


def test_missing_output_file_gives_none():
    assert run_with_fake(output=None).output is None


def test_stdout_and_stderr_are_separate():
    res = run_with_fake(stdout=b"out\n", stderr=b"err\n")
    assert (res.stdout, res.stderr) == ("out", "err")


def test_container_removed_with_volume_even_on_error():
    run_with_fake(start_raises=RuntimeError("boom"), expect=RuntimeError)
    assert run_with_fake.container.removed_with == {"v": True, "force": True}


def test_timeout_kills_and_raises():
    import requests

    run_with_fake(wait_raises=requests.exceptions.ReadTimeout(), expect=SandboxTimeout)
    assert run_with_fake.container.killed is True
    assert run_with_fake.container.removed_with == {"v": True, "force": True}


def test_limits_from_env(monkeypatch):
    monkeypatch.setenv("MODEL_MEMORY_LIMIT", "512m")
    monkeypatch.setenv("MODEL_TIMEOUT_SECONDS", "5")
    lim = SandboxLimits.from_env()
    assert (lim.memory, lim.timeout_seconds, lim.cpus) == ("512m", 5, 2.0)


def test_read_image_files_never_starts_container():
    container = FakeContainer({"/app/README.md": "hi"})
    files = read_image_files(FakeClient(container), "img", ["/app/README.md", "/app/missing.json"])
    assert files == {"/app/README.md": "hi"}
    assert container.started is False and container.removed_with["v"] is True


def test_malformed_output_keeps_exit_code_and_logs():
    container = FakeContainer({"/io/run/output.json": '{"y": '}, stdout=b"o", stderr=b"killed")
    res = run_sandboxed(FakeClient(container), "img", COMMAND, [1], LIMITS)
    assert res.output is None and res.output_error.startswith("Invalid output.json")
    assert (res.stdout, res.stderr, res.exit_code) == ("o", "killed", 0)
    assert container.removed_with == {"v": True, "force": True}


def test_non_utf8_output_is_reported_not_raised():
    container = FakeContainer({"/io/run/output.json": "x"})
    container.get_archive = lambda path: (iter([make_tar_bytes("output.json", b"\xff\xfe")]), {})
    res = run_sandboxed(FakeClient(container), "img", COMMAND, [1], LIMITS)
    assert res.output is None and res.output_error is not None


def test_resolve_image_ref_prefers_id():
    assert resolve_image_ref({"image": "iris:1", "image_id": "sha256:abc"}) == "sha256:abc"


def test_resolve_image_ref_falls_back_to_tag(caplog):
    assert resolve_image_ref({"image": "iris:1"}) == "iris:1"
    assert "re-register" in caplog.text


def test_oom_killed_is_reported():
    container = FakeContainer(oom_killed=True)
    res = run_sandboxed(FakeClient(container), "img", COMMAND, [1], LIMITS)
    assert res.oom_killed is True and container.reloaded


def test_not_oom_killed_by_default():
    assert run_with_fake().oom_killed is False
