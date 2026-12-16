"""Run one model container in isolation, and read files out of an image."""

import io
import json
import logging
import os
import tarfile
from dataclasses import dataclass
from typing import Any

import docker
import docker.errors
import docker.types
import requests

logger = logging.getLogger(__name__)

RUN_DIR = "/io/run"


@dataclass
class SandboxLimits:
    memory: str
    cpus: float
    pids: int
    timeout_seconds: int
    tmp_size: str

    @classmethod
    def from_env(cls) -> "SandboxLimits":
        return cls(
            memory=os.getenv("MODEL_MEMORY_LIMIT", "4g"),
            cpus=float(os.getenv("MODEL_CPU_LIMIT", "2")),
            pids=int(os.getenv("MODEL_PIDS_LIMIT", "256")),
            timeout_seconds=int(os.getenv("MODEL_TIMEOUT_SECONDS", "600")),
            tmp_size=os.getenv("MODEL_TMP_SIZE", "1g"),
        )


@dataclass
class SandboxResult:
    output: Any | None
    stdout: str
    stderr: str
    exit_code: int
    # Set when output.json existed but was not valid UTF-8 JSON (output is then None).
    output_error: str | None = None
    # True when the kernel OOM-killed the container at its memory limit.
    oom_killed: bool = False


class SandboxTimeout(Exception):
    pass


def resolve_image_ref(model_doc: dict) -> str:
    """Image to run for a registered model: its pinned content ID, else its tag."""
    image_id = model_doc.get("image_id")
    if image_id:
        return image_id
    logger.warning(
        "Model %s has no pinned image ID; running by tag. Please re-register it.",
        model_doc["image"],
    )
    return model_doc["image"]


def _input_tar(input_data: Any) -> bytes:
    """Tar holding a world-writable run/ directory and run/input.json."""
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as tar:
        d = tarfile.TarInfo("run")
        d.type = tarfile.DIRTYPE
        d.mode = 0o777
        tar.addfile(d)
        payload = json.dumps(input_data).encode()
        f = tarfile.TarInfo("run/input.json")
        f.size = len(payload)
        f.mode = 0o644
        tar.addfile(f, io.BytesIO(payload))
    return buf.getvalue()


def _read_file(container, path: str) -> str | None:
    """Text of a file in the container, or None if it does not exist."""
    try:
        stream, _ = container.get_archive(path)
    except docker.errors.NotFound:
        return None
    with tarfile.open(fileobj=io.BytesIO(b"".join(stream))) as tar:
        member = next((m for m in tar.getmembers() if m.isfile()), None)
        if member is None:
            return None
        return tar.extractfile(member).read().decode()


def run_sandboxed(
    client,
    image_ref: str,
    command: list[str],
    input_data: Any,
    limits: SandboxLimits,
    user: str | None = None,
) -> SandboxResult:
    container = client.containers.create(
        image_ref,
        command=command,
        user=user,
        network_mode="none",
        read_only=True,
        tmpfs={"/tmp": f"rw,size={limits.tmp_size}"},
        cap_drop=["ALL"],
        security_opt=["no-new-privileges"],
        mem_limit=limits.memory,
        memswap_limit=limits.memory,  # no extra swap: the memory limit is the real limit
        nano_cpus=int(limits.cpus * 1_000_000_000),
        pids_limit=limits.pids,
        mounts=[docker.types.Mount(target="/io", source=None, type="volume")],
    )
    try:
        container.put_archive("/io", _input_tar(input_data))
        container.start()
        try:
            status = container.wait(timeout=limits.timeout_seconds)
        except (requests.exceptions.ReadTimeout, requests.exceptions.ConnectionError):
            container.kill()
            raise SandboxTimeout(f"Model exceeded {limits.timeout_seconds}s")
        container.reload()
        oom_killed = bool(container.attrs.get("State", {}).get("OOMKilled", False))
        stdout = container.logs(stdout=True, stderr=False).decode(errors="replace").strip()
        stderr = container.logs(stdout=False, stderr=True).decode(errors="replace").strip()
        exit_code = status.get("StatusCode", -1)
        try:
            text = _read_file(container, f"{RUN_DIR}/output.json")
            output = json.loads(text) if text is not None else None
        except ValueError as e:  # JSONDecodeError and UnicodeDecodeError
            return SandboxResult(None, stdout, stderr, exit_code,
                                 output_error=f"Invalid output.json: {e}", oom_killed=oom_killed)
        return SandboxResult(output, stdout, stderr, exit_code, oom_killed=oom_killed)
    finally:
        try:
            container.remove(v=True, force=True)
        except docker.errors.APIError:
            logger.exception("Failed to remove sandbox container")


def read_image_files(client, image_ref: str, paths: list[str]) -> dict[str, str]:
    """Read text files out of an image without ever starting it."""
    container = client.containers.create(image_ref, command=["true"])
    try:
        files = {}
        for path in paths:
            text = _read_file(container, path)
            if text is not None:
                files[path] = text
        return files
    finally:
        container.remove(v=True, force=True)
