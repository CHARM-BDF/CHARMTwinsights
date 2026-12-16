"""Branch logic of _run_model_container, with run_sandboxed mocked (no Docker)."""

import pytest

from model_server import main
from model_server.sandbox import SandboxResult, SandboxTimeout

TWO_ARG = ["./predict", "/io/run/input.json", "/io/run/output.json"]
ONE_ARG = ["./predict", "/io/run/input.json"]


@pytest.fixture
def calls(monkeypatch):
    """Install a fake run_sandboxed that returns queued results; returns the call list."""
    class Calls(list):
        pass

    log = Calls()
    queue = []

    def fake(client, image_ref, command, input_data, limits, user=None):
        log.append(command)
        item = queue.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    monkeypatch.setattr(main, "run_sandboxed", fake)
    log.queue = queue
    return log


def res(output=None, stdout="", stderr="", exit_code=0, output_error=None, oom_killed=False):
    return SandboxResult(output, stdout, stderr, exit_code, output_error=output_error, oom_killed=oom_killed)


def test_output_written(calls):
    calls.queue.append(res(output=[{"y": 1}]))
    assert main._run_model_container("img", [1])["predictions"] == [{"y": 1}]
    assert calls == [TWO_ARG]


def test_legacy_stdout_fallback_at_exit_zero(calls):
    calls.queue.append(res(stdout='[{"y": 2}]'))
    assert main._run_model_container("img", [1])["predictions"] == [{"y": 2}]
    assert calls == [TWO_ARG]


def test_one_arg_retry_success(calls):
    calls.queue += [res(exit_code=1, stderr="Usage: predict <in>"), res(stdout='[{"y": 3}]')]
    assert main._run_model_container("img", [1])["predictions"] == [{"y": 3}]
    assert calls == [TWO_ARG, ONE_ARG]


def test_retry_failure_reports_both(calls):
    calls.queue += [res(exit_code=2, stderr="first err"), res(exit_code=1, stderr="second err")]
    with pytest.raises(Exception) as e:
        main._run_model_container("img", [1])
    msg = str(e.value)
    assert "code 2" in msg and "first err" in msg and "code 1" in msg and "second err" in msg
    assert len(calls) == 2


def test_retry_exit_zero_bad_stdout_reports_both(calls):
    calls.queue += [res(exit_code=2, stderr="first err"), res(stdout="not json", stderr="second err")]
    with pytest.raises(Exception) as e:
        main._run_model_container("img", [1])
    assert "first err" in str(e.value) and "second err" in str(e.value)


def test_output_error_no_retry(calls):
    calls.queue.append(res(exit_code=1, output_error="Invalid output.json: x", stderr="e"))
    with pytest.raises(Exception, match="Invalid output.json"):
        main._run_model_container("img", [1])
    assert len(calls) == 1


def test_nonzero_exit_with_output_no_retry(calls):
    calls.queue.append(res(output=[1], exit_code=1, stderr="boom"))
    with pytest.raises(Exception, match="code 1"):
        main._run_model_container("img", [1])
    assert len(calls) == 1


def test_oom_no_retry(calls):
    calls.queue.append(res(exit_code=137, oom_killed=True))
    with pytest.raises(Exception, match="exceeded memory limit"):
        main._run_model_container("img", [1])
    assert len(calls) == 1


def test_timeout_no_retry(calls):
    calls.queue.append(SandboxTimeout("t"))
    with pytest.raises(Exception, match="timed out"):
        main._run_model_container("img", [1])
    assert len(calls) == 1
