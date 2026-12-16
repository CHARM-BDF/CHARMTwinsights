# Model Sandboxing and Data Privacy Classes Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Run hosted models in an isolated sandbox (no network, per-run I/O, read-only root, resource limits, pinned images) and record a data privacy class on every imported or generated patient.

**Architecture:** The model server stops sharing a scratch volume with model containers. Each run creates its own container with an anonymous `/io` volume, copies the input into `/io/run` with `put_archive`, runs with `network_mode="none"` and a read-only root, and copies the output out with `get_archive`. Registration records the image ID and runs use it. Privacy classes extend the existing `urn:charm:datatype` tag: the Synthea service writes the new codes, the old codes are read as aliases, and the statistics service reports a normalized class.

**Tech Stack:** Python 3, FastAPI, docker-py 7.1, pytest; HAPI FHIR tags; Vue 3 (guided UI); bash CI scripts.

**Spec:** `docs/design/C3.Y3.D3m/twinsight-requirements-architecture.md` — requirement A4, Section 7.3 (data classification) and Section 7.7 (contributed code).

## Global Constraints

- Privacy tag system: `urn:charm:datatype` (unchanged).
- Privacy classes, exactly: `synthetic-simulated`, `synthetic-learned`, `real-deidentified`, `real-identifiable`.
- Legacy codes are aliases, never rewritten in stored data: `synthetic` → `synthetic-simulated`, `external` → `real-deidentified`.
- Untagged or unrecognized stored codes read as `real-identifiable`.
- Import with no class given is tagged `real-identifiable` (user decision). Class input is case- and whitespace-insensitive; an unknown value is rejected with HTTP 400.
- Synthea generation is tagged `synthetic-simulated`.
- Model containers: `network_mode="none"`, `read_only=True`, writable tmpfs at `/tmp`, writable per-run volume at `/io` whose working directory `/io/run` is created world-writable (mode `0o777`), `cap_drop=["ALL"]`, `security_opt=["no-new-privileges"]`.
- Model resource defaults (our call, overridable by env): `MODEL_MEMORY_LIMIT=4g`, `MODEL_CPU_LIMIT=2`, `MODEL_PIDS_LIMIT=256`, `MODEL_TIMEOUT_SECONDS=600`, `MODEL_TMP_SIZE=1g`.
- Model invocation contract: `./predict /io/run/input.json /io/run/output.json` (models receive both paths as arguments); legacy models that print JSON to stdout instead of writing the output file still work.
- No container is ever started to read files from an image; metadata extraction reads from a created-but-never-started container.

## Review Focus

- **Image that runs as a non-root user** must still be able to write `/io/run/output.json`. Test: `test_non_root_user_can_write_output` (Task 1).
- **Model that hangs** must be killed at the timeout, its container and volume removed, and the caller given a clear error. Test: `test_timeout_kills_and_cleans_up` (Task 1).
- **Models registered before this change** (Mongo documents without `image_id`) must still run, by tag, with a logged warning. Test: `test_resolve_image_ref_falls_back_to_tag` (Task 3).
- **Legacy and messy class input** (`"External"`, `" synthetic "`) must normalize, not be rejected. Test: `test_normalize_accepts_aliases_case_and_whitespace` (Task 4).
- **Cohorts stored with the legacy `synthetic` code** (including the bundled sample dataset) must still be recognized as synthetic by cohort listing. Test: `test_is_synthetic_recognizes_legacy_code` (Task 4).

---

### Task 1: Sandboxed container runner

**Files:**

- Create: `app/model_server/model_server/sandbox.py`
- Test: `app/model_server/tests/test_sandbox.py` (fake docker client, no daemon)
- Test: `app/model_server/tests/test_sandbox_docker.py` (real daemon; skipped when Docker is unavailable)

**Interfaces:**

- Produces:
  - `SandboxLimits` dataclass: `memory: str`, `cpus: float`, `pids: int`, `timeout_seconds: int`, `tmp_size: str`; `SandboxLimits.from_env() -> SandboxLimits` reading the env names and defaults in Global Constraints.
  - `SandboxResult` dataclass: `output: Any | None` (parsed `/io/run/output.json`, or `None` if absent), `stdout: str`, `stderr: str`, `exit_code: int`.
  - `SandboxTimeout(Exception)`.
  - `run_sandboxed(client, image_ref: str, command: list[str], input_data: Any, limits: SandboxLimits, user: str | None = None) -> SandboxResult`.
  - `read_image_files(client, image_ref: str, paths: list[str]) -> dict[str, str]` — path → text for each path that exists in the image; missing paths are omitted.

Both test files use `LIMITS = SandboxLimits(memory="4g", cpus=2.0, pids=256, timeout_seconds=600, tmp_size="1g")`.

- [ ] **Step 1: Write the failing unit tests** in `test_sandbox.py`, using a fake client that records `containers.create` kwargs and returns a fake container (`put_archive`, `start`, `wait`, `logs`, `get_archive`, `kill`, `remove` recorded):

```python
def test_create_uses_sandbox_settings():
    kw = run_with_fake()  # helper: run_sandboxed(fake, "img", ["./predict", "/io/run/input.json", "/io/run/output.json"], [1], LIMITS)
    assert kw["network_mode"] == "none"
    assert kw["read_only"] is True
    assert kw["tmpfs"] == {"/tmp": "rw,size=1g"}
    assert kw["cap_drop"] == ["ALL"]
    assert kw["security_opt"] == ["no-new-privileges"]
    assert kw["mem_limit"] == "4g" and kw["nano_cpus"] == 2_000_000_000 and kw["pids_limit"] == 256
    assert [m["Target"] for m in kw["mounts"]] == ["/io"]

def test_input_copied_in_and_output_parsed():
    # fake get_archive returns a tar holding output.json = {"y": 2}
    res = run_with_fake(output={"y": 2})
    assert fake_container.put_archive_calls[0][0] == "/io"   # tar contains run/ (mode 0o777) and run/input.json
    assert res.output == {"y": 2}

def test_missing_output_file_gives_none():
    assert run_with_fake(output=None).output is None

def test_stdout_and_stderr_are_separate():
    res = run_with_fake(stdout=b"out\n", stderr=b"err\n")
    assert (res.stdout, res.stderr) == ("out", "err")

def test_container_removed_with_volume_even_on_error():
    run_with_fake(start_raises=RuntimeError("boom"), expect=RuntimeError)
    assert fake_container.removed_with == {"v": True, "force": True}

def test_limits_from_env(monkeypatch):
    monkeypatch.setenv("MODEL_MEMORY_LIMIT", "512m"); monkeypatch.setenv("MODEL_TIMEOUT_SECONDS", "5")
    lim = SandboxLimits.from_env()
    assert (lim.memory, lim.timeout_seconds, lim.cpus) == ("512m", 5, 2.0)

def test_read_image_files_never_starts_container():
    files = read_image_files(fake_with_files({"/app/README.md": "hi"}), "img", ["/app/README.md", "/app/missing.json"])
    assert files == {"/app/README.md": "hi"}
    assert fake_container.started is False and fake_container.removed_with["v"] is True
```

- [ ] **Step 2: Run them to verify they fail**

Run: `cd app/model_server && poetry run pytest tests/test_sandbox.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'model_server.sandbox'`

- [ ] **Step 3: Implement `sandbox.py`**

`run_sandboxed`: `containers.create(image_ref, command=command, user=user, mounts=[docker.types.Mount(target="/io", source=None, type="volume")], ...)` with the settings above; `put_archive("/io", tar)` where the tar holds directory `run` (mode `0o777`, so non-root images can write) and `run/input.json` (Docker refuses `put_archive` to a non-volume path when the root is read-only, and cannot change the mode of `/io` itself); `start()`; `wait(timeout=limits.timeout_seconds)` — on `requests.exceptions.ReadTimeout` or `ConnectionError`, `kill()` and raise `SandboxTimeout(f"Model exceeded {n}s")`; read logs with `logs(stdout=True, stderr=False)` and `logs(stdout=False, stderr=True)`, stripped; `get_archive("/io/run/output.json")` → parse JSON, `docker.errors.NotFound` → `None`; always `remove(v=True, force=True)` in `finally`. `read_image_files`: `containers.create(image_ref, command=["true"])`, `get_archive` each path, skip `NotFound`, always remove.

- [ ] **Step 4: Run unit tests to verify they pass**

Run: `cd app/model_server && poetry run pytest tests/test_sandbox.py -v`
Expected: PASS

- [ ] **Step 5: Write the Docker integration tests** in `test_sandbox_docker.py`, module-level `pytest.skip` unless `docker.from_env().ping()` succeeds; image `alpine:3.20`:

```python
def test_no_network():
    r = run_sandboxed(c, "alpine:3.20", ["sh", "-c", "wget -q -T 3 -O- http://1.1.1.1"], [], LIMITS)
    assert r.exit_code != 0

def test_root_filesystem_is_read_only():
    r = run_sandboxed(c, "alpine:3.20", ["sh", "-c", "touch /etc/x"], [], LIMITS)
    assert r.exit_code != 0

def test_tmp_and_io_are_writable_and_output_returned():
    r = run_sandboxed(c, "alpine:3.20", ["sh", "-c", "touch /tmp/x && cp /io/run/input.json /io/run/output.json"], {"a": 1}, LIMITS)
    assert r.exit_code == 0 and r.output == {"a": 1}

def test_non_root_user_can_write_output():
    r = run_sandboxed(c, "alpine:3.20", ["sh", "-c", "echo 1 > /io/run/output.json"], [], LIMITS, user="nobody")
    assert r.output == 1

def test_timeout_kills_and_cleans_up():
    before = {x.id for x in c.containers.list(all=True)}
    with pytest.raises(SandboxTimeout):
        run_sandboxed(c, "alpine:3.20", ["sleep", "60"], [], replace(LIMITS, timeout_seconds=2))
    assert {x.id for x in c.containers.list(all=True)} == before
```

- [ ] **Step 6: Run integration tests**

Run: `cd app/model_server && poetry run pytest tests/test_sandbox_docker.py -v`
Expected: 5 passed (or all skipped with "Docker not available").

- [ ] **Step 7: Commit**

```bash
git add app/model_server/model_server/sandbox.py app/model_server/tests/test_sandbox.py app/model_server/tests/test_sandbox_docker.py
git commit -m "feat(model-server): sandboxed container runner"
```

### Task 2: Run models and extract metadata through the sandbox

**Files:**

- Modify: `app/model_server/model_server/main.py` — `_run_model_container` (lines 94–263) and `_extract_container_metadata` (lines 265–397)
- Modify: `app/docker-compose.yml` — remove the `shared_tmp` volume, its mount on `model_server` (line 144) and the comment at line 164
- Modify: `model-templates/README.md` — runtime contract section

**Interfaces:**

- Consumes: `run_sandboxed`, `read_image_files`, `SandboxLimits.from_env`, `SandboxTimeout` (Task 1).
- Produces: `_run_model_container(image_ref: str, input_data: Any, model_metadata: dict | None = None) -> dict` returning `{"predictions", "stdout", "stderr", "model_logs": {"session_id"}}` — same keys as today, so `/predict` and registration are unchanged.

- [ ] **Step 1: Rewrite `_run_model_container`** to call `run_sandboxed(client, image_ref, ["./predict", "/io/run/input.json", "/io/run/output.json"], input_data, LIMITS)` once. Input and output schema validation stay as they are. If `result.output is None` and `exit_code == 0`, parse `result.stdout` as JSON (legacy models); otherwise a missing output is an error carrying `stderr`. A non-zero exit is an error carrying `stderr`. `SandboxTimeout` becomes `Exception("Model timed out after Ns")`. Delete the stdout/stderr line-splitting heuristic and all `/shared-tmp` paths. `LIMITS = SandboxLimits.from_env()` at module level.

- [ ] **Step 2: Rewrite `_extract_container_metadata`** as one `read_image_files(client, image, ["/app/README.md", "/app/examples.json", "/app/input_schema.yaml", "/app/input_schema.json", "/app/output_schema.yaml", "/app/output_schema.json"])` call, mapping results to the same `readme`, `examples` (parsed JSON), `input_schema`, `output_schema` keys, with YAML preferred over JSON as today.

- [ ] **Step 3: Remove `shared_tmp`** from `app/docker-compose.yml` and confirm nothing else references it.

Run: `git grep -n -E "shared.tmp|shared_tmp" -- app ci`
Expected: no output

- [ ] **Step 4: Document the runtime contract** in `model-templates/README.md`: models run without network access; only `/io/run` and `/tmp` are writable; `predict` receives the input path (`/io/run/input.json`) and the output path (`/io/run/output.json`) as arguments and must write its output to the second; anything needed at runtime (weights, packages) must be baked into the image; default limits and the env vars that change them.

- [ ] **Step 5: Run the end-to-end model checks** (builds the stack and runs every built-in model through registration and `/predict`)

Run: `./ci/run.sh model-validation`
Expected: exits 0. If a built-in model fails because it writes outside `/io/run` or `/tmp` or needs the network, fix the model image (e.g. set `HOME=/tmp` or a cache dir under `/tmp` in its Dockerfile), not the sandbox.

- [ ] **Step 6: Commit**

```bash
git add app/model_server/model_server/main.py app/docker-compose.yml model-templates/README.md
git commit -m "feat(model-server): run models in the sandbox; drop shared scratch volume"
```

### Task 3: Pin models to their image ID

**Files:**

- Modify: `app/model_server/model_server/sandbox.py`
- Modify: `app/model_server/model_server/main.py` — `_register_model_internal` (stores the ID, test-runs by ID) and `predict` (runs by ID)
- Test: `app/model_server/tests/test_sandbox.py`

**Interfaces:**

- Note: locally built images have no registry digest, so "digest-pinned" (Section 7.7) is implemented with the image's content ID (`sha256:…`), which identifies the exact image the same way.
- Produces: `resolve_image_ref(model_doc: dict) -> str` in `sandbox.py` — returns `model_doc["image_id"]` when present, else `model_doc["image"]` and logs a warning naming the image and saying to re-register.

- [ ] **Step 1: Write the failing tests**

```python
def test_resolve_image_ref_prefers_id():
    assert resolve_image_ref({"image": "iris:1", "image_id": "sha256:abc"}) == "sha256:abc"

def test_resolve_image_ref_falls_back_to_tag(caplog):
    assert resolve_image_ref({"image": "iris:1"}) == "iris:1"
    assert "re-register" in caplog.text
```

- [ ] **Step 2: Run to verify they fail**

Run: `cd app/model_server && poetry run pytest tests/test_sandbox.py -k resolve -v`
Expected: FAIL with `ImportError: cannot import name 'resolve_image_ref'`

- [ ] **Step 3: Implement** `resolve_image_ref`; in `_register_model_internal` set `image_id = client.images.get(image).id`, test-run with it, and store it in the Mongo document; in `predict` run `_run_model_container(resolve_image_ref(m), input, m)`. If Docker reports the pinned ID missing, return 500 with "Registered image is no longer present; re-register the model".

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd app/model_server && poetry run pytest tests -v`
Expected: PASS (Docker tests pass or skip)

- [ ] **Step 5: Verify end to end**

Run: `./ci/run.sh model-validation`
Expected: exits 0

- [ ] **Step 6: Commit**

```bash
git add app/model_server/model_server/sandbox.py app/model_server/model_server/main.py app/model_server/tests/test_sandbox.py
git commit -m "feat(model-server): pin registered models to their image ID"
```

### Task 4: Privacy class vocabulary and tagging on write

**Files:**

- Create: `app/synthea_server/synthea-pyserver/privacy.py`
- Modify: `app/synthea_server/synthea-pyserver/main.py` — `ALLOWED_DATATYPES` and `validate_datatype` (lines 51–52, 398–410), `upsert_group` group tag (line 996), generation `tagset` (line 1285), cohort listing check (line 1816), `ExternalFHIRRequest.datatype` (line 2941), external import validation, tagset and response (lines 2985–3023, 3121)
- Test: `app/synthea_server/synthea-pyserver/tests/test_privacy.py`

**Interfaces:**

- Produces (`privacy.py`):
  - `PRIVACY_TAG_SYSTEM = "urn:charm:datatype"`
  - `PRIVACY_CLASSES: tuple[str, ...]` — the four classes, in Global Constraints order
  - `LEGACY_ALIASES = {"synthetic": "synthetic-simulated", "external": "real-deidentified"}`
  - `DEFAULT_IMPORT_CLASS = "real-identifiable"`
  - `GENERATED_CLASS = "synthetic-simulated"`
  - `normalize_privacy_class(value: str | None) -> str` — `None`/blank → `DEFAULT_IMPORT_CLASS`; strips, lowercases, maps aliases; raises `ValueError("Invalid privacy class '<value>'. Must be one of: <classes>")` otherwise
  - `is_synthetic(code: str | None) -> bool` — true for `synthetic-*` classes and the legacy `synthetic` code

- [ ] **Step 1: Write the failing tests**

```python
def test_normalize_accepts_classes():
    for c in PRIVACY_CLASSES:
        assert normalize_privacy_class(c) == c

def test_normalize_accepts_aliases_case_and_whitespace():
    assert normalize_privacy_class("External") == "real-deidentified"
    assert normalize_privacy_class(" synthetic ") == "synthetic-simulated"

def test_normalize_defaults_to_real_identifiable():
    assert normalize_privacy_class(None) == normalize_privacy_class("") == "real-identifiable"

def test_normalize_rejects_unknown():
    with pytest.raises(ValueError, match="Invalid privacy class 'invalid-type'"):
        normalize_privacy_class("invalid-type")

def test_is_synthetic_recognizes_legacy_code():
    assert is_synthetic("synthetic") and is_synthetic("synthetic-learned")
    assert not is_synthetic("real-deidentified") and not is_synthetic(None)
```

- [ ] **Step 2: Run to verify they fail**

Run: `cd app/synthea_server && poetry run pytest synthea-pyserver/tests/test_privacy.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'privacy'`

- [ ] **Step 3: Implement `privacy.py`**, then use it in `main.py`: `ExternalFHIRRequest.datatype: str | None = None` with a description listing the four classes and the aliases; external import normalizes it (`ValueError` → HTTP 400 with the message), tags with the normalized code and returns it as `datatype`; generation and `upsert_group` use `GENERATED_CLASS`; cohort listing uses `is_synthetic(code)`. Remove `ALLOWED_DATATYPES` and `validate_datatype`.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd app/synthea_server && poetry run pytest -v`
Expected: PASS (including the existing `test_external_import.py`)

- [ ] **Step 5: Commit**

```bash
git add app/synthea_server/synthea-pyserver/privacy.py app/synthea_server/synthea-pyserver/main.py app/synthea_server/synthea-pyserver/tests/test_privacy.py
git commit -m "feat(synthea): tag patients with data privacy classes"
```

### Task 5: Ingest API, guided UI and CI for privacy classes

**Files:**

- Modify: `app/router/router/routers/ingestion.py` — `datatype` field (lines 126–132) and the "Tags Applied" docstring (line 163)
- Modify: `app/vueapp_guided/src/flows/IngestionFlow.vue` — class select (lines 121–122) and default (line 246)
- Modify: `ci/external_fhir_ingestion_validation.sh` — response assertion (line 164) plus a new no-class case

**Interfaces:**

- Consumes: the class codes and alias behaviour from Task 4 (the router forwards the value; the Synthea service validates it).

- [ ] **Step 1: Update the router model**: `datatype: Optional[str] = Field(None, description=...)` naming the four classes, the two aliases and the `real-identifiable` default; docstring says `urn:charm:datatype` carries the data privacy class.

- [ ] **Step 2: Update the guided UI select** to offer the four classes with `real-identifiable` selected by default.

- [ ] **Step 3: Update the CI script**: the existing `datatype: "external"` request now expects `.datatype == "real-deidentified"` in the response; add a request with no `datatype` that expects `.datatype == "real-identifiable"` and a Patient carrying tag `urn:charm:datatype|real-identifiable`. The invalid-type case still expects HTTP 400.

- [ ] **Step 4: Run the ingestion checks**

Run: `./ci/run.sh synthetic-fhir-validation`
Expected: exits 0 (this target runs `external_fhir_ingestion_validation.sh`)

- [ ] **Step 5: Build the guided UI**

Run: `cd app/vueapp_guided && npm ci && npm run build`
Expected: build succeeds

- [ ] **Step 6: Commit**

```bash
git add app/router/router/routers/ingestion.py app/vueapp_guided/src/flows/IngestionFlow.vue ci/external_fhir_ingestion_validation.sh
git commit -m "feat(ingest): expose data privacy classes in API, UI and CI"
```

### Task 6: Read privacy classes in the statistics service

**Files:**

- Create: `app/stat_server_py/pyserver/privacy.py`
- Modify: `app/stat_server_py/pyserver/twins.py` — `patient_tags` (lines 182–190)
- Modify: `app/stat_server_py/pyserver/export.py` — `demo_cols` and row (lines 319–335)
- Test: `app/stat_server_py/tests/test_twins.py`, `app/stat_server_py/tests/test_export.py` (existing `check()` script style)

**Interfaces:**

- Produces: `privacy_class_of(code: str | None) -> str` — known class → itself; legacy alias → mapped class; `None` or unknown → `"real-identifiable"`. Constants match Task 4's (a comment in each file says to keep them in sync).
- `patient_tags` returns `{"cohort_ids", "datatype", "privacy_class"}` — `datatype` stays the raw code, so existing consumers are unaffected.

- [ ] **Step 1: Add the failing checks**

```python
check("legacy synthetic tag", t["privacy_class"] == "synthetic-simulated")      # test_twins.py, existing tagged patient
check("untagged patient", patient_tags({"meta": {}})["privacy_class"] == "real-identifiable")
check("unknown code", privacy_class_of("mystery") == "real-identifiable")
check("privacy_class column", header.index("privacy_class") == header.index("datatype") + 1)   # test_export.py, flat CSV header row
```

Update the existing `check("tags parsed", ...)` expectation to include `"privacy_class": "synthetic-simulated"`.

- [ ] **Step 2: Run to verify they fail**

Run: `python3 app/stat_server_py/tests/test_twins.py && python3 app/stat_server_py/tests/test_export.py`
Expected: FAIL on the new checks

- [ ] **Step 3: Implement** `privacy.py`, add `privacy_class` to `patient_tags`, and add a `privacy_class` column after `datatype` in the flat export.

- [ ] **Step 4: Run to verify they pass**

Run: `python3 app/stat_server_py/tests/test_twins.py && python3 app/stat_server_py/tests/test_export.py`
Expected: all checks pass

- [ ] **Step 5: Commit**

```bash
git add app/stat_server_py/pyserver/privacy.py app/stat_server_py/pyserver/twins.py app/stat_server_py/pyserver/export.py app/stat_server_py/tests/test_twins.py app/stat_server_py/tests/test_export.py
git commit -m "feat(stats): report normalized privacy class on patients"
```
