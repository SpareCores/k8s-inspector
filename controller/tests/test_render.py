"""Rendering into the sc-inspector-data tree. Golden files are real sc-inspector-data files (hcloud/cax31 variant 0,
aws/t4g.medium stressnglongrun truncated to three samples, azure metas): the rendered files must equal them."""

import json
import shutil
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from k8s_inspector import render
from k8s_inspector.model import (
    AttemptStatus,
    BenchmarkRun,
    CapacityType,
    Manifest,
    ManifestObject,
    NodeFacts,
    RunKey,
    RunSpec,
    RunStatus,
    TaskDef,
    TaskOutcome,
    TaskState,
    TaskStatus,
    Verification,
)

FIXTURES = Path(__file__).parent / "fixtures" / "publish"
GOLDEN = FIXTURES / "hcloud_cax31" / "0"
RUN = RunKey("hcloud", "cax31", datetime(2026, 9, 29).date(), "r20260929t1257-abcd")


def task_def(name: str, **kwargs) -> TaskDef:
    return TaskDef(name=name, image="img:main", command=None, timeout=timedelta(minutes=30), **kwargs)


def golden_input(name: str, task: TaskDef, root: Path = GOLDEN, **status_extra) -> render.RenderInput:
    """RenderInput whose status.json is the golden legacy meta (as the runner would have written it)."""
    meta = json.loads((root / name / "meta.json").read_text())
    meta.pop("outputs")
    read = lambda n: (root / name / n).read_bytes() if (root / name / n).exists() else b""  # noqa: E731
    return render.RenderInput(
        run=RUN,
        task=task,
        key=name,
        status={**meta, "run_id": RUN.run_id, **status_extra},
        stdout=read("stdout"),
        stderr=read("stderr"),
    )


def tree_file(tree: Path, task: str, name: str, variant: int = 0) -> Path:
    return tree / "data" / "hcloud" / "cax31" / str(variant) / task / name


def assert_same_file(tree: Path, task: str, name: str, root: Path = GOLDEN) -> None:
    assert tree_file(tree, task, name).read_bytes() == (root / task / name).read_bytes()


# ---------------------------------------------------------------- meta.json


@pytest.mark.parametrize(
    "path",
    [
        FIXTURES / "metas" / "azure_precheck_minus3.json",  # has region
        FIXTURES / "metas" / "azure_no_node_minus1.json",  # quotes in error_msg, no region key
        GOLDEN / "geekbench" / "meta.json",
    ],
)
def test_dump_meta_equals_legacy_bytes(path):
    text = path.read_text()
    meta = json.loads(text)
    dumped = render.dump_meta(meta)
    if "region" in meta:
        assert dumped == text
    else:  # the legacy `Meta` model writes `spot` and `region` always, older files lack them
        assert dumped.startswith(text[: text.index('"outputs"')])
        assert {k: v for k, v in json.loads(dumped).items() if k in meta} == meta


def test_status_of_a_run_that_never_got_a_node_has_no_capacity_type():
    t0 = datetime(2026, 11, 20, 9, 30, tzinfo=UTC)
    run = BenchmarkRun(
        name="n",
        namespace="inspector",
        uid="u",
        resource_version="1",
        created=t0,
        spec=RunSpec(vendor="oci", sku="VM.Standard.E5.Flex.2-16", run_id="r1"),
        status=RunStatus(attempts=[AttemptStatus(n=1), AttemptStatus(n=2)]),
    )
    task = TaskStatus(name="geekbench", state=TaskState.DONE, start=t0, end=t0, exit_code=-1, error_msg="x")
    status = render.build_status(
        run, task, task_hash="h", outcome=None, verification=None, node=None, attempt=run.status.attempts[1]
    )
    assert (status["spot"], status["capacity_type"], status["spot_attempts"]) == (None, None, 0)


def test_status_meta_roundtrip_has_legacy_fields_first_then_added():
    meta = render.meta_from_status({"start": "2026-01-01T00:00:00", "exit_code": 0, "pod": "ignored", "run_id": "r1"})
    assert list(meta) == list(render.LEGACY_META_FIELDS) + list(render.ADDED_META_FIELDS)
    assert meta["outputs"] == [] and meta["start_retries"] == 0 and meta["run_id"] == "r1" and "pod" not in meta
    text = render.dump_meta(meta)
    assert text.startswith('{"start":"2026-01-01T00:00:00","end":null,"exit_code":0,')
    assert not text.endswith("\n")


def test_artifact_fields_are_in_meta_only_when_the_task_waited_for_artifacts():
    base = {"start": "2026-01-01T00:00:00", "exit_code": 0}
    assert not {"artifact_wait_s", "artifact_mb_s"} & render.meta_from_status({**base, "artifact_wait_s": None}).keys()
    meta = render.meta_from_status({**base, "artifact_wait_s": 12.5, "artifact_mb_s": 80.0})
    assert list(meta)[-2:] == ["artifact_wait_s", "artifact_mb_s"] and meta["artifact_mb_s"] == 80.0


def test_iso_is_legacy_naive_utc_and_omits_zero_fraction():
    micro = datetime(2026, 11, 20, 12, 0, 44, 123456, tzinfo=UTC)
    assert render._iso(micro) == "2026-11-20T12:00:44.123456"
    assert render._iso(micro.replace(microsecond=0)) == "2026-11-20T12:00:44"  # as Python's isoformat() does
    assert render._iso(None) is None


def test_build_status():
    t0 = datetime(2026, 11, 20, 9, 30, 0, 123456, tzinfo=UTC)
    run = BenchmarkRun(
        name="n",
        namespace="inspector",
        uid="u",
        resource_version="1",
        created=t0,
        spec=RunSpec(vendor="oci", sku="VM.Standard.E5.Flex.2-16", run_id="r20261120t0930-3f9c"),
        status=RunStatus(
            region="eu-frankfurt-1",
            zone="AD-1",
            price_per_hour="0.0337",
            attempts=[
                AttemptStatus(n=1, capacity_type=CapacityType.SPOT),
                AttemptStatus(n=2, capacity_type=CapacityType.SPOT),
            ],
        ),
    )
    task = TaskStatus(
        name="geekbench", state=TaskState.DONE, attempt=1, start=t0, end=t0 + timedelta(hours=1), exit_code=-4,
        error_msg="SPOT_INTERRUPTED",
    )  # fmt: skip
    manifest = Manifest("geekbench", True, (ManifestObject("stdout", "put", 10), ManifestObject("stderr", "put", 0)))
    node = NodeFacts("node-1", "oci.VM", "amd64", t0, 1, node_os="Ubuntu", kubelet="v1.34", runtime="containerd://2.1")
    status = render.build_status(
        run,
        task,
        task_hash="h",
        outcome=TaskOutcome("geekbench", -4, version="6.7", kernel_version="6.8", nice=-20),
        verification=Verification("geekbench", True, manifest),
        node=node,
        attempt=run.status.attempts[0],
        image="ghcr.io/x@sha256:1",
        pod="p-a1-07-geekbench",
    )
    assert status["start"] == "2026-11-20T09:30:00.123456" and status["end"] == "2026-11-20T10:30:00.123456"
    assert (status["stdout_bytes"], status["stderr_bytes"], status["version"]) == (10, 0, "6.7")
    assert (status["spot"], status["capacity_type"], status["spot_attempts"]) == (True, "spot", 1)
    assert (status["region"], status["zone"], status["price"]) == ("eu-frankfurt-1", "AD-1", "0.0337")
    assert (status["node"], status["reason"], status["upload_ok"], status["pod"]) == (
        "node-1", "SPOT_INTERRUPTED", True, "p-a1-07-geekbench",
    )  # fmt: skip
    assert status["runtime"] == "containerd://2.1" and status["image"].endswith("sha256:1")
    assert status["nice"] == -20
    meta = render.meta_from_status(status)
    assert meta["run_id"] == "r20261120t0930-3f9c" and "pod" not in meta and meta["exit_code"] == -4
    assert meta["nice"] == -20
    json.dumps(status)  # JSON-serialisable


# ---------------------------------------------------------------- golden task renders


def test_raw_geekbench_and_meta(tmp_path):
    inp = golden_input("geekbench", task_def("geekbench", transforms=("raw", "fetch_geekbench_results")))
    written = render.render_task(tmp_path, "hcloud", "cax31", 0, inp)
    for name in ("stdout", "stderr", "results.json"):
        assert_same_file(tmp_path, "geekbench", name)
    golden = (GOLDEN / "geekbench" / "meta.json").read_text()
    ours = tree_file(tmp_path, "geekbench", "meta.json").read_text()
    # legacy fields identical (the golden predates `region`), added fields appended, outputs derived
    ours_meta, golden_meta = json.loads(ours), json.loads(golden)
    assert {k: ours_meta[k] for k in golden_meta} == golden_meta
    assert ours_meta["outputs"] == ["stdout", "stderr", "results.json"] and ours_meta["run_id"] == RUN.run_id
    assert ours.startswith(golden[:-1].rsplit(',"spot"', 1)[0])
    assert tree_file(tmp_path, "geekbench", "meta.json") in written


def test_openssl_and_stressnglongrun_parsers(tmp_path):
    render.render_task(tmp_path, "hcloud", "cax31", 0, golden_input("openssl", task_def("openssl", parse="openssl")))
    assert_same_file(tmp_path, "openssl", "parsed.json")
    stress_root = FIXTURES / "stressnglongrun_t4g" / "0"
    inp = golden_input("stressnglongrun", task_def("stressnglongrun", parse="stressnglongrun"), stress_root)
    render.render_task(tmp_path, "hcloud", "cax31", 0, inp)
    assert_same_file(tmp_path, "stressnglongrun", "parsed.csv", stress_root)  # CRLF rows like the csv module


def test_dmidecode_parser(tmp_path):
    for module in ("dmiparser", "dateparser", "fastnumbers"):
        pytest.importorskip(module)
    inp = golden_input("dmidecode", task_def("dmidecode", parse="dmidecode"))
    render.render_task(tmp_path, "hcloud", "cax31", 0, inp)
    assert_same_file(tmp_path, "dmidecode", "parsed.json")


def test_lstopo_style_matches_legacy():
    raw = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="10"><rect class="PU" x="0"/>'
        '<text class="L2">a &amp; b</text><line x1="0"/></svg>'
    )
    # output of sc-inspector's parse.style_lstopo_svg_file for the same input
    expected = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="10"><style>\n'
        "        text { pointer-events: none; font-family: ui-monospace, monospace; }\n"
        "        rect { transition: stroke-width 0.15s ease, filter 0.15s ease; }\n"
        "        rect:hover {\n"
        "            stroke: #a7f3d0;\n"
        "            stroke-width: 2;\n"
        "            filter: brightness(1.2);\n"
        "            cursor: pointer;\n"
        "        }\n"
        '    </style><rect class="PU" x="0" stroke="#34d399" fill="#ffffff" data-description="Processing unit" />'
        '<text class="L2" font-family="ui-monospace, monospace" fill="#ffffff">a &amp; b</text>'
        '<line x1="0" stroke="#34d399" /></svg>'
    )
    assert render._style_lstopo_svg(raw) == expected


def test_lstopo_style_colors_group_boxes():
    # lstopo's default Group fill is lime (rgb(231,255,181)) with black text: themed like Package instead
    raw = (
        '<svg xmlns="http://www.w3.org/2000/svg"><rect class="Group0" fill="rgb(231,255,181)"/>'
        '<text class="Group1" fill="rgb(0,0,0)">Group1</text></svg>'
    )
    styled = render._style_lstopo_svg(raw)
    assert '<rect class="Group0" fill="#082f49" stroke="#34d399" />' in styled
    assert '<text class="Group1" fill="#ffffff" font-family="ui-monospace, monospace">' in styled


@pytest.mark.skipif(shutil.which("lstopo") is None, reason="needs the hwloc lstopo binary")
def test_lstopo_renders_styled_svg(tmp_path):
    # The exact SVG depends on the hwloc version (the golden file is from the sc-inspector image).
    inp = golden_input("lstopo", task_def("lstopo", parse="lstopo"))
    render.render_task(tmp_path, "hcloud", "cax31", 0, inp)
    svg = tree_file(tmp_path, "lstopo", "lstopo.svg").read_text()
    assert svg.startswith("<svg") and "ui-monospace" in svg and "pointer-events: none" in svg


def test_geekbench_html_fallback(monkeypatch):
    pytest.importorskip("lxml")
    rows = "".join(
        f'<tr><td class="name">{n}</td><td class="score">{i}<span class="description">{i} MB/sec</span></td></tr>'
        for i, n in enumerate(render.GEEKBENCH_BENCHMARKS, start=1)
    )
    page = "".join(
        f'<div class="heading"><h3>{t}</h3></div><div class="table-wrapper"><table>'
        f'<tr><th class="score"> 1234 </th></tr>{rows}</table></div>'
        for t in render.GEEKBENCH_TABLES
    )
    monkeypatch.setattr(render, "_fetch_text", lambda url: f"<html><body>{page}</body></html>")
    out = render.geekbench_results(b'see "https://browser.geekbench.com/v6/cpu/123" ok', b"no document")
    results = json.loads(out)
    assert results["Single-Core Performance"]["Score"] == {"score": 1234}
    assert results["Multi-Core Performance"]["Clang"] == {"score": 6, "description": "6 MB/sec"}
    assert render.geekbench_results(b"no url", b"") is None


# ---------------------------------------------------------------- policy: failures, stale, schedule, variants


def plain_input(task="lscpu", exit_code=0, start="2026-10-01T10:00:00", run_id="r1", stdout=b"out", **extra):
    status = {"start": start, "end": "2026-10-01T10:05:00", "exit_code": exit_code, "task_hash": "h", "run_id": run_id}
    return render.RenderInput(
        run=RUN, task=task_def(task), key=task, status={**status, **extra}, stdout=stdout, stderr=b""
    )


def read_meta(tree: Path, task: str, variant: int | str = 0) -> dict:
    return json.loads((tree / "data" / "hcloud" / "cax31" / str(variant) / task / "meta.json").read_text())


def test_empty_streams_not_written_and_stale_streams_removed(tmp_path):
    render.render_task(tmp_path, "hcloud", "cax31", 0, plain_input())
    assert tree_file(tmp_path, "lscpu", "stdout").read_bytes() == b"out"
    assert not tree_file(tmp_path, "lscpu", "stderr").exists()
    assert read_meta(tmp_path, "lscpu")["outputs"] == ["stdout"]
    render.render_task(tmp_path, "hcloud", "cax31", 0, plain_input(start="2026-10-02T10:00:00", stdout=b""))
    assert not tree_file(tmp_path, "lscpu", "stdout").exists() and read_meta(tmp_path, "lscpu")["outputs"] == []


def test_harness_error_writes_meta_only(tmp_path):
    render.render_task(tmp_path, "hcloud", "cax31", 0, plain_input(exit_code=256, stdout=b"partial"))
    assert read_meta(tmp_path, "lscpu")["outputs"] == [] and not tree_file(tmp_path, "lscpu", "stdout").exists()


def test_stale_duplicate_is_skipped_and_same_start_rewrites(tmp_path):
    assert render.render_task(tmp_path, "hcloud", "cax31", 0, plain_input(start="2026-10-02T10:00:00"))
    assert render.render_task(tmp_path, "hcloud", "cax31", 0, plain_input(start="2026-10-01T10:00:00")) == []
    assert read_meta(tmp_path, "lscpu")["start"] == "2026-10-02T10:00:00"
    assert render.render_task(tmp_path, "hcloud", "cax31", 0, plain_input(start="2026-10-02T10:00:00"))


@pytest.mark.parametrize("exit_code", [1, -4, 137])
def test_failure_does_not_replace_a_good_result(tmp_path, exit_code):
    render.render_task(tmp_path, "hcloud", "cax31", 0, plain_input(start="2026-10-01T10:00:00", stdout=b"good"))
    failed = plain_input(start="2026-10-02T10:00:00", run_id="r2", exit_code=exit_code, stdout=b"partial")
    written = render.render_task(tmp_path, "hcloud", "cax31", 0, failed)
    assert [p.parent.name for p in written] == ["lscpu"] and written[0].parent.parent.name == "schedule"  # last_attempt
    assert tree_file(tmp_path, "lscpu", "stdout").read_bytes() == b"good"
    assert read_meta(tmp_path, "lscpu")["run_id"] == "r1"
    assert read_meta(tmp_path, "lscpu", "schedule")["run_id"] == "r1"


def test_failure_of_a_changed_task_goes_to_the_schedule_only(tmp_path):
    render.render_task(tmp_path, "hcloud", "cax31", 0, plain_input(start="2026-10-01T10:00:00", stdout=b"good"))
    failed = plain_input(start="2026-10-02T10:00:00", run_id="r2", exit_code=137, stdout=b"partial")
    failed.status["task_hash"] = "h2"
    sched = tmp_path / "data/hcloud/cax31/schedule/lscpu/meta.json"
    assert render.render_task(tmp_path, "hcloud", "cax31", 0, failed) == [sched]
    assert (
        tree_file(tmp_path, "lscpu", "stdout").read_bytes() == b"good"
        and read_meta(tmp_path, "lscpu")["run_id"] == "r1"
    )
    assert read_meta(tmp_path, "lscpu", "schedule")["run_id"] == "r2"
    assert read_meta(tmp_path, "lscpu", "schedule")["exit_code"] == 137


def test_failure_of_a_changed_task_does_not_hide_a_current_hash_success_of_another_variant(tmp_path):
    ok = plain_input(start="2026-10-01T10:00:00", stdout=b"good")
    ok.status["task_hash"] = "h2"
    render.render_task(tmp_path, "hcloud", "cax31", 1, ok)  # variant 1 is done with the current hash
    render.render_task(tmp_path, "hcloud", "cax31", 0, plain_input(start="2026-10-01T10:00:00"))  # variant 0: old hash
    failed = plain_input(start="2026-10-02T10:00:00", run_id="r2", exit_code=137)
    failed.status["task_hash"] = "h2"
    render.render_task(tmp_path, "hcloud", "cax31", 0, failed)
    assert read_meta(tmp_path, "lscpu", "schedule")["exit_code"] == 0
    assert read_meta(tmp_path, "lscpu", "schedule")["task_hash"] == "h2"


def test_failure_kept_out_of_a_variant_is_logged(tmp_path, caplog):
    render.render_task(tmp_path, "hcloud", "cax31", 0, plain_input(start="2026-10-01T10:00:00"))
    with caplog.at_level("INFO"):
        render.render_task(tmp_path, "hcloud", "cax31", 0, plain_input(start="2026-10-02T10:00:00", exit_code=137))
    assert "exit code 137 kept out of variant 0" in caplog.text


def test_failure_replaces_a_failure_and_success_replaces_a_failure(tmp_path):
    render.render_task(tmp_path, "hcloud", "cax31", 0, plain_input(start="2026-10-01T10:00:00", exit_code=1))
    render.render_task(
        tmp_path, "hcloud", "cax31", 0, plain_input(start="2026-10-02T10:00:00", exit_code=2, run_id="r2")
    )
    assert read_meta(tmp_path, "lscpu")["exit_code"] == 2
    render.render_task(tmp_path, "hcloud", "cax31", 0, plain_input(start="2026-10-03T10:00:00", run_id="r3"))
    assert read_meta(tmp_path, "lscpu")["exit_code"] == 0


def test_schedule_is_the_union_across_variants(tmp_path):
    render.render_task(tmp_path, "hcloud", "cax31", 0, plain_input(start="2026-10-01T10:00:00", run_id="r1"))
    failed = plain_input(start="2026-10-05T10:00:00", run_id="r2", exit_code=1)
    render.render_task(tmp_path, "hcloud", "cax31", 1, failed)
    # current-hash success beats the newer failure
    assert read_meta(tmp_path, "lscpu", "schedule")["run_id"] == "r1"
    assert read_meta(tmp_path, "lscpu", 1)["exit_code"] == 1
    render.render_task(tmp_path, "hcloud", "cax31", 1, plain_input(start="2026-10-06T10:00:00", run_id="r3"))
    assert read_meta(tmp_path, "lscpu", "schedule")["run_id"] == "r3"


def schedule_meta(tree):
    return read_meta(tree, "lscpu", "schedule")


def test_last_attempt_is_recorded_when_a_failure_stays_out_of_the_schedule(tmp_path):
    render.render_task(tmp_path, "hcloud", "cax31", 0, plain_input())
    assert "last_attempt" not in schedule_meta(tmp_path)  # the meta is the latest attempt itself
    failed = plain_input(start="2026-10-02T10:00:00", run_id="r2", exit_code=137, error_msg="oom at https://x.example")
    render.render_task(tmp_path, "hcloud", "cax31", 0, failed)
    meta = schedule_meta(tmp_path)
    assert meta["run_id"] == "r1" and meta["exit_code"] == 0
    assert meta["last_attempt"] == {
        "run_id": "r2",
        "start": "2026-10-02T10:00:00",
        "end": "2026-10-01T10:05:00",
        "exit_code": 137,
        "error_msg": "oom at <url>",
        "task_hash": "h",
        "start_retries": 0,
    }
    render.render_task(tmp_path, "hcloud", "cax31", 0, plain_input(start="2026-10-03T10:00:00", run_id="r3"))
    assert "last_attempt" not in schedule_meta(tmp_path)  # a newer success is the latest attempt again


def test_last_attempt_continues_the_start_retries_chain_past_a_good_result(tmp_path):
    render.render_task(tmp_path, "hcloud", "cax31", 0, plain_input())
    for day in (2, 3, 4):
        lost = plain_input(start=f"2026-10-0{day}T10:00:00", run_id=f"r{day}", exit_code=-4)
        render.render_task(tmp_path, "hcloud", "cax31", None, lost)
    attempt = schedule_meta(tmp_path)["last_attempt"]
    assert (attempt["exit_code"], attempt["start_retries"]) == (-5, 3)
    assert schedule_meta(tmp_path)["exit_code"] == 0


def test_an_older_attempt_does_not_replace_last_attempt(tmp_path):
    render.render_task(tmp_path, "hcloud", "cax31", 0, plain_input())
    for day in (4, 2):
        failed = plain_input(start=f"2026-10-0{day}T10:00:00", run_id=f"r{day}", exit_code=1)
        render.render_task(tmp_path, "hcloud", "cax31", 0, failed)
    assert schedule_meta(tmp_path)["last_attempt"]["run_id"] == "r4"


def test_golden_schedule_meta_is_what_the_union_picks(tmp_path):
    inst = tmp_path / "data" / "hcloud" / "cax31"
    shutil.copytree(GOLDEN, inst / "0")
    golden = (FIXTURES / "hcloud_cax31" / "schedule" / "lscpu" / "meta.json").read_text()
    attempt = json.loads(golden)
    path = render.refresh_schedule_meta(inst, "lscpu", attempt)
    # legacy rewrote the schedule meta through its model: the only difference is the then-missing `region`
    assert path.read_text() == golden[:-1] + ',"region":null}'
    assert render.refresh_schedule_meta(inst, "no_such_task", attempt) is None


def test_variantless_result_goes_to_schedule_only(tmp_path):
    inp = plain_input(exit_code=-1, error_msg="SCARPENTER_ICE: no capacity", stdout=b"")
    written = render.render_task(tmp_path, "hcloud", "cax31", None, inp)
    sched = tmp_path / "data/hcloud/cax31/schedule/lscpu/meta.json"
    assert written == [sched] and not (tmp_path / "data/hcloud/cax31/0").exists()
    assert json.loads(sched.read_text())["exit_code"] == -1


def test_start_retries_count_minus_four_and_become_minus_five(tmp_path):
    def attempt(n: int, **kw):
        inp = plain_input(exit_code=-4, start=f"2026-10-0{n}T10:00:00", run_id=f"r{n}", error_msg="NODE_LOST", **kw)
        render.render_task(tmp_path, "hcloud", "cax31", None, inp)
        return json.loads((tmp_path / "data/hcloud/cax31/schedule/lscpu/meta.json").read_text())

    assert attempt(1)["start_retries"] == 1
    assert attempt(1)["start_retries"] == 1  # re-render of the same run after a crash: not counted twice
    assert attempt(2)["start_retries"] == 2
    last = attempt(3)
    assert (last["start_retries"], last["exit_code"], last["error_msg"]) == (3, -5, "exceeded 3 start retries")
    ok = plain_input(exit_code=0, start="2026-10-04T10:00:00", run_id="r4")
    render.render_task(tmp_path, "hcloud", "cax31", None, ok)
    assert json.loads((tmp_path / "data/hcloud/cax31/schedule/lscpu/meta.json").read_text())["start_retries"] == 0


def test_start_retries_reset_on_a_changed_hash_and_on_other_failures(tmp_path):
    def attempt(n: int, exit_code: int = -4, task_hash: str = "h"):
        inp = plain_input(exit_code=exit_code, start=f"2026-10-0{n}T10:00:00", run_id=f"r{n}", task_hash=task_hash)
        render.render_task(tmp_path, "hcloud", "cax31", None, inp)
        return json.loads((tmp_path / "data/hcloud/cax31/schedule/lscpu/meta.json").read_text())["start_retries"]

    assert attempt(1) == 1 and attempt(2) == 2
    assert attempt(3, task_hash="new") == 1  # the task changed: a fresh count
    assert attempt(4, exit_code=1, task_hash="new") == 0  # a task failure is not a start failure
    assert attempt(5, task_hash="new") == 1  # not carried over the failure


def test_four_start_failures_in_a_row_end_in_minus_five(tmp_path):
    message = "cannot start command: fork/exec /usr/local/bin/x: no such file or directory"

    def attempt(n: int) -> dict:
        inp = plain_input(exit_code=256, start=f"2026-10-0{n}T10:00:00", run_id=f"r{n}", error_msg=message)
        render.render_task(tmp_path, "hcloud", "cax31", 0, inp)
        return sched_meta(tmp_path)

    first = attempt(1)
    assert (first["exit_code"], first["start_retries"], first["error_msg"]) == (-1, 1, message)
    assert (attempt(2)["exit_code"], attempt(2)["start_retries"]) == (-1, 2)
    third = attempt(3)
    assert (third["exit_code"], third["start_retries"], third["error_msg"]) == (-5, 3, "exceeded 3 start retries")
    fourth = attempt(4)
    assert (fourth["exit_code"], fourth["start_retries"]) == (-5, 4)


def test_other_minus_one_is_not_a_start_retry(tmp_path):
    for n in (1, 2, 3):
        inp = plain_input(exit_code=-1, start=f"2026-10-0{n}T10:00:00", run_id=f"r{n}", error_msg="SCARPENTER_ICE: x")
        render.render_task(tmp_path, "hcloud", "cax31", None, inp)
    assert (sched_meta(tmp_path)["exit_code"], sched_meta(tmp_path)["start_retries"]) == (-1, 0)


def test_changed_hash_then_minus_four_three_times_leaves_the_old_good_result(tmp_path):
    render.render_task(tmp_path, "hcloud", "cax31", 0, plain_input(start="2026-10-01T10:00:00", stdout=b"good"))
    seen = []
    for n in (2, 3, 4):
        inp = plain_input(exit_code=-4, start=f"2026-10-0{n}T10:00:00", run_id=f"r{n}", task_hash="new")
        render.render_task(tmp_path, "hcloud", "cax31", 0, inp)
        seen.append((sched_meta(tmp_path)["exit_code"], sched_meta(tmp_path)["start_retries"]))
    assert seen == [(-4, 1), (-4, 2), (-5, 3)]
    assert tree_file(tmp_path, "lscpu", "stdout").read_bytes() == b"good"
    assert read_meta(tmp_path, "lscpu")["task_hash"] == "h" and read_meta(tmp_path, "lscpu")["exit_code"] == 0


def test_schedule_picks_the_newest_meta_by_end(tmp_path):
    older_end = plain_input(start="2026-10-03T10:00:00", end="2026-10-03T10:05:00", run_id="r1")
    newer_end = plain_input(start="2026-10-01T10:00:00", end="2026-10-05T10:05:00", run_id="r2")
    render.render_task(tmp_path, "hcloud", "cax31", 0, older_end)
    render.render_task(tmp_path, "hcloud", "cax31", 1, newer_end)
    assert sched_meta(tmp_path)["run_id"] == "r2"
    render.render_task(tmp_path, "hcloud", "cax31", 0, older_end)  # a re-render does not flip the pick
    assert sched_meta(tmp_path)["run_id"] == "r2"


def test_success_without_parsed_output_removes_the_old_parsed_file(tmp_path):
    stress_root = FIXTURES / "stressnglongrun_t4g" / "0"
    task = task_def("stressnglongrun", parse="stressnglongrun")
    render.render_task(tmp_path, "hcloud", "cax31", 0, golden_input("stressnglongrun", task, stress_root))
    assert tree_file(tmp_path, "stressnglongrun", "parsed.csv").exists()
    degraded = golden_input("stressnglongrun", task, stress_root, start="2099-01-01T00:00:00")
    degraded.stderr = b""  # the parser has nothing to read
    render.render_task(tmp_path, "hcloud", "cax31", 0, degraded)
    assert not tree_file(tmp_path, "stressnglongrun", "parsed.csv").exists()
    assert read_meta(tmp_path, "stressnglongrun")["exit_code"] == 0


def test_failing_parser_leaves_the_tree_untouched(tmp_path):
    inp = plain_input("stressnglongrun", stdout=b"x", stderr=b"not yaml")
    inp.stderr = b"not yaml"
    inp.task = task_def("stressnglongrun", parse="stressnglongrun")
    with pytest.raises(AttributeError):  # re.search found nothing
        render.render_task(tmp_path, "hcloud", "cax31", 0, inp)
    assert not any(tmp_path.rglob("*"))


def test_render_variant_and_timing(tmp_path):
    render.render_variant(
        tmp_path, "hcloud", "cax31", 0, (GOLDEN / "lscpu" / "stdout").read_bytes(),
        first_seen="2026-09-29T13:00:41.049769", lscpu_version="2.39.3",
    )  # fmt: skip
    ours = tmp_path / "data/hcloud/cax31/0/variant.json"
    golden = json.loads((GOLDEN / "variant.json").read_text())
    assert json.loads(ours.read_text()) == {**golden, "source": "observed"}
    before = ours.read_text()
    render.render_variant(tmp_path, "hcloud", "cax31", 0, b"[]")  # exists: untouched
    assert ours.read_text() == before

    t = datetime(2026, 9, 29, 12, 57, 13, 999, tzinfo=UTC)
    render.render_timing(tmp_path, "hcloud", "cax31", 0, RUN, {"api_start": render.format_timing_utc(t)})
    got = (tmp_path / "data/hcloud/cax31/0/timing" / RUN.run_id / "api_start").read_bytes()
    assert got == (GOLDEN / "timing/36570983419/api_start").read_bytes() == b"2026-09-29T12:57:13Z\n"


def test_dbaas_layout(tmp_path):
    db = {"vendor": "ovh", "id": "postgresql-discovery-b3-4", "engineVersion": "18", "region": "r"}
    inp = plain_input("pgbench_postgres_dbaas_ro_durable")
    written = render.render_dbaas_task(tmp_path, db, inp)
    base = tmp_path / "dbaas/ovh/postgresql-discovery-b3-4/postgres/18/standalone/pgbench_postgres_dbaas_ro_durable"
    assert sorted(p.name for p in written) == ["meta.json", "stdout"] and (base / "stdout").read_bytes() == b"out"


@pytest.mark.parametrize(
    "error",
    [
        "DBAAS_CLIENT_FAILED: SCARPENTER_ICE: x",
        "DBAAS_LEFTOVER_STACK: a stack could not be destroyed",
        "DBAAS_REGION_UNAVAILABLE: azure pre-flight: restricted in eastus",
    ],
)
def test_dbaas_start_failures_count_as_start_retries_and_end_as_minus_five(tmp_path, error):
    db = {"vendor": "ovh", "id": "pg", "engineVersion": "18", "region": "r"}
    task = "pgbench_postgres_dbaas_ro_durable"
    meta = tmp_path / "dbaas/ovh/pg/postgres/18/standalone" / task / "meta.json"
    for n in (1, 2, 3):
        inp = plain_input(task, -1, f"2026-10-0{n}T10:00:00", f"r{n}", b"", error_msg=error)
        render.render_dbaas_task(tmp_path, db, inp)
    written = json.loads(meta.read_text())
    assert (written["start_retries"], written["exit_code"]) == (3, -5)


def test_dbaas_failed_regions_are_database_regions_carried_through_the_start_failures_and_reset(tmp_path):
    task = "pgbench_postgres_dbaas_ro_durable"
    path = tmp_path / "dbaas/ovh/pg/postgres/18/standalone" / task / "meta.json"
    error = "DBAAS_REGION_UNAVAILABLE: restricted"

    def attempt(n: int, region: str, exit_code=-1, error_msg=error, stdout=b""):
        db = {"vendor": "ovh", "id": "pg", "engineVersion": "18", "region": region}  # OVH: databases in GRA ...
        inp = plain_input(
            task, exit_code, f"2026-10-0{n}T10:00:00", f"r{n}", stdout, error_msg=error_msg, region=f"{region}7"
        )  # ... the client node in GRA7: the meta's own region
        render.render_dbaas_task(tmp_path, db, inp)
        return json.loads(path.read_text())

    assert attempt(1, "GRA")["failed_regions"] == ["GRA"]
    assert attempt(1, "GRA")["failed_regions"] == ["GRA"]  # a re-render of the same run
    assert attempt(2, "SBG")["failed_regions"] == ["GRA", "SBG"]
    last = attempt(3, "BHS")  # the third in a row: no more retries, and the regions that were tried
    assert (last["exit_code"], last["failed_regions"]) == (-5, ["GRA", "SBG", "BHS"])
    other = attempt(4, "GRA", error_msg="DBAAS_CREATE_FAILED: quota exceeded")  # not a start failure: a new chain
    assert "failed_regions" not in other
    assert attempt(5, "GRA")["failed_regions"] == ["GRA"]
    assert "failed_regions" not in attempt(6, "GRA", exit_code=0, error_msg=None, stdout=b"out")


def test_dbaas_version_is_the_image_tag_unless_the_status_has_one(tmp_path):
    db = {"vendor": "ovh", "id": "pg", "engineVersion": "18", "region": "r"}
    task = "pgbench_postgres_dbaas_ro_durable"
    base = tmp_path / "dbaas/ovh/pg/postgres/18/standalone" / task
    render.render_dbaas_task(tmp_path, db, plain_input(task))
    assert json.loads((base / "meta.json").read_text())["version"] == "main"
    render.render_dbaas_task(tmp_path, db, plain_input(task, start="2026-10-02T10:00:00", version="1.2"))
    assert json.loads((base / "meta.json").read_text())["version"] == "1.2"


# ------------------------------------------------- -4 not published, redaction, start failure, stale files


def sched_meta(tree: Path, task: str = "lscpu") -> dict:
    return json.loads((tree / "data/hcloud/cax31/schedule" / task / "meta.json").read_text())


@pytest.mark.parametrize("error_msg", ["NODE_LOST", "CANCELLED", "EVICTED"])
def test_minus_four_goes_to_the_schedule_without_output(tmp_path, error_msg):
    inp = plain_input(exit_code=-4, error_msg=error_msg, stdout=b"partial")
    assert render.render_task(tmp_path, "hcloud", "cax31", 0, inp) == [
        tmp_path / "data/hcloud/cax31/schedule/lscpu/meta.json"
    ]
    assert not (tmp_path / "data/hcloud/cax31/0").exists()
    meta = sched_meta(tmp_path)
    assert (meta["exit_code"], meta["start_retries"], meta["outputs"], meta["stdout_bytes"]) == (-4, 1, [], None)


def test_minus_four_keeps_the_previous_failure_result_with_its_output(tmp_path):
    render.render_task(tmp_path, "hcloud", "cax31", 0, plain_input(exit_code=1, stdout=b"why"))
    render.render_task(
        tmp_path, "hcloud", "cax31", 0, plain_input(exit_code=-4, start="2026-10-02T10:00:00", run_id="r2")
    )
    assert (
        tree_file(tmp_path, "lscpu", "stdout").read_bytes() == b"why" and read_meta(tmp_path, "lscpu")["exit_code"] == 1
    )
    assert sched_meta(tmp_path)["exit_code"] == -4


@pytest.mark.parametrize("variant", [0, None])
@pytest.mark.parametrize("exit_code", [-4, -1, 256])
def test_failure_does_not_replace_a_good_schedule_meta(tmp_path, variant, exit_code):
    render.render_task(tmp_path, "hcloud", "cax31", 0, plain_input(start="2026-10-01T10:00:00"))
    failed = plain_input(start="2026-10-02T10:00:00", run_id="r2", exit_code=exit_code)
    render.render_task(tmp_path, "hcloud", "cax31", variant, failed)
    assert sched_meta(tmp_path)["run_id"] == "r1" and sched_meta(tmp_path)["exit_code"] == 0
    assert sched_meta(tmp_path)["last_attempt"]["run_id"] == "r2"


def test_failure_does_not_replace_a_good_schedule_meta_without_variant_dirs(tmp_path):
    good = tmp_path / "data/hcloud/cax31/schedule/lscpu/meta.json"
    good.parent.mkdir(parents=True)
    good.write_text(render.dump_meta(render.meta_from_status(plain_input().status)))
    render.render_task(tmp_path, "hcloud", "cax31", 0, plain_input(exit_code=137, start="2026-10-02T10:00:00"))
    assert sched_meta(tmp_path)["exit_code"] == 0


def test_stream_sizes_match_the_files_written(tmp_path):
    inp = plain_input(stdout=b"12345", stdout_bytes=None, stderr_bytes=99)  # the manifest has no or another size
    render.render_task(tmp_path, "hcloud", "cax31", 0, inp)
    meta = read_meta(tmp_path, "lscpu")
    assert (meta["outputs"], meta["stdout_bytes"], meta["stderr_bytes"]) == (["stdout"], 5, None)


def test_failure_replacing_a_failure_removes_the_old_outputs(tmp_path):
    ok = plain_input("stressnglongrun", exit_code=1, stdout=b"out")
    render.render_task(tmp_path, "hcloud", "cax31", 0, ok)
    old = tree_file(tmp_path, "stressnglongrun", "parsed.csv")
    old.write_text("a,b\n")
    new = plain_input("stressnglongrun", exit_code=256, start="2026-10-02T10:00:00", run_id="r2", stdout=b"x")
    render.render_task(tmp_path, "hcloud", "cax31", 0, new)
    assert sorted(p.name for p in old.parent.iterdir()) == ["meta.json"]


@pytest.mark.parametrize(
    "message",
    [
        "cannot start command: fork/exec /usr/local/bin/resource-tracker: no such file or directory",
        "cannot start command: exec format error",
    ],
)
def test_command_that_did_not_start_is_published_as_minus_one(tmp_path, message):
    render.render_task(tmp_path, "hcloud", "cax31", 0, plain_input(exit_code=256, error_msg=message, stdout=b""))
    meta = read_meta(tmp_path, "lscpu")
    assert (meta["exit_code"], meta["error_msg"]) == (-1, message)


def test_other_harness_errors_stay_256(tmp_path):
    render.render_task(tmp_path, "hcloud", "cax31", 0, plain_input(exit_code=256, error_msg="nice 30: want -20 to 19"))
    assert read_meta(tmp_path, "lscpu")["exit_code"] == 256


def test_redact_error_msg_drops_urls_and_ids():
    uuid = "12345678-90ab-cdef-1234-567890abcdef"
    ocid = "ocid1.instance.oc1.eu-frankfurt-1.abcdefghijklmnop"
    arn = "arn:aws:iam::123456789012:role/x"
    url = f"https://management.azure.com/subscriptions/{uuid}/x"
    message = (
        f"SCARPENTER_LAUNCH_REJECTED: Fatal (BadRequest): PUT {url} tenant {uuid} {ocid} {arn} account 123456789012"
    )
    assert render.redact_error_msg(message) == (
        "SCARPENTER_LAUNCH_REJECTED: Fatal (BadRequest): PUT <url> tenant <id> <id> <id> account <id>"
    )


def test_redact_error_msg_leaves_plain_messages_and_none_alone():
    assert render.redact_error_msg("NODE_LOST") == "NODE_LOST" and render.redact_error_msg(None) is None
    assert render.redact_error_msg("exit code 1234567") == "exit code 1234567"


def test_redact_error_msg_truncation_keeps_the_start_code_and_the_end():
    message = "SCARPENTER_BOOT_FAILURE: " + "a" * 500 + " the real reason"
    out = render.redact_error_msg(message, limit=100)
    assert out.startswith("SCARPENTER_BOOT_FAILURE: ") and out.endswith("the real reason") and len(out) == 100
    assert len(render.redact_error_msg("x" * 1000)) == render.ERROR_MSG_MAX
    assert render.redact_error_msg("x" * 200) == "x" * 200


def test_redact_error_msg_azure_resource_ids_without_a_url():
    uuid = "12345678-90ab-cdef-1234-567890abcdef"
    message = f"ResourceNotFound: '/subscriptions/{uuid}/resourceGroups/rg/providers/Microsoft.Compute/vm/x' failed"
    assert render.redact_error_msg(message) == "ResourceNotFound: '<id>' failed"
    assert render.redact_error_msg("bad /subscriptions/abc/resourceGroups/rg done") == "bad <id> done"


def test_redact_error_msg_gcp_project_paths():
    message = "PERMISSION_DENIED on projects/my-project-123/zones/europe-west1-b/instances/x"
    assert render.redact_error_msg(message) == "PERMISSION_DENIED on projects/<id>/zones/europe-west1-b/instances/x"


def test_redact_error_msg_keeps_byte_counts_and_redacts_account_numbers():
    assert render.redact_error_msg("cannot allocate 137438953472 bytes") == "cannot allocate 137438953472 bytes"
    assert render.redact_error_msg("denied for account 123456789012.") == "denied for account <id>."
    assert render.redact_error_msg("denied for arn:aws:iam::123456789012:role/x") == "denied for <id>"


def test_redact_error_msg_url_keeps_quotes_and_colons():
    message = "GET 'https://a.example.com/x?y=1' failed: \"https://b.example.com\": timeout"
    assert render.redact_error_msg(message) == "GET '<url>' failed: \"<url>\": timeout"


def test_published_meta_is_redacted(tmp_path):
    url = "https://management.azure.com/subscriptions/12345678-90ab-cdef-1234-567890abcdef/resourceGroups/rg/x"
    render.render_task(
        tmp_path, "hcloud", "cax31", None, plain_input(exit_code=-1, error_msg=f"SCARPENTER_X: PUT {url}")
    )
    assert sched_meta(tmp_path)["error_msg"] == "SCARPENTER_X: PUT <url>"


def test_dbaas_failure_does_not_replace_a_good_result_and_minus_four_has_no_output(tmp_path):
    db = {"vendor": "ovh", "id": "pg", "engineVersion": 18, "region": "r"}
    task = "pgbench_postgres_dbaas_ro_durable"
    render.render_dbaas_task(tmp_path, db, plain_input(task, stdout=b"good"))
    base = tmp_path / "dbaas/ovh/pg/postgres/18/standalone" / task
    failed = plain_input(task, exit_code=-4, start="2026-10-02T10:00:00", run_id="r2", stdout=b"partial")
    assert render.render_dbaas_task(tmp_path, db, failed) == []
    assert (base / "stdout").read_bytes() == b"good"
    other = tmp_path / "other"
    render.render_dbaas_task(other, db, failed)
    assert not (other / "dbaas/ovh/pg/postgres/18/standalone" / task / "stdout").exists()


@pytest.mark.parametrize("exit_code", [-4, -5, 1, 137, 256])
def test_dbaas_failure_with_a_changed_hash_does_not_replace_a_good_result(tmp_path, exit_code):
    db = {"vendor": "ovh", "id": "pg", "engineVersion": 18, "region": "r"}
    task = "pgbench_postgres_dbaas_ro_durable"
    render.render_dbaas_task(tmp_path, db, plain_input(task, stdout=b"good"))
    base = tmp_path / "dbaas/ovh/pg/postgres/18/standalone" / task
    before = (base / "meta.json").read_text()
    failed = plain_input(task, exit_code=exit_code, start="2026-10-02T10:00:00", run_id="r2", task_hash="new")
    assert render.render_dbaas_task(tmp_path, db, failed) == []
    assert (base / "stdout").read_bytes() == b"good" and (base / "meta.json").read_text() == before


def test_run_record_drops_lscpu_adds_phase_sorts_keys_and_is_written_once(tmp_path):
    run_json = {
        "vendor": "aws", "sku": "c6a.large", "run_id": "r1", "variant": None, "database": None,
        "attempts": [
            {"attempt": 1, "outcome": "SpotInterrupted", "capacity_type": "spot", "lscpu_stdout": "big"},
            {"attempt": 2, "outcome": "Completed", "capacity_type": "on-demand", "lscpu_stdout": "big"},
        ],
    }  # fmt: skip
    assert render.render_run_record(tmp_path, run_json, "Done", 1)
    path = tmp_path / "data/aws/c6a.large/runs/r1.json"
    text = path.read_text()
    record = json.loads(text)
    assert "lscpu_stdout" not in text and record["phase"] == "Done" and record["variant"] == 1  # run.json: null
    assert [a["outcome"] for a in record["attempts"]] == ["SpotInterrupted", "Completed"]
    assert text == json.dumps(record, indent=2, sort_keys=True) + "\n"
    assert run_json["attempts"][0]["lscpu_stdout"] == "big"  # the input is not changed
    assert not render.render_run_record(tmp_path, run_json, "Failed", 2)  # write once
    assert json.loads(path.read_text())["phase"] == "Done"


def test_dbaas_run_record_goes_next_to_postgres(tmp_path):
    database = {"vendor": "aws", "id": "db.m5.large", "engineVersion": "18"}
    run_json = {"vendor": "aws", "sku": "m5.xlarge", "run_id": "r2", "database": database, "attempts": []}
    assert render.render_run_record(tmp_path, run_json, "Done", None)
    assert json.loads((tmp_path / "dbaas/aws/db.m5.large/runs/r2.json").read_text())["database"] == database
    assert not (tmp_path / "data").exists()
