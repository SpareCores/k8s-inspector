"""scripts/migrate_split_tasks.py against a tree of real sc-inspector-data files (stdout cut to two rows per model)."""

import importlib.util
import json
import shutil
from datetime import datetime
from pathlib import Path

import pytest

from k8s_inspector import planner, tasks

SCRIPT = Path(__file__).parents[1] / "scripts" / "migrate_split_tasks.py"
spec = importlib.util.spec_from_file_location("migrate_split_tasks", SCRIPT)
migrate = importlib.util.module_from_spec(spec)
spec.loader.exec_module(migrate)

FIXTURES = Path(__file__).parent / "fixtures" / "migrate"
LLM = "data/alicloud/ecs.c4.2xlarge"
LLM_FAILED = "data/alicloud/ecs.c1.large"
VLLM = "data/alicloud/ecs.c4.3xlarge"
VLLM_RERUN = "data/gcp/a2-highgpu-1g"
NOW = datetime(2026, 12, 3)


@pytest.fixture
def checkout(tmp_path) -> Path:
    shutil.copytree(FIXTURES, tmp_path, dirs_exist_ok=True)
    return tmp_path


def tree(root: Path) -> dict[str, bytes]:
    return {str(p.relative_to(root)): p.read_bytes() for p in sorted(root.rglob("*")) if p.is_file()}


def read_meta(path: Path) -> dict:
    return json.loads(path.read_text())


def test_llm_split_by_model(checkout):
    migrate.migrate(checkout)

    server = checkout / LLM
    assert sorted(p.name for p in (server / "0").iterdir()) == [
        "llm__gemma_2b",
        "llm__llama_7b",
        "llm__qwen_0_5b",
        "llm__smollm_135m",
        "lscpu",
    ]
    stdout = (server / "0" / "llm__gemma_2b" / "stdout").read_text()
    rows = [json.loads(line) for line in stdout.splitlines()]
    assert len(rows) == 2 and {r["model_filename"] for r in rows} == {"/models/gemma-2b.Q4_K_M.gguf"}

    parent = read_meta(FIXTURES / LLM / "0" / "llm" / "meta.json")
    meta = read_meta(server / "0" / "llm__gemma_2b" / "meta.json")
    assert meta["task_hash"] == tasks.subtask_hash("llm", "gemma_2b")
    times = sorted(r["test_time"].rstrip("Z") for r in rows)
    assert (meta["start"], meta["end"]) == (times[0], times[-1])
    assert meta["version"] == parent["version"] and meta["exit_code"] == 0
    assert meta["outputs"] == ["stdout"] and meta["stdout_bytes"] == len(stdout.encode())
    assert meta["migrated_from"] == {"task": "llm", "run_id": None, "task_hash": parent["task_hash"]}


def test_meta_is_compact_json_without_newline(checkout):
    migrate.migrate(checkout)

    text = (checkout / LLM / "0" / "llm__gemma_2b" / "meta.json").read_text()
    assert text == json.dumps(json.loads(text), separators=(",", ":"), ensure_ascii=False)


def test_vllm_split_by_model_id_with_stderr_times(checkout):
    migrate.migrate(checkout)

    server = checkout / VLLM / "0"
    assert {p.name for p in server.iterdir()} == {"vllm__smol_135m", "vllm__qwen_0_5b"}
    meta = read_meta(server / "vllm__qwen_0_5b" / "meta.json")
    assert meta["task_hash"] == tasks.subtask_hash("vllm", "qwen_0_5b")
    assert meta["start"] == "2026-06-17T23:56:47.666000"
    assert meta["end"] == "2026-06-18T00:12:14.524000"
    assert meta["migrated_from"]["task"] == "vllm"
    rows = [json.loads(line) for line in (server / "vllm__qwen_0_5b" / "stdout").read_text().splitlines()]
    assert {r["model_id"] for r in rows} == {"Qwen/Qwen2.5-0.5B-Instruct"}


def test_vllm_times_fall_back_to_the_parents(checkout):
    (checkout / VLLM / "0" / "vllm" / "stderr").unlink()

    migrate.migrate(checkout)

    parent = read_meta(FIXTURES / VLLM / "0" / "vllm" / "meta.json")
    meta = read_meta(checkout / VLLM / "0" / "vllm__smol_135m" / "meta.json")
    assert (meta["start"], meta["end"]) == (parent["start"], parent["end"])


def test_schedule_metas_and_legacy_removal(checkout):
    summary = migrate.migrate(checkout)

    for server, group, subs in (
        (LLM, "llm", ["gemma_2b", "llama_7b", "qwen_0_5b", "smollm_135m"]),
        (VLLM, "vllm", ["qwen_0_5b", "smol_135m"]),
    ):
        schedule = checkout / server / "schedule"
        every = sorted(t.name for t in tasks.all_tasks() if t.group == group)
        assert sorted(p.name for p in schedule.iterdir() if p.name.startswith(group)) == every
        for sub in subs:
            assert (schedule / f"{group}__{sub}" / "meta.json").read_bytes() == (
                checkout / server / "0" / f"{group}__{sub}" / "meta.json"
            ).read_bytes()
    # a failed run leaves nothing behind, the other tasks stay
    assert not [p for p in (checkout / LLM_FAILED).rglob("*") if p.is_file()]
    assert (checkout / LLM / "schedule" / "lscpu" / "meta.json").exists()
    assert (checkout / LLM / "0" / "lscpu" / "meta.json").exists()
    assert not list(checkout.glob("data/*/*/*/llm")) + list(checkout.glob("data/*/*/*/vllm"))
    assert not list(checkout.glob("data/*/*/schedule/llm")) + list(checkout.glob("data/*/*/schedule/vllm"))
    assert (summary.subtask_folders, summary.schedule_metas, summary.removed) == (10, 16, 8)
    assert summary.unreached == {"llm": 2, "vllm": 4}
    assert summary.skipped == {"failed run": 1}


def test_unreached_models_get_a_final_schedule_meta_only(checkout):
    migrate.migrate(checkout)

    parent = read_meta(FIXTURES / LLM / "0" / "llm" / "meta.json")
    assert not (checkout / LLM / "0" / "llm__phi_4").exists()
    meta = read_meta(checkout / LLM / "schedule" / "llm__phi_4" / "meta.json")
    assert meta["exit_code"] == -2 and meta["error_msg"] == "skipped: not reached by the monolithic run"
    assert meta["task_hash"] == tasks.subtask_hash("llm", "phi_4")
    assert (meta["start"], meta["end"], meta["version"]) == (parent["start"], parent["end"], parent["version"])
    assert meta["migrated_from"] == {"task": "llm", "run_id": None, "task_hash": parent["task_hash"]}


def test_planner_considers_migrated_and_unreached_subtasks_done(checkout):
    migrate.migrate(checkout)

    server_tasks = [t for t in tasks.all_tasks() if t.group == "llm"]
    metas = {t.name: read_meta(checkout / LLM / "schedule" / t.name / "meta.json") for t in server_tasks}
    for task in server_tasks:
        assert planner.due_reason(task, metas[task.name], NOW) is None
    due = planner._due_tasks("alicloud", "ecs.c4.2xlarge", server_tasks, {}, metas, (None, frozenset()), None, NOW)
    assert due == {}


def test_unreached_meta_never_overrides_a_real_one(checkout):
    server = checkout / LLM
    shutil.copytree(server / "0" / "llm", server / "1" / "llm")
    stdout = server / "1" / "llm" / "stdout"  # variant 1 has only the smollm rows
    smol = [line for line in stdout.read_text().splitlines(keepends=True) if "SmolLM" in line]
    stdout.write_text("".join(smol))
    later = read_meta(server / "1" / "llm" / "meta.json") | {"end": "2027-01-01T00:00:00"}
    (server / "1" / "llm" / "meta.json").write_text(json.dumps(later, separators=(",", ":")))

    migrate.migrate(checkout)

    assert read_meta(server / "schedule" / "llm__gemma_2b" / "meta.json")["exit_code"] == 0
    assert read_meta(server / "schedule" / "llm__phi_4" / "meta.json")["exit_code"] == -2


@pytest.mark.parametrize("empty", [True, False])
def test_run_without_stdout_leaves_its_subtasks_due(checkout, empty):
    stdout = checkout / LLM / "0" / "llm" / "stdout"
    if empty:
        stdout.write_text("")
    else:
        stdout.unlink()

    summary = migrate.migrate(checkout)

    server = checkout / LLM
    assert not list(server.glob("*/llm__*")) and not (server / "0" / "llm").exists()
    assert not (server / "schedule" / "llm").exists()
    assert summary.skipped["no stdout"] == 1 and summary.unreached == {"vllm": 4}


def test_stale_parent_writes_no_unreached_metas(checkout):
    migrate.migrate(checkout)

    schedule = checkout / VLLM_RERUN / "schedule"
    assert sorted(p.name for p in schedule.glob("vllm__*")) == [
        "vllm__gemma_2b",
        "vllm__llama_8b",
        "vllm__qwen_0_5b",
        "vllm__smol_135m",
    ]


def test_rerun_is_a_noop(checkout):
    migrate.migrate(checkout)
    migrated = tree(checkout)

    summary = migrate.migrate(checkout)

    assert tree(checkout) == migrated
    assert summary.lines()[:4] == [
        "servers with llm or vllm data: 0",
        "subtask folders written: 0",
        "schedule metas written: 0",
        "legacy folders removed: 0",
    ]


def test_migration_is_deterministic(checkout, tmp_path_factory):
    other = tmp_path_factory.mktemp("other")
    shutil.copytree(FIXTURES, other, dirs_exist_ok=True)

    migrate.migrate(checkout)
    migrate.migrate(other)

    assert tree(checkout) == tree(other)


def test_dry_run_writes_nothing_and_reports_the_same_counts(checkout, tmp_path_factory):
    before = tree(checkout)
    dry = migrate.migrate(checkout, dry_run=True)
    assert tree(checkout) == before

    real = migrate.migrate(checkout)
    assert dry.lines() == real.lines()


def test_unknown_model_is_warned_and_skipped(checkout, capsys):
    stdout = checkout / LLM / "0" / "llm" / "stdout"
    stdout.write_text(stdout.read_text().replace("gemma-2b.Q4_K_M.gguf", "mystery-1b.gguf"))

    summary = migrate.migrate(checkout)

    assert "unknown llm model 'mystery-1b.gguf'" in capsys.readouterr().err
    assert summary.unknown_models == {("llm", "mystery-1b.gguf"): 2}
    assert not (checkout / LLM / "0" / "llm__gemma_2b").exists()
    assert (checkout / LLM / "0" / "llm__llama_7b" / "meta.json").exists()


def test_existing_subtask_result_is_kept(checkout):
    meta = checkout / LLM / "0" / "llm__gemma_2b" / "meta.json"
    meta.parent.mkdir()
    meta.write_text('{"new":"result"}')

    migrate.migrate(checkout)

    assert meta.read_text() == '{"new":"result"}'


def test_stale_hash_stays_due(checkout):
    migrate.migrate(checkout)

    for folder in ("0", "schedule"):
        sub = next((checkout / VLLM_RERUN / folder).glob("vllm__*"))
        meta = read_meta(sub / "meta.json")
        assert meta["task_hash"] == "RERUN_" + tasks.subtask_hash("vllm", sub.name.split("__", 1)[1])
        assert meta["migrated_from"]["task_hash"].startswith("RERUN_")
        assert planner.due_reason(tasks.get_task(sub.name), meta, NOW) == "task hash changed"
    assert read_meta(checkout / LLM / "0" / "llm__gemma_2b" / "meta.json")["stderr_bytes"] is None


def test_rerun_after_a_crash_writes_the_missing_schedule_metas(checkout):
    migrate.migrate(checkout)
    done = tree(checkout)
    (checkout / LLM / "schedule" / "llm__gemma_2b" / "meta.json").unlink()
    legacy = checkout / LLM / "0" / "llm"
    legacy.mkdir()
    shutil.copy(FIXTURES / LLM / "0" / "llm" / "meta.json", legacy)
    shutil.copy(FIXTURES / LLM / "0" / "llm" / "stdout", legacy)

    migrate.migrate(checkout)

    assert tree(checkout) == done


def test_newest_variant_gives_the_schedule_meta(checkout):
    server = checkout / LLM
    shutil.copytree(server / "0" / "llm", server / "1" / "llm")
    stdout = server / "1" / "llm" / "stdout"
    stdout.write_text(stdout.read_text().replace("2026-04-04", "2026-05-01"))

    migrate.migrate(checkout)

    variant_0 = read_meta(server / "0" / "llm__gemma_2b" / "meta.json")
    variant_1 = read_meta(server / "1" / "llm__gemma_2b" / "meta.json")
    assert variant_1["end"] > variant_0["end"] and variant_1["end"].startswith("2026-05-01")
    assert read_meta(server / "schedule" / "llm__gemma_2b" / "meta.json") == variant_1
