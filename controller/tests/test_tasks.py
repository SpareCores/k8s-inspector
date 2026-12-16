import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from k8s_inspector import steps, tasks
from k8s_inspector.model import NodeFacts, TaskDef

FIXTURES = Path(__file__).parent / "fixtures" / "tasks"
# Hashes of sc-inspector's own `lib.task_hash` for every legacy task (see fixtures/tasks/generate_legacy_hashes.py).
# All of them were also found in real sc-inspector-data meta.json files. `timing` is not a catalogue task.
LEGACY_HASHES = json.loads((FIXTURES / "legacy_hashes.json").read_text())["hashes"]
# vllm__* and llm__* subtask hashes as stored in sc-inspector-data (the hashes of the frozen `:vllm-0.27.1` and
# `:llama-b4753` images, after the stored `:main` hashes were rewritten to them)
GROUP_HASHES = json.loads((FIXTURES / "group_hashes.json").read_text())["hashes"]
NOT_PORTED = {"timing"}
NEW_TASKS = {"gpu_facts"}
GROUPS = {"llm", "vllm"}  # legacy tasks that are task groups now: their legacy hashes are the monolithic ones
NEW_GROUPS = {"llm_v2"}  # groups that no legacy task ever had
SUBTASKS = {t.name for t in tasks.all_tasks() if t.group}


def node(*, gpu: bool) -> NodeFacts:
    return NodeFacts(
        node_name="n1",
        instance_type="aws.m5.large",
        arch="amd64",
        created=datetime(2026, 1, 1, tzinfo=UTC),
        allocatable_memory_bytes=8 * 1024**3,
        has_nvidia_gpu=gpu,
    )


def test_every_legacy_task_is_ported():
    names = {task.name for task in tasks.all_tasks()}
    assert names == (LEGACY_HASHES.keys() - NOT_PORTED - GROUPS) | NEW_TASKS | SUBTASKS
    assert {t.group for t in tasks.all_tasks() if t.group} == GROUPS | NEW_GROUPS


@pytest.mark.parametrize("name", sorted(LEGACY_HASHES.keys() - NOT_PORTED - GROUPS))
def test_hash_equals_legacy(name):
    assert tasks.task_hash(tasks.get_task(name)) == LEGACY_HASHES[name]


def test_hash_revision_changes_only_when_positive():
    task = tasks.get_task("redis")
    assert tasks.task_hash(task) == LEGACY_HASHES["redis"]
    bumped = TaskDef(**{**task.__dict__, "revision": 1})
    assert tasks.task_hash(bumped) != LEGACY_HASHES["redis"]


def test_hash_ignores_non_hashed_fields():
    task = tasks.get_task("redis")
    changed = TaskDef(**{**task.__dict__, "digest": "sha256:abc", "timeout": timedelta(hours=9), "priority": 99.0})
    assert tasks.task_hash(changed) == tasks.task_hash(task)


@pytest.mark.parametrize("name", sorted(GROUP_HASHES))
def test_group_subtask_hashes_are_golden(name):
    assert tasks.task_hash(tasks.get_task(name)) == GROUP_HASHES[name]


def test_order_is_priority_then_parallel_then_name():
    names = [task.name for task in tasks.all_tasks()]
    assert names[:6] == ["dmidecode", "gpu_facts", "lscpu", "lshw", "lstopo", "nvidia_smi"]
    assert names[6] == "virtualization"
    assert names[7:10] == ["lsblk", "lsblk_discard", "lsblk_topo"]
    assert names[-2:] == ["storage", "stressnglongrun"]
    assert names.index("pgbench_postgres_dbaas_ro_durable") < names.index("stressngfull")


def test_probe_group_is_the_parallel_tasks():
    parallel = {task.name for task in tasks.all_tasks() if task.parallel}
    assert parallel == {"dmidecode", "lshw", "lscpu", "lstopo", "virtualization", "nvidia_smi", "gpu_facts"}


def test_catalogue_facts_ported():
    geekbench, vllm, storage = (tasks.get_task(n) for n in ("geekbench", "vllm__smol_135m", "storage"))
    assert geekbench.memory_cap == 0.85
    assert geekbench.transforms == ("raw", "fetch_geekbench_results")
    assert geekbench.secrets == ("sentinel", "geekbench")
    assert (vllm.memory_cap, vllm.shm_gib, vllm.models_cache) == (0.85, 4, True)
    assert vllm.image == "|".join(vllm.images)
    assert len(vllm.images) == 3
    assert storage.privileges == {"host_pid"}
    assert storage.priority == float("inf")
    assert tasks.get_task("llm__phi_4").timeout == timedelta(minutes=40)
    assert tasks.get_task("pgbench_postgres_ro_durable").collect == ("/tmp/pg-server.log:postgres.log",)
    assert "huggingface" in tasks.get_task("llm__phi_4").secrets
    assert not any("huggingface" in task.secrets for task in tasks.all_tasks() if task.group not in GROUPS | NEW_GROUPS)
    assert {t.name for t in tasks.all_tasks() if t.gpu} == {"nvidia_smi", "gpu_facts", "nvbandwidth"}


def test_only_loopback_tasks_use_the_pod_network():
    assert {t.name for t in tasks.all_tasks() if not t.host_network} == {"redis", "static_web"}


def test_select_tasks():
    everything = [task.name for task in tasks.select_tasks([])]
    assert "pgbench_postgres_dbaas_ro_durable" not in everything
    assert everything[0] == "dmidecode"
    assert [t.name for t in tasks.select_tasks(["storage", "openssl", "lshw"])] == ["lshw", "openssl", "storage"]
    assert [t.name for t in tasks.select_tasks(["pgbench_postgres_dbaas_ro_durable"])] == [
        "pgbench_postgres_dbaas_ro_durable"
    ]
    with pytest.raises(ValueError, match="nope"):
        tasks.select_tasks(["openssl", "nope"])


def test_keeper_gated_tasks_are_selected_only_by_name():
    assert [t.name for t in tasks.all_tasks() if t.keeper_gated] == ["stressnglongrun"]
    assert "stressnglongrun" not in [t.name for t in tasks.select_tasks([])]
    named = tasks.select_tasks(["lscpu", "stressnglongrun"])
    assert [t.name for t in named] == ["lscpu", "stressnglongrun"]


def test_get_task_unknown():
    with pytest.raises(KeyError):
        tasks.get_task("nope")


def test_dbaas_tasks_are_selected_only_by_name():
    assert tasks.get_task("pgbench_postgres_dbaas_ro_durable").dbaas
    assert not tasks.get_task("pgbench_postgres_ro_durable").dbaas
    assert "pgbench_postgres_dbaas_ro_durable" not in [t.name for t in tasks.select_tasks([])]


def test_precheck_gpu_tasks():
    for name in ("nvidia_smi", "nvbandwidth", "gpu_facts"):
        task = tasks.get_task(name)
        assert tasks.precheck(task, node(gpu=False)) == "GPU task on a node without an NVIDIA GPU"
        assert tasks.precheck(task, node(gpu=True)) is None
    assert tasks.precheck(tasks.get_task("vllm__smol_135m"), node(gpu=False)) is None
    assert tasks.precheck(tasks.get_task("openssl"), node(gpu=False)) is None


def test_allows_spot():
    short = [tasks.get_task("openssl"), tasks.get_task("vllm__llama_70b")]  # 1 h, 90 min
    assert tasks.allows_spot(short, 240)
    assert not tasks.allows_spot(short, 80)
    assert not tasks.allows_spot([tasks.get_task("stressnglongrun")], 240)
    assert not tasks.allows_spot([tasks.get_task("stressnglongrun")], 24 * 60)  # spot=False, whatever the limit
    assert tasks.allows_spot([], 240)


def test_image_ref(tmp_path):
    catalogue = tmp_path / "tasks.yaml"
    catalogue.write_text(
        "tasks:\n"
        "  - {name: nodigest, image: 'x/n:main', command: run, timeout: 1m}\n"
        "  - {name: a, image: 'x/a:main', digest: 'sha256:aa', command: run, timeout: 1m}\n"
        "  - name: v\n"
        "    images: ['x/g:main', 'x/c:main']\n"
        "    digests: {'x/g:main': 'sha256:gg', 'x/c:main': 'sha256:cc'}\n"
        "    command: null\n"
        "    timeout: 1h30m\n"
    )
    nodigest, a, v = tasks.load_catalogue(catalogue)
    with pytest.raises(ValueError, match="no digest"):
        tasks.image_ref(nodigest)
    assert tasks.image_ref(a) == "x/a:main@sha256:aa"
    assert tasks.image_ref(a, "x/a:main") == "x/a:main@sha256:aa"
    assert v.image == "x/g:main|x/c:main"
    assert v.timeout == timedelta(minutes=90)
    assert tasks.image_ref(v, "x/c:main") == "x/c:main@sha256:cc"
    with pytest.raises(ValueError):
        tasks.image_ref(v)
    with pytest.raises(ValueError):
        tasks.image_ref(a, "other")


@pytest.mark.parametrize(
    ("yaml_text", "message"),
    [
        ("{name: Bad-Name, image: i, command: c, timeout: 1m}", "bad task name"),
        ("{name: a, image: i, command: c, timeout: 1m, typo: 1}", "unknown keys"),
        ("{name: a, image: i, command: c, timeout: 1x}", "bad duration"),
        ("{name: a, image: i, command: c, timeout: 1m, transforms: [nope]}", "unknown transform"),
        ("{name: a, command: c, timeout: 1m}", "image or images"),
        ("{name: a, image: i, command: c}", "timeout is required"),
        ("{name: a, image: i, command: c, timeout: 1m, host_network: 'false'}", "host_network must be true or false"),
        ("{name: a, image: i, command: c, timeout: 1m, host_network: 0}", "host_network must be true or false"),
        ("{name: a, image: i, command: c, timeout: 1m, host_network: false, parallel: true}", "combined with parallel"),
    ],
)
def test_load_catalogue_validation(tmp_path, yaml_text, message):
    catalogue = tmp_path / "tasks.yaml"
    catalogue.write_text(f"tasks:\n  - {yaml_text}\n")
    with pytest.raises(ValueError, match=message):
        tasks.load_catalogue(catalogue)


def test_load_catalogue_duplicate(tmp_path):
    catalogue = tmp_path / "tasks.yaml"
    entry = "  - {name: a, image: i, command: c, timeout: 1m}\n"
    catalogue.write_text("tasks:\n" + entry + entry)
    with pytest.raises(ValueError, match="duplicate"):
        tasks.load_catalogue(catalogue)


def test_every_catalogue_image_has_a_digest():
    """`scripts/refresh_digests.py` pins them; a new task needs a run of it. The fetcher service is the exception
    until its image exists (DEV-1269)."""
    for task in tasks.all_tasks():
        for image in task.images or (task.image,):
            assert tasks.image_ref(task, image if task.images else None).startswith(f"{image}@sha256:")


def test_no_placeholder_digest():
    """An all-zero digest is the placeholder of an image that is not published yet (llm_v2 until sc-images#71 is
    merged and built); it must be replaced by `scripts/refresh_digests.py` before the catalogue ships."""
    for task in tasks.all_tasks():
        for digest in (task.digest, *task.image_digests.values()):
            assert digest is None or set(digest.removeprefix("sha256:")) != {"0"}, f"{task.name}: placeholder digest"


def test_load_catalogue_rejects_duplicate_yaml_keys(tmp_path):
    catalogue = tmp_path / "tasks.yaml"
    catalogue.write_text(
        "tasks:\n  - name: v\n    images: [a, b]\n    digests:\n      a: sha256:1\n      a: sha256:2\n    timeout: 1m\n"
    )
    with pytest.raises(ValueError, match=r"duplicate YAML keys \['a'\]"):
        tasks.load_catalogue(catalogue)


# --------------------------------------------------------------------------- task groups

GROUP = """\
tasks:
  - name: g
    image: x/g:main
    digest: sha256:gg
    command: --common
    entrypoint: [/run]
    timeout: 20m
    stop_codes: [3]
    setup: {command: --plan, timeout: 5m}
    subtasks:
      - name: small
        command: --models a/small
        artifacts: [{id: small, hf: a/small}]
      - name: big
        command: --model-urls https://h/x/big.gguf
        artifacts: [{id: big, url: https://h/x/big.gguf}]
        timeout: 1h
        revision: 2
  - {name: plain, image: x/p:main, command: run, timeout: 1m}
"""


def load_group(tmp_path, text=GROUP):
    path = tmp_path / "tasks.yaml"
    path.write_text(text)
    return {t.name: t for t in tasks.load_catalogue(path)}


def test_group_entry_becomes_subtasks_and_a_setup(tmp_path):
    found = load_group(tmp_path)
    assert list(found) == ["g__small", "g__big", "g__setup", "plain"]
    small, big, setup = found["g__small"], found["g__big"], found["g__setup"]
    assert (small.group, small.position, big.position) == ("g", 0, 1)
    assert small.command == "--common --models a/small" and small.timeout == timedelta(minutes=20)
    assert big.timeout == timedelta(hours=1) and big.revision == 2 and big.stop_codes == (3,)
    assert small.artifacts[0].hf == "a/small" and big.artifacts[0].url == "https://h/x/big.gguf"
    assert setup.setup and setup.command == "--common --plan" and setup.timeout == timedelta(minutes=5)
    assert found["plain"].group is None and not found["plain"].artifacts


def test_subtask_hash_changes_with_its_own_inputs_or_the_group_image_only(tmp_path):
    found = load_group(tmp_path)
    small, big = (tasks.task_hash(found[n]) for n in ("g__small", "g__big"))
    assert small != big
    other = load_group(tmp_path, GROUP.replace("a/small", "a/smaller"))
    assert tasks.task_hash(other["g__small"]) != small and tasks.task_hash(other["g__big"]) == big
    image = load_group(tmp_path, GROUP.replace("x/g:main", "x/g:next"))
    assert tasks.task_hash(image["g__small"]) != small and tasks.task_hash(image["g__big"]) != big
    command = load_group(tmp_path, GROUP.replace("--common", "--other"))
    assert tasks.task_hash(command["g__small"]) != small
    digest = load_group(tmp_path, GROUP.replace("sha256:gg", "sha256:hh"))
    assert tasks.task_hash(digest["g__small"]) == small and tasks.task_hash(digest["g__big"]) == big


@pytest.mark.parametrize(
    "bad",
    [
        "{name: a__b, command: c}",  # the separator is the group's
        "{name: ok, command: c, artifacts: [{id: x}]}",  # neither url nor hf
        "{name: ok, command: c, artifacts: [{id: x, url: u, hf: r}]}",
        "{name: ok, command: c, artifacts: [{id: x, url: 'https://h/f.gguf?download=1'}]}",
        "{name: ok, command: c, artifacts: [{id: x, url: 'https://h/f.gguf#a'}]}",
        "{name: ok, command: c, artifacts: [{id: X, hf: r}]}",
        "{name: ok, command: c, unknown: 1}",
    ],
)
def test_bad_subtask_is_rejected(tmp_path, bad):
    text = f"tasks:\n  - name: g\n    image: i\n    timeout: 1m\n    subtasks:\n      - {bad}\n"
    with pytest.raises(ValueError):
        load_group(tmp_path, text)


def test_catalogue_groups_cover_the_models_of_the_monolithic_images():
    llm = [t for t in tasks.all_tasks() if t.group == "llm"]
    assert [t.name for t in llm] == [
        f"llm__{n}" for n in ("smollm_135m", "qwen_0_5b", "gemma_2b", "llama_7b", "phi_4", "llama_3_3_70b")
    ]
    assert [t.artifacts[0].url.rsplit("/", 1)[-1] for t in llm] == [
        "SmolLM-135M.Q4_K_M.gguf",
        "qwen1_5-0_5b-chat-q4_k_m.gguf",
        "gemma-2b.Q4_K_M.gguf",
        "llama-7b.Q4_K_M.gguf",
        "phi-4-q4.gguf",
        "Llama-3.3-70B-Instruct-Q4_K_M.gguf",
    ]
    vllm = [t for t in tasks.all_tasks() if t.group == "vllm"]
    assert [a.hf for t in vllm for a in t.artifacts] == [
        "HuggingFaceTB/SmolLM2-135M-Instruct",
        "Qwen/Qwen2.5-0.5B-Instruct",
        "google/gemma-2-2b-it",
        "meta-llama/Llama-3.1-8B-Instruct",
        "microsoft/phi-4",
        "casperhansen/llama-3.3-70b-instruct-awq",
    ]
    assert all(f"--models {t.artifacts[0].hf}" in t.command for t in vllm)
    assert all(t.stop_codes == (3,) for t in llm + vllm)
    assert tasks.get_setup("vllm").command == "--probe-only --plan-only" and tasks.get_setup("llm") is None


def test_llm_v2_runs_the_new_lineup_in_ascending_size_order():
    v2 = [t for t in tasks.all_tasks() if t.group == "llm_v2"]
    assert [t.name for t in v2] == [
        f"llm_v2__{n}"
        for n in ("qwen3_5_0_8b", "qwen3_5_9b", "gemma_4_26b_a4b", "gemma_4_31b", "qwen4_35b_a3b", "llama_3_3_70b")
    ]
    assert all(t.stop_codes == (3, 5) and t.image.endswith(":llama-b13326") for t in v2)
    # llm_v2 runs before llm, so the Llama 3.3 70B file they share is not held by llm while Qwen4 needs the disk
    assert v2[0].priority < tasks.get_task("llm__llama_3_3_70b").priority
    assert all(t.command.endswith("--no-download --keep-models") for t in v2)
    assert all(t.command.split()[0] == "--model-urls" and t.command.split()[1] == t.artifacts[0].url for t in v2)
    qwen4 = tasks.get_task("llm_v2__qwen4_35b_a3b")
    assert [a.url.rsplit("-", 3)[-3:] for a in qwen4.artifacts] == [
        ["00001", "of", "00003.gguf"],
        ["00002", "of", "00003.gguf"],
        ["00003", "of", "00003.gguf"],
    ]
    assert len({a.url.rsplit("-", 3)[0] for a in qwen4.artifacts}) == 1  # parts of one model in one revision
    # the same file and artifact id as the llm task, so a node downloads it once
    assert tasks.get_task("llm_v2__llama_3_3_70b").artifacts == tasks.get_task("llm__llama_3_3_70b").artifacts


def test_model_names_stop_at_the_next_flag():
    task = replace(tasks.get_task("llm__phi_4"), command="--model-urls https://h/a/x.gguf --no-download --keep-models")
    assert tasks.model_names(task) >= {"x.gguf"} and "--no-download" not in tasks.model_names(task)
    task = replace(tasks.get_task("vllm__phi_4"), command="--models a/b c/d --probe-only")
    assert {"a/b", "c/d"} <= tasks.model_names(task) and "--probe-only" not in tasks.model_names(task)


def test_artifact_ids_are_unique_across_the_catalogue(tmp_path):
    ids = [a.id for t in tasks.all_tasks() for a in t.artifacts]
    assert len(set(ids)) == 19 and "llm_phi_4" in ids and "vllm_phi_4" in ids
    assert ids.count("llm_llama_3_3_70b") == 2  # llm and llm_v2 share the file of Llama 3.3 70B
    clash = GROUP.replace("id: big", "id: small")
    with pytest.raises(ValueError, match="two different artifacts"):
        load_group(tmp_path, clash)


def test_models_map_to_subtask_keys():
    assert tasks.subtask_for_model("llm", "gemma-2b.Q4_K_M.gguf") == "llm__gemma_2b"
    assert tasks.subtask_for_model("vllm", "meta-llama/Llama-3.1-8B-Instruct") == "vllm__llama_8b"
    assert tasks.subtask_for_model("vllm", "smol_135m") == "vllm__smol_135m"
    assert tasks.subtask_for_model("vllm", "no/such") is None
    assert tasks.subtask_for_model("llm", "gemma-2b.Q4_K_M.gguf") != tasks.subtask_for_model(
        "vllm", "gemma-2b.Q4_K_M.gguf"
    )
    assert tasks.subtask_hash("llm", "gemma_2b") == tasks.task_hash(tasks.get_task("llm__gemma_2b"))


def test_select_tasks_expands_groups_and_keeper_uses_group_names():
    assert [t.name for t in tasks.select_tasks(["llm"])] == [t.name for t in tasks.all_tasks() if t.group == "llm"]
    assert [t.name for t in tasks.select_tasks(["llm__phi_4", "membench"])] == ["membench", "llm__phi_4"]
    assert "llm__phi_4" in {t.name for t in tasks.select_tasks([])}
    assert "llm__setup" not in {t.name for t in tasks.all_tasks()} and not tasks.all_tasks()[0].setup
    assert tasks.parent_names(["llm__phi_4", "llm__gemma_2b", "vllm__phi_4", "membench"]) == ["llm", "vllm", "membench"]


def test_setup_keys_and_fetcher_service():
    setup = tasks.get_setup("vllm")
    key = tasks.setup_key(setup, setup.images[0])
    assert key == "vllm-setup-benchmark-vllm-gpu" and tasks.setup_of_key(key) is setup
    assert tasks.setup_of_key("vllm__phi_4") is None and tasks.setup_of_key("lscpu") is None
    service = tasks.get_service("fetcher")
    assert service.image == "ghcr.io/sparecores/fetcher:main" and service.secrets == ("huggingface",)


def test_vllm_setup_downloads_its_probe_model_as_the_first_subtask_does():
    setup = tasks.get_setup("vllm")
    assert setup.artifacts == tasks.get_task("vllm__smol_135m").artifacts and setup.artifacts


OWN_IMAGE_GROUP = """\
tasks:
  - name: g
    image: x/g:old
    digest: sha256:old
    command: --common
    entrypoint: [/run]
    timeout: 20m
    subtasks:
      - {name: frozen, command: --a}
      - {name: newer, command: --b, image: 'x/g:new', digest: 'sha256:new'}
"""


def test_subtask_runs_its_own_image_and_hashes_with_it(tmp_path):
    found = load_group(tmp_path, OWN_IMAGE_GROUP)
    frozen, newer = found["g__frozen"], found["g__newer"]
    assert (newer.image, newer.digest) == ("x/g:new", "sha256:new")
    assert tasks.image_ref(frozen) == "x/g:old@sha256:old" and tasks.image_ref(newer) == "x/g:new@sha256:new"
    assert newer.entrypoint == frozen.entrypoint and newer.command == "--common --b"
    # the hash input is the subtask's own image; a subtask without an override hashes as before
    assert tasks.task_hash(newer) == tasks.task_hash(replace(frozen, command="--common --b", image="x/g:new"))
    assert tasks.task_hash(newer) != tasks.task_hash(replace(newer, image="x/g:old"))
    plain = load_group(
        tmp_path,
        OWN_IMAGE_GROUP.replace("      - {name: newer, command: --b, image: 'x/g:new', digest: 'sha256:new'}\n", ""),
    )
    assert tasks.task_hash(plain["g__frozen"]) == tasks.task_hash(frozen)


def test_step_pod_of_a_subtask_uses_its_own_image(tmp_path, monkeypatch):
    monkeypatch.setattr(tasks, "get_setup", lambda group: None)
    found = load_group(tmp_path, OWN_IMAGE_GROUP)
    facts = node(gpu=False)
    images = [steps.next_step([found[n]], {}, facts, index=1).containers[0].image for n in ("g__frozen", "g__newer")]
    assert images == ["x/g:old@sha256:old", "x/g:new@sha256:new"]


@pytest.mark.parametrize(
    "edit",
    [
        ("image: 'x/g:new', digest: 'sha256:new'", "digest: 'sha256:new'"),  # digest without image
        ("    subtasks:", "    images: [x/g:old]\n    subtasks:"),  # a ladder chooses the image
        ("    subtasks:", "    setup: {command: --plan, timeout: 5m}\n    subtasks:"),  # the setup's image rules
    ],
)
def test_bad_subtask_image_override_is_rejected(tmp_path, edit):
    with pytest.raises(ValueError):
        load_group(tmp_path, OWN_IMAGE_GROUP.replace(*edit))


def test_subtask_image_without_digest_has_no_image_ref(tmp_path):
    found = load_group(tmp_path, OWN_IMAGE_GROUP.replace(", digest: 'sha256:new'", ""))
    assert found["g__newer"].image == "x/g:new" and found["g__newer"].digest is None
    with pytest.raises(ValueError, match="no digest"):
        tasks.image_ref(found["g__newer"])
