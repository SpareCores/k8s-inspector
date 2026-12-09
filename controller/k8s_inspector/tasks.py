"""The task catalogue, the task hash and task selection.

Owner: tasks agent. Implements docs/reference/tasks.md. The catalogue is data in `catalogue/tasks.yaml`
(next to this file, shipped with the package, conventions at the top of the file), ported from sc-inspector
`inspector/tasks.py` and `dbaas_tasks.py`; this module loads it into `model.TaskDef`s.

The hash equals sc-inspector's `lib.task_hash` byte for byte (golden test against hashes computed from the legacy
module and present in the sc-inspector-data metas): SHA-1 over the sorted keys of {command, transform_output, image,
workload_proxy, durability} that the task has, each key name (ascii) followed by `str(value)`; `transform_output` is
the concatenation of the legacy `inspect.getsource` text of each transform function. A key counts as "had" when
the legacy task object has the attribute: `command` and `image` always (None command hashes as "None"),
`workload_proxy` and `durability` only when not None.
A subtask (`<group>__<sub>`) hashes like any task: its `command` is the group's command plus its own, and when it
has `artifacts`, their JSON (`artifact_specs`) joins the key set as `artifacts`.
With `revision > 0`, `revision` joins the key set before sorting (docs say "a sixth key" without an order; no
existing hash is affected, so this is a free choice).
"""

import hashlib
import itertools
import json
import os
import re
import shlex
from collections.abc import Sequence
from dataclasses import replace
from datetime import timedelta
from functools import cache
from pathlib import Path

import yaml

from k8s_inspector.model import Artifact, NodeFacts, ServiceDef, TaskDef

# Verbatim legacy source of each transform function (`inspect.getsource` text of sc-inspector
# inspector/transform.py `raw` and `fetch_geekbench_results`, including the trailing newline). Part of the
# hash, so it must never be reformatted. Keys are the names used in TaskDef.transforms.
TRANSFORM_SOURCES: dict[str, str] = {
    "raw": r"""def raw(meta, task, task_dir, stdout, stderr) -> list[str]:
    outputs: list[str] = []
    for name in ("stdout", "stderr"):
        path = os.path.join(task_dir, name)
        data = locals()[name]
        if len(data):
            with open(path, "wb") as f:
                f.write(data)
            outputs.append(name)
        elif os.path.exists(path):
            # Drop stale stream from a prior run so meta.outputs matches the tree.
            os.remove(path)

    return outputs
""",
    "fetch_geekbench_results": r"""def fetch_geekbench_results(meta, task, task_dir, stdout, stderr) -> list[str]:
    from geekbench import (
        geekbench_html_to_json,
        geekbench_upload_document_from_stderr,
        geekbench_upload_document_to_json,
    )

    outputs: list[str] = []
    document = geekbench_upload_document_from_stderr(stderr)
    if document:
        results = geekbench_upload_document_to_json(document)
    else:
        urls = re.findall(
            re.compile(r'https://[^\s"]*/v6/cpu[^\s"]*'), stdout.decode("utf-8")
        )
        if not urls:
            return outputs
        # float timeout = connect+read budget (requests sessions.py / adapters)
        res = requests.get(urls[0], timeout=60)
        assert 200 <= res.status_code < 300, f"Status code is {res.status_code}"
        results = geekbench_html_to_json(res.text)
    with open(os.path.join(task_dir, "results.json"), "w") as f:
        json.dump(results, f, indent=2)
    outputs.append("results.json")

    return outputs
""",
}

CATALOGUE_PATH = Path(__file__).parent / "catalogue" / "tasks.yaml"

_NAME = re.compile(r"[a-z0-9_]+")
_DURATION = re.compile(r"(?:\d+[smh])+")
_DURATION_PART = re.compile(r"(\d+)([smh])")
_SECONDS = {"s": 1, "m": 60, "h": 3600}

# YAML keys that are copied as they are; the others are converted in `_task_from_yaml`.
_PLAIN_KEYS = {
    "digest",
    "version_command",
    "priority",
    "parallel",
    "parse",
    "memory_cap",
    "shm_gib",
    "gpu",
    "host_network",
    "precheck_command",
    "precheck_regex",
    "workload_proxy",
    "dbaas",
    "keeper_gated",
    "durability",
    "revision",
    "spot",
    "models_cache",
}
_TUPLE_KEYS = {"entrypoint", "transforms", "secrets", "collect", "large_outputs"}
_OTHER_KEYS = {"name", "command", "image", "images", "digests", "timeout", "env", "privileges"}
_GROUP_KEYS = {"subtasks", "setup", "stop_codes"}  # of a task entry that is a group
_SUBTASK_KEYS = {"name", "command", "artifacts", "timeout", "revision", "image", "digest"}
_SETUP_KEYS = {"command", "timeout", "artifacts"}
_ARTIFACT_KEYS = {"id", "url", "hf", "revision"}
SUBTASK_SEPARATOR = "__"


def _parse_duration(text: str) -> timedelta:
    if not _DURATION.fullmatch(text):
        raise ValueError(f"bad duration {text!r}, expected for example 30s, 40m, 26h or 1h30m")
    seconds = sum(int(n) * _SECONDS[unit] for n, unit in _DURATION_PART.findall(text))
    return timedelta(seconds=seconds)


def _task_from_yaml(entry: dict) -> TaskDef:
    unknown = entry.keys() - _PLAIN_KEYS - _TUPLE_KEYS - _OTHER_KEYS
    if unknown:
        raise ValueError(f"task {entry.get('name')!r}: unknown keys {sorted(unknown)}")
    name = entry.get("name", "")
    if not _NAME.fullmatch(name):
        raise ValueError(f"bad task name {name!r}: lowercase letters, digits and underscore only")
    if "timeout" not in entry:
        raise ValueError(f"task {name}: timeout is required")

    fields: dict = {key: entry[key] for key in _PLAIN_KEYS if key in entry}
    fields.update({key: tuple(entry[key]) for key in _TUPLE_KEYS if key in entry})
    fields["name"] = name
    fields["timeout"] = _parse_duration(entry["timeout"])
    fields["env"] = tuple((key, str(value)) for key, value in entry.get("env", {}).items())
    fields["privileges"] = frozenset(entry.get("privileges", ()))
    fields["command"] = entry.get("command")  # a missing key is null
    if "priority" in fields:
        fields["priority"] = float(fields["priority"])

    if "images" in entry:  # vLLM ladder: the hashed image is the three joined with "|"
        fields["images"] = tuple(entry["images"])
        fields["image"] = "|".join(entry["images"])
        fields["image_digests"] = dict(entry.get("digests", {}))
    elif "image" in entry:
        fields["image"] = entry["image"]
    else:
        raise ValueError(f"task {name}: image or images is required")

    if "host_network" in fields and not isinstance(fields["host_network"], bool):
        raise ValueError(f"task {name}: host_network must be true or false, not {fields['host_network']!r}")
    if fields.get("host_network") is False and fields.get("parallel"):
        raise ValueError(
            f"task {name}: host_network: false cannot be combined with parallel: true "
            "(the probe step is on the host network)"
        )
    for transform in fields.get("transforms", ()):
        if transform not in TRANSFORM_SOURCES:
            raise ValueError(f"task {name}: unknown transform {transform!r}")
    return TaskDef(**fields)


def _artifact(task: str, item: dict) -> Artifact:
    unknown = item.keys() - _ARTIFACT_KEYS
    if unknown or not _NAME.fullmatch(str(item.get("id", ""))) or ("url" in item) == ("hf" in item):
        raise ValueError(f"task {task}: bad artifact {item!r}: id and exactly one of url or hf")
    if any(c in str(item.get("url", "")) for c in "?#"):
        raise ValueError(f"task {task}: artifact URL without query string or fragment: {item['url']!r}")
    return Artifact(**item)


def _join(*commands: str | None) -> str | None:
    return " ".join(c for c in commands if c) or None


def _group_from_yaml(entry: dict) -> list[TaskDef]:
    """The subtasks of a group entry in list order, then its setup task if it has one. They carry everything of the
    group's entry (image, entrypoint, env, ...); a subtask's `timeout` defaults to the group's. A subtask may run its
    own `image` (with its `digest`) instead, in a group without a setup or ladder."""
    group = entry["name"]
    base = _task_from_yaml({k: v for k, v in entry.items() if k not in _GROUP_KEYS} | {"timeout": "1s"})
    base_timeout = _parse_duration(entry["timeout"]) if "timeout" in entry else None
    stop_codes = tuple(entry.get("stop_codes", ()))
    result = []
    for position, item in enumerate(entry["subtasks"]):
        unknown = item.keys() - _SUBTASK_KEYS
        sub = item.get("name", "")
        if unknown or not _NAME.fullmatch(sub) or SUBTASK_SEPARATOR in sub:
            raise ValueError(f"group {group}: bad subtask {item!r}")
        timeout = _parse_duration(item["timeout"]) if "timeout" in item else base_timeout
        if timeout is None:
            raise ValueError(f"group {group}: subtask {sub} has no timeout")
        if ("image" in item) != ("digest" in item):
            raise ValueError(f"group {group}: subtask {sub}: image and digest go together")
        if "image" in item and ("setup" in entry or "images" in entry):
            raise ValueError(f"group {group}: subtask {sub}: no image override in a group with a setup or images")
        own_image = {"image": item["image"], "digest": item["digest"]} if "image" in item else {}
        result.append(
            replace(
                base,
                **own_image,
                name=f"{group}{SUBTASK_SEPARATOR}{sub}",
                group=group,
                position=position,
                command=_join(base.command, item.get("command")),
                timeout=timeout,
                artifacts=tuple(_artifact(f"{group}{SUBTASK_SEPARATOR}{sub}", a) for a in item.get("artifacts", ())),
                stop_codes=stop_codes,
                revision=item.get("revision", base.revision),
            )
        )
    if "setup" in entry:
        setup = entry["setup"]
        if setup.keys() - _SETUP_KEYS or not {"command", "timeout"} <= setup.keys():
            raise ValueError(f"group {group}: setup needs command and timeout, and may have artifacts")
        result.append(
            replace(
                base,
                name=f"{group}{SUBTASK_SEPARATOR}setup",
                group=group,
                command=_join(base.command, setup["command"]),
                timeout=_parse_duration(setup["timeout"]),
                artifacts=tuple(_artifact(f"{group}{SUBTASK_SEPARATOR}setup", a) for a in setup.get("artifacts", ())),
                setup=True,
            )
        )
    return result


class _UniqueKeyLoader(yaml.SafeLoader):
    """YAML loader that rejects a mapping key given twice (PyYAML keeps the last one silently)."""

    def construct_mapping(self, node, deep=False):
        keys = [self.construct_object(key_node, deep=True) for key_node, _ in node.value]
        duplicates = sorted({str(key) for key in keys if keys.count(key) > 1})
        if duplicates:
            raise ValueError(f"duplicate YAML keys {duplicates} (line {node.start_mark.line + 1})")
        return super().construct_mapping(node, deep)


def _load(path: Path) -> tuple[list[TaskDef], dict[str, ServiceDef]]:
    doc = yaml.load(path.read_text(), Loader=_UniqueKeyLoader)  # noqa: S506 (SafeLoader subclass)
    tasks = []
    for entry in doc["tasks"]:
        tasks += _group_from_yaml(entry) if "subtasks" in entry else [_task_from_yaml(entry)]
    names = [task.name for task in tasks]
    duplicates = sorted({name for name in names if names.count(name) > 1})
    if duplicates:
        raise ValueError(f"duplicate task names: {duplicates}")
    seen: dict[str, Artifact] = {}  # the fetcher keys everything by artifact id: one id, one file
    for task in tasks:
        for artifact in task.artifacts:
            if seen.setdefault(artifact.id, artifact) != artifact:
                raise ValueError(f"artifact id {artifact.id!r} of task {task.name} names two different artifacts")
    services = {
        e["name"]: ServiceDef(e["name"], e["image"], e.get("digest"), tuple(e.get("secrets", ())))
        for e in doc.get("services", [])
    }
    return tasks, services


def load_catalogue(path: Path = CATALOGUE_PATH) -> list[TaskDef]:
    """Parse the YAML into TaskDefs, a group entry as its subtasks and setup (durations like `40m`/`26h`, `digest`
    optional), validating names (lowercase `[a-z0-9_]`), that every transform name is in `TRANSFORM_SOURCES`, that no
    YAML key is duplicated and that an artifact id names one artifact."""
    return _load(path)[0]


def run_order(task: TaskDef) -> tuple:
    """Order of tasks of the same priority: by name, subtasks of a group in list order."""
    return (task.group or task.name, task.position, task.name)


@cache
def _loaded() -> tuple[list[TaskDef], dict[str, ServiceDef]]:
    return _load(CATALOGUE_PATH)


@cache
def _catalogue() -> tuple[TaskDef, ...]:
    schedulable = (t for t in _loaded()[0] if not t.setup)
    return tuple(sorted(schedulable, key=lambda task: (task.priority, not task.parallel, *run_order(task))))


@cache
def _setups() -> dict[str, TaskDef]:
    return {t.group: t for t in _loaded()[0] if t.setup}


def all_tasks() -> list[TaskDef]:
    """Every runnable task of the catalogue (subtasks, not their groups or setups), ordered by (priority, not
    parallel, name; subtasks in list order). Cached. The legacy `timing` task is not in the catalogue: timing
    files are publisher output."""
    return list(_catalogue())


def get_task(name: str) -> TaskDef:
    """Raise `KeyError` for an unknown name."""
    for task in _catalogue():
        if task.name == name:
            return task
    raise KeyError(name)


def parent_of(task: TaskDef) -> str:
    """The name Keeper knows the task by: its group, else the task itself."""
    return task.group or task.name


def parent_names(names: Sequence[str]) -> list[str]:
    """`names` as Keeper names (`parent_of`), each once, in order. An unknown name stays as it is."""
    known = {t.name: parent_of(t) for t in _catalogue()}
    return list(dict.fromkeys(known.get(name, name) for name in names))


def get_setup(group: str) -> TaskDef | None:
    """The setup task of a group, None when it has none."""
    return _setups().get(group)


def setup_key(setup: TaskDef, image: str) -> str:
    """Output prefix of the setup run in a ladder image (a group without a ladder: its one image)."""
    label = image.rsplit("/", 1)[-1].split("@", 1)[0].split(":", 1)[0]
    return f"{setup.group}-setup-{label}"


def setup_of_key(key: str) -> TaskDef | None:
    """The setup task whose run has the output prefix `key`, None for any other key."""
    for setup in _setups().values():
        if key.startswith(f"{setup.group}-setup-"):
            return setup
    return None


def get_service(name: str) -> ServiceDef:
    return _loaded()[1][name]


def artifact_specs(task: TaskDef) -> list[dict]:
    """The artifacts of a task as the fetcher protocol writes them: `{"id", "url"}` or `{"id", "hf"[, "revision"]}`."""
    return [{k: v for k, v in vars(a).items() if v is not None} for a in task.artifacts]


def model_names(task: TaskDef) -> set[str]:
    """What the images call the models of a subtask: file names of its URL artifacts (llm `model_filename`),
    Hugging Face repositories and the values of its `--models` and `--model-urls` arguments (vllm model ids)."""
    names = {os.path.basename(a.url.split("?")[0]) for a in task.artifacts if a.url}
    names |= {a.hf for a in task.artifacts if a.hf}
    words = shlex.split(task.command or "")
    for flag in ("--models", "--model-urls"):
        if flag in words:
            values = itertools.takewhile(lambda w: not w.startswith("--"), words[words.index(flag) + 1 :])
            names.update(os.path.basename(w) if w.startswith("http") else w for w in values)
    return names


def subtask_for_model(group: str, model: str) -> str | None:
    """The key of the subtask of `group` that benchmarks `model` (an llm model file name or a vllm model id), or
    None. The subtask's own name and key are accepted too."""
    for task in _catalogue():
        if task.group == group and model in (task.name, task.name.split(SUBTASK_SEPARATOR, 1)[1], *model_names(task)):
            return task.name
    return None


def subtask_hash(group: str, sub: str) -> str:
    """`task_hash` of the subtask `<group>__<sub>` of the current catalogue."""
    return task_hash(get_task(f"{group}{SUBTASK_SEPARATOR}{sub}"))


def task_hash(task: TaskDef) -> str:
    """Legacy-compatible hash, see the module docstring."""
    values: dict[str, object] = {
        "command": task.command,
        "transform_output": "".join(TRANSFORM_SOURCES[name] for name in task.transforms),
        "image": task.image,
    }
    if task.artifacts:
        values["artifacts"] = json.dumps(artifact_specs(task), sort_keys=True, separators=(",", ":"))
    if task.workload_proxy is not None:
        values["workload_proxy"] = task.workload_proxy
    if task.durability is not None:
        values["durability"] = task.durability
    if task.revision > 0:
        values["revision"] = task.revision

    digest = hashlib.sha1()
    for key in sorted(values):
        digest.update(key.encode("ascii"))
        digest.update(str(values[key]).encode("ascii"))
    return digest.hexdigest()


def image_ref(task: TaskDef, image: str | None = None) -> str:
    """Pod image reference: `<image>@<digest>` (digest of the task); `image` selects a rung of the vLLM
    ladder, default `task.image`. Raise `ValueError` when the task has no digest."""
    if task.images:  # the ladder: a rung must be named, each has its own digest
        if image not in task.images:
            raise ValueError(f"task {task.name}: image must be one of {list(task.images)}, got {image!r}")
        digest = task.image_digests.get(image)
    else:
        if image not in (None, task.image):
            raise ValueError(f"task {task.name}: unknown image {image!r}")
        image = task.image
        digest = task.digest
    if digest is None:
        raise ValueError(f"task {task.name}: no digest for image {image}")
    return f"{image}@{digest}"


def select_tasks(names: list[str]) -> list[TaskDef]:
    """The tasks of a run: `names` (a group name stands for its subtasks; empty = every server task of the
    catalogue, except the DBaaS and `keeper_gated` tasks, which only run when named), ordered like `all_tasks()`.
    Raise `ValueError` on unknown names. Eligibility (Keeper block reasons, due-ness) is the planner's job."""
    known = {task.name for task in _catalogue()} | {task.group for task in _catalogue()}
    unknown = sorted(set(names) - known)
    if unknown:
        raise ValueError(f"unknown tasks: {unknown}")
    if not names:
        return [task for task in _catalogue() if not task.dbaas and not task.keeper_gated]
    return [task for task in _catalogue() if task.name in names or task.group in names]  # a group name: all subtasks


def precheck(task: TaskDef, facts: NodeFacts) -> str | None:
    """None when the task may run on the node, else the reason text for exit code -3 (for example
    "GPU task on a node without an NVIDIA GPU": `task.gpu` and `not facts.has_nvidia_gpu`)."""
    if task.gpu and not facts.has_nvidia_gpu:
        return "GPU task on a node without an NVIDIA GPU"
    return None


def allows_spot(tasks: list[TaskDef], spot_max_task_minutes: int) -> bool:
    """False when any task has `spot=False` or a timeout above `spot_max_task_minutes` (spot.md rule 6)."""
    limit = timedelta(minutes=spot_max_task_minutes)
    return all(task.spot and task.timeout <= limit for task in tasks)
