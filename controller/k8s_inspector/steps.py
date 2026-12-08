"""Step sequencing and the adaptive decisions of a run: what Pod comes next.

Owner: steps agent. Implements run-model.md "Steps" and gpu.md "k8s-inspector side"; ports sc-inspector's
GPU-first-then-CPU retry, the image ladder of a group's setup (vLLM: setup in the GPU, CPU and AVX2 images in
turn, the subtasks run in the first image whose setup succeeded, the GPU image is skipped below compute capability
8.0) and the nvbandwidth `-b` buffer size.

Pure functions, no I/O. They are stateless: all state is the finished outcomes of this run, which the
runner keeps in `status.tasks` and re-reads from object storage after a restart. The setup keys of a group
(`<group>-setup-<image>`, `tasks.setup_key`) are ordinary entries.
"""

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import timedelta

from k8s_inspector.dbaas_bench import pgbench_env
from k8s_inspector.model import ExitCode, NodeFacts, Reason, Step, StepContainer, TaskDef, TaskOutcome
from k8s_inspector.tasks import (
    all_tasks,
    artifact_specs,
    get_setup,
    image_ref,
    run_order,
    setup_key,
    setup_of_key,
    subtask_for_model,
)

PROBE_STEP_NAME = "01-probes"
VLLM_MIN_GPU_COMPUTE_CAP = (8, 0)  # the GPU image ships Ampere+ kernels only
NVBANDWIDTH_BUFFER_MIB = 512
NVBANDWIDTH_BUFFER_MIB_LOW_VRAM = 256
NVBANDWIDTH_LOW_VRAM_MIB = 2048  # bidirectional copy needs 3x the buffer on the GPU; unknown VRAM counts as low


def _container(task: TaskDef) -> StepContainer:
    return StepContainer(key=task.name, task=task, image=image_ref(task))


def probe_step(tasks: Sequence[TaskDef], *, index: int = 1) -> Step | None:
    """The parallel hardware-probe step: one container per `parallel` task (dmidecode, lshw, lscpu, lstopo,
    virtualization, nvidia_smi; `gpu_facts` is added by the catalogue like any task). None when the
    selection has no parallel task. `nvidia_smi` and `gpu_facts` are included only on GPU types, which the
    caller expresses by passing only the tasks it wants (precheck result)."""
    probes = [t for t in tasks if t.parallel]
    if not probes:
        return None
    name = PROBE_STEP_NAME if index == 1 else f"{index:02d}-probes"
    return Step(
        index=index,
        name=name,
        containers=tuple(_container(t) for t in probes),
        gpu_runtime=any(t.gpu for t in probes),
    )


# --------------------------------------------------------------------------- group setup and image ladder


@dataclass(frozen=True)
class SetupPlan:
    """What a group's setup printed (docs/reference/tasks.md "Task groups"): variables for every subtask and the
    subtasks that cannot run on the node, by key with the reason."""

    env: tuple[tuple[str, str], ...] = ()
    skip: Mapping[str, str] = field(default_factory=dict)


def parse_setup_plan(setup: TaskDef, stdout: bytes) -> SetupPlan:
    """The plan in the setup's stdout: its last line that is a JSON object `{"env": {...}, "skip": {<model>:
    <reason>}}`. A skip key is a model name of one subtask (`tasks.subtask_for_model`); an unknown one is ignored.
    Raise `ValueError` when there is no such line or it is malformed."""
    lines = [line for line in stdout.decode(errors="replace").splitlines() if line.lstrip().startswith("{")]
    for line in reversed(lines):
        try:
            doc = json.loads(line)
        except ValueError:
            continue
        env, skip = doc.get("env") or {}, doc.get("skip") or {}
        if not isinstance(doc, dict) or not isinstance(env, dict) or not isinstance(skip, dict):
            raise ValueError("the setup plan is malformed")
        keys = {subtask_for_model(setup.group, model): str(reason) for model, reason in skip.items()}
        return SetupPlan(tuple((str(k), str(v)) for k, v in env.items()), {k: v for k, v in keys.items() if k})
    raise ValueError("the setup printed no plan (a JSON object on its last line)")


def image_label(image: str) -> str:
    """Image name without registry, tag and digest: `benchmark-vllm-gpu`."""
    return image.rsplit("/", 1)[-1].split("@", 1)[0].split(":", 1)[0]


def _rungs(task: TaskDef, facts: NodeFacts) -> list[str]:
    """The images of the task's ladder this node can try, in order (the task's own image without a ladder)."""
    if not task.images:
        return [task.image]
    rungs = []
    for image in task.images:
        if "benchmark-vllm-gpu" in image:
            if not facts.has_nvidia_gpu:
                continue
            if facts.gpu_compute_cap is not None and facts.gpu_compute_cap < VLLM_MIN_GPU_COMPUTE_CAP:
                continue
        if "benchmark-vllm-cpu-avx2" in image and facts.arch == "arm64":
            continue
        rungs.append(image)
    return rungs


def _mode_env(task: TaskDef, image: str) -> tuple[tuple[str, str], ...]:
    return (("BENCHMARK_VLLM_MODE", "gpu" if "benchmark-vllm-gpu" in image else "cpu"),) if task.images else ()


def _ref(task: TaskDef, image: str) -> str:
    return image_ref(task, image if task.images else None)


def _step(task: TaskDef, image: str, key: str, env: tuple[tuple[str, str], ...], index: int) -> Step:
    container = StepContainer(key=key, task=task, image=_ref(task, image), env=(*_mode_env(task, image), *env))
    use_gpu = "benchmark-vllm-gpu" in image if task.images else False
    return Step(index=index, name=f"{index:02d}-{key.replace('_', '-')}", containers=(container,), gpu_runtime=use_gpu)


def setup_step(setup: TaskDef, finished: Mapping[str, TaskOutcome], facts: NodeFacts, index: int) -> Step | None:
    """The setup in the next image of its ladder that has no outcome yet, None once an image succeeded or every
    image failed. `finished` must hold the outcomes of this attempt only: the verdict is the node's."""
    for image in _rungs(setup, facts):
        outcome = finished.get(setup_key(setup, image))
        if outcome is None:
            return _step(setup, image, setup_key(setup, image), (), index)
        if outcome.exit_code == 0:
            return None
    return None


def setup_image(setup: TaskDef, finished: Mapping[str, TaskOutcome], facts: NodeFacts) -> str | None:
    """The first image whose setup succeeded (the subtasks run in it), None while none did."""
    for image in _rungs(setup, facts):
        outcome = finished.get(setup_key(setup, image))
        if outcome is None:
            return None
        if outcome.exit_code == 0:
            return image
    return None


def setup_failure(setup: TaskDef, finished: Mapping[str, TaskOutcome], facts: NodeFacts) -> str | None:
    """The error message for the group when every image of the ladder was tried and failed (or none can run here),
    else None. The runner records it as the failure of every due subtask."""
    if setup_step(setup, finished, facts, 0) is not None or setup_image(setup, finished, facts) is not None:
        return None
    errors = []
    for image in _rungs(setup, facts):
        outcome = finished[setup_key(setup, image)]
        errors.append(f"setup {image_label(image)}: {outcome.error_msg or f'exit_code={outcome.exit_code}'}")
    return "; ".join(errors) or "No image passed the setup"


def fetch_queue(due: Sequence[TaskDef]) -> list[dict]:
    """FETCH_QUEUE of the fetcher Pod: every artifact of the due tasks, in the order they run, one entry per
    (artifact, holder): `{"seq": n, "holder": <container key>, "artifact": {...}}`. The artifacts of a group's setup
    come just before those of its first due subtask, one holder per image of the setup's ladder (the setup waits for
    them before any subtask of the group runs)."""
    queue = []

    def add(holder: str, task: TaskDef) -> None:
        for spec in artifact_specs(task):
            queue.append({"seq": len(queue) + 1, "holder": holder, "artifact": spec})

    groups = set()
    for task in sorted(due, key=lambda t: (t.priority, *run_order(t))):
        setup = get_setup(task.group) if task.group and task.group not in groups else None
        groups.add(task.group)
        for image in (setup.images or (setup.image,)) if setup else ():
            add(setup_key(setup, image), setup)
        add(task.name, task)
    return queue


# --------------------------------------------------------------------------- sequencing


def nvbandwidth_command(vram_mib: int | None) -> str:
    low = vram_mib is None or vram_mib <= NVBANDWIDTH_LOW_VRAM_MIB
    return f"nvbandwidth -j -b {NVBANDWIDTH_BUFFER_MIB_LOW_VRAM if low else NVBANDWIDTH_BUFFER_MIB}"


def next_step(
    remaining: Sequence[TaskDef],
    finished: Mapping[str, TaskOutcome],
    facts: NodeFacts,
    *,
    index: int,
    database: dict | None = None,
    plans: Mapping[str, SetupPlan] | None = None,
) -> Step | None:
    """The next step Pod, or None when nothing is left.

    `remaining`: selected tasks without a finished outcome, serial ones only (the probe step is handled by
    `probe_step`), any order. `finished`: outcomes of this run by container key (includes the setup keys of this
    attempt). Picks the lowest priority; applies the adaptive rules:
    - a subtask of a group with a setup: the setup first (next untried image of its ladder, key
      `<group>-setup-<image>`); after the first success the subtask in that image with the setup's variables
      (`plans[group].env`); none succeeded -> skipped, the runner records the failure; the vLLM GPU image is
      skipped when `facts.gpu_compute_cap` < (8, 0) or no GPU.
    - nvbandwidth: command with `-b <MiB>` derived from `facts.gpu_vram_mib`.
    - GPU types: `gpu_runtime=True` for every step; `GPU_VRAM_MIB`/`GPU_COMPUTE_CAP` env where the legacy
      passed them.
    - a DBaaS task (`database` is `RunSpec.database`): the benchmark's variables for that database (`dbaas_bench`).
    `storage` (priority inf) is always last. Subtasks of a group run in list order.
    `index` numbers the Pod (`NN-<task>`).

    A group whose setup failed is skipped (not a reason to stop the run); the runner asks
    `setup_failure` for its error. The legacy passed `GPU_VRAM_MIB`/`GPU_COMPUTE_CAP` to the inspector
    process, never to a task container, so no such env is emitted."""
    # Host-PID tasks (storage) last: they may unmount and overwrite free disks.
    for task in sorted(remaining, key=lambda t: (t.priority, "host_pid" in t.privileges, *run_order(t))):
        setup = get_setup(task.group) if task.group else None
        if setup:
            if step := setup_step(setup, finished, facts, index):
                return step
            image = setup_image(setup, finished, facts)
            if image is None:
                continue
            plan = (plans or {}).get(task.group, SetupPlan())
            return _step(task, image, task.name, plan.env, index)
        command = nvbandwidth_command(facts.gpu_vram_mib) if task.name == "nvbandwidth" else None
        env = pgbench_env(database, facts.vcpus) if task.dbaas and database else ()  # DBaaS: what and how hard to drive
        container = replace(_container(task), command=command, env=env)
        name = f"{index:02d}-{task.name.replace('_', '-')}"
        return Step(index=index, name=name, containers=(container,), gpu_runtime=facts.has_nvidia_gpu)
    return None


def _start_failed(outcome: TaskOutcome) -> bool:
    """The container never ran the task: the runtime refused it, sc-run failed itself or the Pod hung before
    starting (legacy: any exception while starting the GPU container)."""
    return (
        outcome.container_start_error
        or outcome.exit_code == ExitCode.HARNESS_ERROR
        or outcome.error_msg == Reason.IMAGE_PULL_TIMEOUT
    )


def retry_without_gpu(step: Step, outcomes: Mapping[str, TaskOutcome]) -> Step | None:
    """GPU-first-then-CPU: when a container of a `gpu_runtime` step did not start, a step without the
    runtime class with just the containers that did not start (the others ran: their results stand; the runner
    creates the step once). None when no container failed to start, a
    failed container's task has `gpu=True` (no CPU fallback) or it is the vLLM GPU image (a CPU run of it is
    pointless: the ladder moves on to the CPU images)."""
    if not step.gpu_runtime:
        return None
    failed = [c for c in step.containers if c.key in outcomes and _start_failed(outcomes[c.key])]
    if not failed or any(c.task.gpu or ("BENCHMARK_VLLM_MODE", "gpu") in c.env for c in failed):
        return None
    return replace(step, gpu_runtime=False, containers=tuple(failed))


# --------------------------------------------------------------------------- the step in `status.step`


def task_of(key: str) -> TaskDef | None:
    """The catalogue task of a container key (the setup keys of a group belong to its setup task), None when
    unknown."""
    for task in all_tasks():
        if task.name == key:
            return task
    return setup_of_key(key)


def to_status(step: Step) -> dict:
    """The step as stored in `status.step` (camelCase), enough to render and judge its Pod again."""
    containers = []
    for c in step.containers:
        item: dict = {"key": c.key, "image": c.image, "env": dict(c.env)}
        if c.command is not None:
            item["command"] = c.command
        if c.timeout is not None:
            item["timeoutSeconds"] = int(c.timeout.total_seconds())
        containers.append(item)
    return {"index": step.index, "name": step.name, "gpuRuntime": step.gpu_runtime, "containers": containers}


def from_status(data: dict | None) -> Step | None:
    """Inverse of `to_status`; None when there is nothing stored or it no longer matches the catalogue."""
    try:
        containers = []
        for c in (data or {})["containers"]:
            task = task_of(c["key"])
            if task is None:
                return None
            timeout = timedelta(seconds=c["timeoutSeconds"]) if "timeoutSeconds" in c else None
            containers.append(
                StepContainer(c["key"], task, c["image"], c.get("command"), timeout, tuple(c["env"].items()))
            )
        return Step(data["index"], data["name"], tuple(containers), data["gpuRuntime"])
    except KeyError, TypeError, AttributeError:
        return None
