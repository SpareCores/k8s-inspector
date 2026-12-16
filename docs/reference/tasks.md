# Tasks

The task catalogue (`catalogue/tasks.yaml`) describes every benchmark. It is ported from sc-inspector's `tasks.py`
and `dbaas_tasks.py`; the task list, images, commands, timeouts and priorities are the same.

## Fields

| Field | Type | Meaning |
|---|---|---|
| `name` | string | task name, also the directory name in git and in object storage |
| `image` | string | the legacy image reference with tag (`ghcr.io/sparecores/benchmark:main`); **hashed** |
| `digest` | `sha256:…` | pinned multi-arch index digest; Pods use `<image>@<digest>`; **not hashed**; bumped by a weekly pull request (`controller/scripts/refresh_digests.py`; the refresh workflow dispatches CI on it) |
| `images`, `digests` | list, map | vLLM only: the image ladder in setup order and one digest per image (`image` is the three joined with `\|`) |
| `entrypoint` | list | the image's ENTRYPOINT restated (Kubernetes `command` replaces it) |
| `command` | string or null | the legacy command string, arguments of the image as in `docker run <image> <command>`; **hashed** |
| `version_command` | string | legacy value, same semantics as `command`; run before the task, 60 s cap → `meta.version`. `sc-run` runs it with `sh -c`, so the Pod gets `entrypoint` + `version_command` as one shell-quoted line; the legacy text is not a hash input |
| `timeout` | duration | task timeout (`sc-run`); the step deadline adds pull 15 m + version 1 m + upload 10 m + slack |
| `priority`, `parallel` | number, bool | ordering; `parallel: true` tasks form the probe step |
| `transforms` | list | `raw`, `fetch_geekbench_results`; the legacy source text of each transform is part of the hash |
| `parse` | string | `dmidecode`, `openssl`, `stressnglongrun`, `lstopo` (run by the publisher) |
| `privileges` | set | `host_pid` (storage), `db_rlimits` (pgbench) |
| `host_network` | bool, default true | `false`: the step Pod uses its own network namespace (`redis`, `static_web`: [loopback tasks](../explanation/node-profile.md#loopback-tasks)); not hashed |
| `memory_cap` | float | fraction of Node allocatable as the memory limit (0.85 for geekbench, vllm) |
| `shm_gib` | int | `/dev/shm` size in GiB (4 for vllm) |
| `gpu` | bool | needs the GPU (no CPU fallback); a node without an NVIDIA GPU (accelerator labels) → `-3` |
| `precheck_command`, `precheck_regex` | strings | the legacy lshw check, kept for the record; the controller does not run it |
| `secrets` | list | keys of Secret `inspector-secrets` the step gets: `sentinel` → `SENTINEL_API_TOKEN`, `geekbench` → `BENCHMARK_SECRETS_PASSPHRASE`, `huggingface` → `HF_TOKEN` (always for tasks with `models_cache`) |
| `env` | map | fixed variables of the step |
| `collect` | list | extra files to upload (`/tmp/pg-server.log:postgres.log`) |
| `large_outputs` | list | files that get multipart upload slots from the start |
| `workload_proxy`, `durability` | strings | as in sc-inspector; **hashed** |
| `dbaas` | bool, default false | DBaaS task: runs only in a DBaaS run (named explicitly), never in the default selection |
| `keeper_gated` | bool, default false | Keeper allows the task only on an SKU allowlist (`stressnglongrun`); not hashed. A default selection (no `--tasks`) never includes it; naming it in `--tasks` does, and without `--force` Keeper still checks it |
| `revision` | int, default 0 | deliberate rerun; hashed only when > 0, so existing hashes stay equal |
| `spot` | bool, default true | false forces on-demand for runs containing the task (`stressnglongrun`) |
| `models_cache` | bool | mount the per-node model cache at `/models` (llm, vllm) |

A group entry (`llm`, `llm_v2`, `vllm`) adds `subtasks`, `setup` and `stop_codes` and has no `timeout` of its own needed; see
[Task groups](#task-groups). Services have their own section, [Services](#services).

Eligibility rules (memory, vCPU, GPU, storage, allowlists, credits) are not catalogue fields: they come from Keeper
(`task_block_reason_codes`), which applies sc-crawler's `inspector_rules`, as today.

## Task hash

`task_hash` is reproduced byte for byte: SHA-1 over the sorted keys of
`{command, transform_output, image, workload_proxy, durability}` that the task has, each key name followed by
`str(value)`; for `transform_output` the value is the concatenated legacy source text of the transforms. vLLM's
`image` is the three images joined with `|`. With `revision > 0`, `revision` is added as a sixth key.

A subtask is a task named `<group>__<sub>` and hashes like one. Its `command` is the group's `command` followed by
its own; when it has `artifacts`, their JSON (`[{"id", "url"}` or `{"id", "hf"[, "revision"]}`, in list order, keys sorted, no
spaces) is a further key `artifacts`. So a new model is one new hash; a change of the group's `image` or `command`
reruns every subtask that has no `image` of its own; a change of a subtask's command, artifacts or `revision` reruns that subtask only. The digest,
timeout, `env` and `stop_codes` are not hashed. The setup is never scheduled, so its own hash is not used. `tasks.subtask_hash(group, sub)` returns the hash of
`<group>__<sub>` of the current catalogue; `tasks.subtask_for_model(group, model)` maps what the images print for a
model (llm: the `model_filename`, the last path segment of the URL; vllm: the model id) to the subtask key.

A golden test recomputes every task's hash and compares it with the `task_hash` values in sc-inspector-data's
`schedule/` metas, so switching a vendor reruns nothing by itself.

## Task groups

An entry with `subtasks` is a group, not a task. `llm` has one subtask per GGUF model (`llm__smollm_135m`,
`llm__qwen_0_5b`, `llm__gemma_2b`, `llm__llama_7b`, `llm__phi_4`, `llm__llama_3_3_70b`), `vllm` one per Hugging Face
model (`vllm__smol_135m`, `vllm__qwen_0_5b`, `vllm__gemma_2b`, `vllm__llama_8b`, `vllm__phi_4`, `vllm__llama_70b`).

`llm_v2` is the llm group with the llama.cpp build `b13326` image (`benchmark-llm:llama-b13326`) and the new model lineup
(DEV-1297), in ascending size order: `llm_v2__qwen3_5_0_8b`, `llm_v2__qwen3_5_9b`, `llm_v2__gemma_4_26b_a4b`,
`llm_v2__gemma_4_31b`, `llm_v2__qwen4_35b_a3b`, `llm_v2__llama_3_3_70b`. It is a separate group so that both lineups keep
their own results: `llm__llama_3_3_70b` (build `b4753`) and `llm_v2__llama_3_3_70b` (build `b13326`) are two tasks with
two hashes and two result folders. Every model is a plain Q4_K_M file; Gemma 4 26B-A4B is LM Studio's (lmstudio-community: no imatrix, llama.cpp b10069), because unsloth publishes only UD quants of it and bartowski's use an imatrix. Qwen4 is split into 3 GGUF files: the subtask has
one `url` artifact per part (the fetcher downloads all three) and `--model-urls` gets the URL of the first part, from which
the image derives the others. Llama 3.3 70B has the same artifact (id and URL) as in `llm`, so a node downloads it once; `llm_v2` has priority 12.5 and runs before `llm` (13), so that the shared file is not held by `llm` while Qwen4 needs the disk. The
image skips a model whose files times 1.2 do not fit RAM + VRAM with exit code `5`, a stop code in this group.

| Key | Meaning |
|---|---|
| `subtasks` | list of `{name, command, artifacts, timeout, revision, image, digest}`; `timeout` defaults to the group's. Each is the task `<group>__<name>` and carries the group's other keys (image, ladder, entrypoint, secrets, `env`, ...). They run in list order, inside the priority slot of the group, one Pod at a time. `image` and `digest` run the subtask in its own image, for example another tag of the group's image, instead of the group's (`digest` needs `image`; without a `digest` the subtask has no image reference, as for a task); the subtask hashes with that image and its Pod and `meta.json` use it. Not allowed in a group with a `setup` or an `images` ladder, whose subtasks run in the image the setup chose |
| `stop_codes` | exit codes of a subtask that skip the rest of the group (llm and vllm: `3`, the image's stop: the first token count failed, the vLLM stop ladder; llm_v2: `3` and `5`, the model does not fit RAM + VRAM, so the larger models after it will not either). The subtask keeps its partial output and its real exit code, final like any task's own exit code; the subtasks after it are `-2` `skipped: <key> failed` |
| `setup` | `{command, timeout, artifacts}`: see below (`artifacts` optional) |

Every subtask is scheduled, run, published and judged on its own: `schedule/<key>/meta.json`, `<key>/` in the variant
directory, `status.tasks[]` by key. A run lists only the due subtasks in `spec.tasks`, so a run after an interruption or
for a new model runs only what is missing. `--tasks llm` names all subtasks of the group. Keeper knows the group name:
the controller asks it about `llm` and `vllm`, and a block of the group blocks every subtask. The group's timeouts
count for the spot rule per subtask (`spotMaxTaskMinutes`).

A run that was in flight when the split was deployed can hold results under the old keys `llm` and `vllm`. The publisher
logs them and marks them published without rendering (nothing is written to sc-inspector-data for them); the sc-inspector-data
migration converts the published legacy results. The old setup keys (`vllm-probe-<image>`) never match the new ones
(`<group>-setup-<image>`), so such a run plans its subtasks with a fresh setup.

### Setup

The setup runs once per attempt, before the first due subtask of the group, and only when one is due. A new attempt
(after a spot interruption) runs it again on the new node. Its container key is `<group>-setup-<image>`
(`vllm-setup-benchmark-vllm-gpu`): with the group's image ladder (`images`) the setup is tried in the ladder's images in
order (GPU image only on an NVIDIA node of compute capability 8.0 or higher, AVX2 image not on arm64) and the first
image whose setup exits 0 runs every subtask of the attempt. The setup's command is the group's command plus its own
(`--probe-only --plan-only`), with its own timeout (18 minutes). It is not a task of the data tree: its outputs stay in
object storage and are not published. The setup may have `artifacts` like a subtask (vllm: the probe model, the same
artifact id as `smol_135m`, so the fetcher downloads it once): `sc-run` waits for them before the setup command and releases
them when it ends, under the holder name of its container key (`vllm-setup-benchmark-vllm-gpu`). The group env has
`BENCHMARK_VLLM_KEEP_MODELS=1`, so the setup never downloads or deletes model files itself and leaves no config-only model
folders in `/models`.

**Setup plan.** The setup prints the plan as one JSON object on the last line of its stdout (any line that parses is
looked at from the end; the controller reads the stdout object of the succeeded setup, like the `gpu_facts` output):

```json
{"env": {"BENCHMARK_VLLM_PER_RUN_BUDGET_SEC": "420"}, "skip": {"casperhansen/llama-3.3-70b-instruct-awq": "model does not fit the memory"}}
```

- `env`: variables added to the container of every subtask of the attempt (vllm: the fixed per-run budget computed from
  the whole model list, so a model benchmarked alone is tuned like in a full run).
- `skip`: models that cannot run on the node, with the reason. A key is what the image calls the model (vllm: the model
  id of the subtask's `--models`; also accepted: the subtask's name or key). The subtask is recorded `-2` with
  `skipped: <reason>` and never gets a Pod.
- There is no image override: the ladder picks the image.
- A setup that succeeded without a parseable plan fails the group like a failed setup.

A group whose setup failed in every image (or that has no usable image on the node) ends every due subtask with exit code
`1` and the setup errors in `error_msg` (`setup benchmark-vllm-cpu: exit_code=4; ...`).

## Artifacts and the fetcher service

A subtask's `artifacts` are what it needs on the node: `{id, url}` (one file) or `{id, hf[, revision]}` (a Hugging Face
repository). `id` is `[a-z0-9_]+` and names one artifact in the whole catalogue (the fetcher keys its files and markers by id; the catalogue rejects an id with two different specs, so ids carry the group: `llm_phi_4`, `vllm_phi_4`); a URL has no query string or fragment (the fetcher saves it as `/models/<last path
segment>`, the name `benchmark-llm` derives); a repository is downloaded as the hub cache layout under `/models`.
They are hashed. The image never downloads: llm runs with `--no-download --keep-models`, vllm with
`BENCHMARK_VLLM_KEEP_MODELS=1` (set in the group's `env`, which also sets `HF_HUB_DISABLE_SHARED_BLOBS=1` so that a
model's files live in its own folder and can be deleted whole).

The `fetcher` [service](#services) downloads them. The protocol is files under the node's `/models/.fetch/` (the
`/models` hostPath every llm/vllm Pod mounts):

| File | Writer | Content |
|---|---|---|
| `queue/<seq:06d>-<id>--<holder>.json` | fetcher (seeded from `FETCH_QUEUE`), `sc-run` | `{seq, holder, artifact}`; processed in name order; `holder` is the container key (a subtask's name, a setup's `<group>-setup-<image>`) |
| `<id>.ready` | fetcher | `{id, path, bytes, seconds, mb_s}` |
| `<id>.failed` | fetcher | `{id, error}` |
| `<id>--<holder>.release` | `sc-run` | the holder no longer needs the artifact |
| `attempt` | fetcher | the attempt id (`FETCH_ATTEMPT`); a different one clears the queue, release and failed files |

- **Seeding.** The controller cannot write the node's disk. At the first step of an attempt that has a due subtask with
  artifacts it creates the fetcher Pod with `FETCH_QUEUE`: every artifact of the attempt's due subtasks in run order,
  one entry per (artifact, holder). So a big model downloads while earlier, unrelated tasks run. The artifacts of a
  group's setup come just before those of the group's first due subtask, with one holder per image of the setup's ladder
  (the setup waits for them before any subtask of the group runs, so they must not queue behind the subtasks' models). A
  rung that never runs never releases: the probe model stays on the node until the attempt ends.
- **Waiting.** `sc-run exec --artifact <json> ... --fetch-dir /models/.fetch` (the Pod renderer adds them for a task with
  artifacts) registers a missing queue entry for itself (seq 999999: after everything seeded), then waits for the
  `<id>.ready` of each artifact, at most 2 hours (`--artifact-timeout`; the step deadline includes it). The task's command
  starts after that: its own `timeout` counts from then, and `start` in `meta.json` is the time the command started (the wait is in `artifact_wait_s`). The time waited and the download speed (from the ready
  markers: bytes over download seconds, MB/s of 10^6 bytes) go to `meta.json` as `artifact_wait_s` and `artifact_mb_s` (absent for a task
  without artifacts). A `.failed` marker ends the task `-4` `ARTIFACT_FAILED: <message>`, a wait that runs out
  `-4` `ARTIFACT_TIMEOUT: ...`; both are retried like any `-4` ([exit codes](exit-codes.md)). A `.failed` marker `insufficient disk` (the node's disk can never hold the artifact) is final: `-2` `skipped: insufficient disk`.
  A step that runs again in the same attempt takes back its own release markers when it registers, so the fetcher downloads
  again what it deleted after the release.
- **Release.** `sc-run` writes `<id>--<holder>.release` when the task ends, whatever its result. When every queued
  holder of an id has released, the fetcher deletes the artifact's files and its `.ready` (queue and release files stay,
  so a restart of the fetcher container does not download it again). A subtask that never runs (skipped by the setup or
  a stop code, or its group's setup failed), and one whose step ended without a message from `sc-run` (image pull
  timeout, admission refused, deadline kill), never writes its release: the controller creates a short Pod from the `sc-run` image
  (role `service`, `<anchor>-release-<key>`) that runs `sc-run release --holder <key> --artifact ...` as soon as it
  records the subtask, so the files of a model nobody will use are deleted. The Pod is created before the subtask is
  recorded: a create the API server refuses (quota) fails the pass, and the next pass derives the same release again. (The queue is seeded before the setup runs;
  a skipped subtask's artifact can already be downloaded or queued.)
- **Disk.** The fetcher starts a download only while the free space is at least size × 1.1 + 20 GiB (size from an HTTP
  HEAD or the Hugging Face API), otherwise it waits for releases; an artifact that cannot fit even when every ready
  artifact is deleted is `.failed` (`insufficient disk`).
- **Priority.** CPU request 1m; the image's ENTRYPOINT runs the loop as `chrt --idle 0 ionice -c3`, so the downloads
  take only what the benchmark leaves.
- **Memory.** Request 0, limit 1.5 GiB. The image tunes xet for speed at a bounded memory (concurrency 32, 256/128/512 MB
  buffers, `MALLOC_ARENA_MAX=2`): on AWS the anonymous memory of `hf download` peaked at 0.5 GiB for a 9 GB file and
  0.7 GiB for a 42 GB file, at 550-780 MB/s, and a 42 GB download ran without an OOM kill at a 1.5 GiB limit (1.54 GiB
  with page cache); xet's defaults were killed at 512 MiB. The page cache of the written files counts in the cgroup and
  is reclaimed at the limit. Without a limit that cache grew to 1.27 GiB on an 8 GiB node and the kubelet evicted the
  benchmark. While a task with artifacts is not finished, the memory limit of a capped task (`memory_cap`) is computed
  on the node's allocatable memory minus the fetcher's limit.
- **Small nodes.** A node with under 6 GiB allocatable cannot give the benchmark its share and 1.5 GiB, so its fetcher
  Pod overrides the image's xet settings with small buffers (concurrency 16, 64/16/264 MB) and gets a 768 MiB limit
  (at most half of the allocatable). On AWS (hf_xet 1.8.2) this peaked at 0.25-0.3 GiB anonymous memory for a 9 GB and a
  42 GB file and ran without an OOM kill at 768 MiB (the page cache fills the rest and is reclaimed), at about
  300 MB/s with concurrency 16 (a 9 GB file in 27-30 s; 56-117 MB/s and 190 MB/s for the 42 GB file with concurrency 8).
  On a 2 GiB node (1587 MiB allocatable) the benchmark's limit is 0.85 × 819 MiB = 696 MiB. On a 1 GiB node (581 MiB
  allocatable) the fetcher gets 290 MiB, less than it needs: it can be OOM-killed (the controller recreates it) and only
  the tiniest models download there.

## Services

`services:` lists long-lived Pods of an attempt (`name`, `image`, `digest`, `secrets`; the digest is pinned by
`refresh_digests.py` like a task's). Today only `fetcher` (`ghcr.io/sparecores/fetcher:main`). The controller refuses to start (and a run to get its node) while a task has artifacts and the fetcher image has no digest in the catalogue. A service Pod has role
`service`, is created on the anchor's node and owned by the anchor, runs `restartPolicy: Always`, is created before the
first step of the attempt is planned (again if it is gone or ended) and deleted when the run moves to Releasing. It is not a step:
it is not a "task running" and is left alone by the step Pod cleanup, but its CPU request counts for the CPU request of
the next step Pod. Its environment: `FETCH_QUEUE`, `FETCH_ATTEMPT` (the anchor's name) and `HF_TOKEN`.

## Reruns

| Want | How |
|---|---|
| rerun a task everywhere | bump its `revision` |
| rerun a task on one SKU | `k8s-inspector run <vendor> <sku> --tasks <task> --force`, or the legacy trick of prefixing `task_hash` with `RERUN_` in that SKU's `meta.json` |
| pick up a rebuilt image | nothing reruns; new runs use the new digest, recorded in `meta.image` |
