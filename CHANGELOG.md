# Changelog

Changes that can affect benchmark results or how to read them, newest first, one dated section per change.

## 2026-12-16

The fetcher Pod's memory limit is 1.5 GiB (was 512 MiB), and the memory limit of the capped tasks (geekbench, vllm) is `memory_cap` × (allocatable memory - 1.5 GiB, at most a quarter of the allocatable on a node under 6 GiB allocatable) while a task with artifacts is not finished (DEV-1269). Task hashes are unchanged, so nothing reruns.

- The fetcher was OOM-killed at 512 MiB while downloading a 9 GB model with `hf download` (xet). The fetcher image now tunes xet (concurrency 32, 256/128/512 MB buffers, `MALLOC_ARENA_MAX=2`): 0.5-0.7 GiB anonymous memory for any file size, 550-780 MB/s on AWS, no OOM at a 1.5 GiB limit; the catalogue pins that image's digest (sha256:0fd11185...), so the limit and the image ship together.
- On a node with artifacts due, geekbench and vllm get less memory limit: on an 8 GiB node (7500 MiB allocatable) geekbench gets about 5069 MiB (5940 MiB with 512 MiB reserved, 6375 MiB without a fetcher). A node with under 6 GiB allocatable runs the fetcher with small xet buffers (concurrency 16, 64/16/264 MB; about 300 MB/s) and a 768 MiB limit, at most half of the allocatable (measured on AWS: 0.25-0.3 GiB anonymous memory for a 9 GB and a 42 GB file, no OOM kill at 768 MiB), so on a 2 GiB node (1587 MiB allocatable) geekbench gets about 696 MiB (914 MiB with 512 MiB reserved) and on a 1 GiB node (581 MiB allocatable) about 247 MiB; there the fetcher gets 290 MiB, which can OOM-kill it, so only the tiniest models download.

## 2026-12-16

New task group `llm_v2`: the llama.cpp benchmark with build `b13326` and the new model lineup of DEV-1297. It adds six tasks and reruns nothing: every existing task hash is unchanged (the six `llm__*` subtasks keep the frozen `:llama-b4753` image).

- Models, smallest first, all plain Q4_K_M: Qwen3.5 0.8B and 9B and Gemma 4 31B (unsloth), Gemma 4 26B-A4B (lmstudio-community: plain Q4_K_M, no imatrix, llama.cpp b10069; unsloth publishes only UD quants of it and bartowski's use an imatrix), Qwen4 35B-A3B (ggml-org, 3 split files), Llama 3.3 70B (the same file as `llm`). The tasks are `llm_v2__<model>`; Llama 3.3 70B has results under both `llm__llama_3_3_70b` (b4753) and `llm_v2__llama_3_3_70b` (b13326), which are not comparable.
- Exit code 5 of the image (the model's files times 1.2 do not fit RAM + VRAM, nothing measured) is a stop code next to 3: the larger models after it are skipped (`-2`).
- `llm_v2` has priority 12.5, so it runs before `llm` (13) on a node: the two groups share the Llama 3.3 70B file, and with `llm` first the fetcher kept that 42.5 GB file until the end of `llm_v2` and counted it as releasable for Qwen4, which could wait for disk until `ARTIFACT_TIMEOUT` on nodes with 68-95 GB of `/models`.
- Not final yet: the digest of the `llm_v2` image is a placeholder, so the task must not be deployed before the sc-images PR (split GGUF support) is merged and the digest is filled in.

## 2026-12-15

The fetcher Pod gets a 512 MiB memory limit, and the memory limit of the capped tasks (geekbench, vllm) is `memory_cap` × (allocatable memory - 512 MiB) while a task with artifacts is not finished (DEV-1269). Task hashes are unchanged, so nothing reruns.

- Before, the fetcher's page cache reached 1.27 GiB on an 8 GiB node while the benchmark ran at its 0.85 limit, and the kubelet evicted the benchmark (`-4` `EVICTED`, retried). Such runs are rerun by the retry; results of finished tasks are unaffected.
- On a node with artifacts due, geekbench and vllm get 0.85 × 512 MiB (about 450 MB) less memory limit than before.
- A release Pod of a skipped subtask whose create the API server refused (quota) was never created again, so the fetcher downloaded the skipped model (a 40 GB model on a CPU node). It is now created before the subtask is recorded.

## 2026-12-10

The benchmark images are rebuilt with resource-tracker 0.1.19 (DEV-1297; sc-images 0a304ce): the catalogue digests are bumped. Task hashes are unchanged, so nothing reruns. `benchmark-passmark` is still on 0.1.17.

The resource-tracker runs at nice 19 while the benchmark runs at -20: the Pod renderer sets `TRACKER_RENICE=19` on tracked tasks (resource-tracker-rs#40, #41). Task hashes are unchanged, so nothing reruns.

- At equal priority the tracker slowed a CPU-bound llama.cpp run with a 16 GB model by 28% in token generation; at nice 19 the loss is fully recovered. On x86 the tracker's own samples were sparse at equal priority (about 14 in 55 s, gaps up to 29 s). ARM showed no difference.
- Results from before this change may include that tracker overhead; they are not rerun. Images built before resource-tracker 0.1.11 ignore the variable, but every catalogue image is newer than that.

## 2026-12-09

vllm 70B is now benchmarked with the AWQ build (`casperhansen/llama-3.3-70b-instruct-awq`) instead of the bitsandbytes build (`unsloth/Llama-3.3-70B-Instruct-bnb-4bit`). Only `vllm__llama_70b` reruns (DEV-1269); the other task hashes are unchanged.

- The new vLLM images (sc-images#63, `:vllm-0.27.1`) have a load-aware sweep stage length and 3 GiB of GPU memory headroom. This changes `max_num_seqs` and the layouts on 24 and 32 GB GPUs. The other vllm models do not rerun, so their results keep the previous image's behaviour until they rerun for another reason.
- The artifact id of the 70B model is `vllm_llama_70b_awq`, so no bitsandbytes files on a node are taken for the AWQ model.

## 2026-12-03

The llm and vllm tasks are split into one task per model (DEV-1269): `llm__<model>` and `vllm__<model>`, each with its own `schedule/` meta, result folder and task hash.

- A spot interruption or a failure reruns only the models that did not finish; a new model runs alone. The models and image digests are those of the monolithic runs. llm runs each model with its own command (`--model-urls <url> --no-download --keep-models`). vllm runs each model with `--models <model id>`, `BENCHMARK_VLLM_KEEP_MODELS=1` and a fixed budget computed from the full model list (see below).
- Old `llm/` and `vllm/` folders in sc-inspector-data are converted into the per-model folders by a one-time migration (`migrated_from` in their meta.json); nothing reruns because of the split: a model that an exit code 0 run did not reach gets a final `-2` schedule meta (`skipped: not reached by the monolithic run`) and no folder, while failed legacy runs, and exit code 0 runs with no or empty stdout, still rerun.
- Models are no longer downloaded by the benchmark image but by a fetcher service Pod at idle CPU and disk priority, while earlier tasks run. llm no longer starts its own background download; its models are on the node when it starts. A task's `meta.json` has `artifact_wait_s` and `artifact_mb_s` (the wait for its models and the download speed in MB/s of 10^6 bytes). The vllm setup step gets its probe model from the fetcher too and never downloads models itself.
- vllm: the per-run budget (`BENCHMARK_VLLM_PER_RUN_BUDGET_SEC`) is computed once per attempt from the full model list by the setup step and given to every model, so tuning of a model benchmarked alone equals tuning in a full run. Before, the 2-hour budget was split over the models that were left.
- Exit code 3 of a model (llm: the first token count failed; vllm: the stop ladder) skips the larger models (`-2`). The model keeps its partial rows and its exit code. A model that does not fit the node is `-2` with the reason from the setup.
- Per-model timeouts replace the 90 minute (llm) and 3 hour (vllm) task timeouts.

## 2026-12-02

The openssl task now records the version of the benchmarked OpenSSL (3.4.0, /opt/openssl) instead of the system OpenSSL. Since 2026-08-28 the recorded version was 3.0.13 although 3.4.0 was benchmarked; the affected sc-inspector-data meta.json files are corrected separately (no reruns).

An interrupted task whose wrapper exits 0 on SIGTERM (resource-tracker) is now recorded as cancelled instead of a success with partial output.

## 2026-12-01

From 2026-12-01 15:01:56 UTC the vLLM images came from sc-images#50 (tuning_version 10). Rolled back on 2026-12-01 (k8s-inspector#76) to the sc-images#49 builds (tuning_version 9).

- The tuning_version 10 images added two warm-up requests per GuideLLM sweep and longer stages for slow models (8 requests per stage, at most 600 s).
- Rolled back because it made vLLM runs much longer (m5a.2xlarge: 47 → 116 min).
- vLLM results published in that window are tuning_version 10. Each result line carries its tuning_version field.
- Breaking: slow models' tuning_version 10 results are not comparable with tuning_version 9 ones.

The vLLM images (benchmark-vllm-gpu, -cpu, -cpu-avx2) now download the model weights before the server starts (sc-images#49).

- gemma-2b runs again on 32 GiB CPU hosts, where its KV cache allocation used to fail.

## 2026-11-30

The frankenscube bench NodeClass moves from Flatcar stable 4757.2.3 to Flatcar beta 4865.1.0.

- Reason: Blackwell GPUs (AWS g7/g7e) need the NVIDIA 580 driver, which only Flatcar 4865+ builds.
- From the switch on, results run on the beta OS and its kernel.
- Switch time: 2026-11-30 16:18:57 UTC (sc-infra#422). Bench nodes launched before it ran Flatcar stable 4757.2.3.
- Automatic planning was paused for the switch and resumed on the beta OS at 2026-11-30 19:06:56 UTC (sc-infra#424).
- Comparison run: aws m5a.2xlarge spot, same image digests. Stable (kernel 6.12.114) ran once, pgbench in eu-west-3 and the other tasks in ap-south-1; beta (kernel 6.18.64) ran twice, both in eu-west-3b.
- Comparable across the switch: pgbench, ffmpeg, membench and stress-ng averages (within ±2%).
- Not comparable: a few stress-ng scheduler/timer stressors moved the same way on both beta runs (beta/stable): resched 8 threads 0.43, hrtimers 1 thread 0.6, memthrash 1 thread 0.6, tlb-shootdown 0.7-0.8, pipe 8 threads 1.15. The cause (kernel or region) is not separated.
- vLLM smol-135m ran 11-16% faster on beta.
