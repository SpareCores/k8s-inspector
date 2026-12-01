# Changelog

Changes that can affect benchmark results or how to read them, newest first, one dated section per change.

## 2026-12-01

The vLLM images now come from sc-images#50 (tuning_version 9 → 10).

- Each GuideLLM sweep now starts with two warm-up requests, and slow models get longer stages so each fits 8 requests (at most 600 s per stage, within the 2-hour task limit).
- This fixes the qwen-0.5b chat "Invalid rates in sweep" abort and the 0 ms synchronous latencies.
- Breaking: slow models' vLLM results from tuning_version 10 are not comparable with earlier ones.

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
