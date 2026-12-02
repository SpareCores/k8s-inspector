# Changelog

Changes that can affect benchmark results or how to read them, newest first, one dated section per change.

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
