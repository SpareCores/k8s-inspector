# Agent rules

- **Don't change a task hash unless a rerun is wanted.** A changed `tasks.task_hash` reruns that benchmark on every
  instance type. Its inputs are `command`, `image` (`hash_image` instead, when set), `workload_proxy`, `durability`, `revision`,
  a subtask's `artifacts` and the transform source text (`TRANSFORM_SOURCES`, also sc-inspector's
  `inspector/transform.py`), so even a comment or a timeout
  added there counts. Keep infra, supporting-code and refactor changes out of them; for a deliberate rerun bump
  `revision`, and ask the user first.
- **Keep `CHANGELOG.md` updated.** Every change that can affect benchmark results or their interpretation (for example
  OS image, kernel, driver, benchmark task, node setup) gets a dated entry in `CHANGELOG.md` in the same PR.
