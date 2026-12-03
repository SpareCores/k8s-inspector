"""One-time migration of an sc-inspector-data checkout from the monolithic llm and vllm tasks to their subtasks.

Usage: python scripts/migrate_split_tasks.py [--dry-run] <path to the sc-inspector-data checkout>

For every `data/<vendor>/<server>/<variant>/llm|vllm/` whose `meta.json` has `exit_code` 0, the stdout rows are split
by model (llm: basename of `model_filename`, vllm: `model_id`) and each model with rows becomes the subtask folder
`<group>__<sub>/` (stdout and meta.json). The subtask's schedule meta `schedule/<group>__<sub>/meta.json` is written
from the newest of its variant metas, so the planner sees the subtask as done with the current catalogue hash.
Finally the legacy `llm/`, `vllm/` folders and `schedule/llm`, `schedule/vllm` go, including those of failed runs.
A subtask of the group that has no rows in an exit code 0 run was not reached by the monolithic run: it gets only a
schedule meta with exit code -2 (no variant folder, no stdout), which the planner treats as final, so it does not rerun
(a model with rows in any variant gets its real meta instead). A failed legacy run, and an exit code 0 run with no or
empty stdout (a hidden failure), gets nothing: its subtasks are due.
A run whose hash is not the
current legacy hash (a `RERUN_` request or an older task definition) is migrated, but its subtasks get
`RERUN_<subtask hash>` as `task_hash`, so the data stays in the tree and the subtasks are still due.
The start and end of a migrated llm subtask are the first and last `test_time` of its rows, so they leave out the
model load and the last test; vllm times come from the stderr log.

The subtask names and hashes come from the catalogue of this checkout, so run it from the commit that is deployed.
Deterministic; a second run finds nothing to do. Commit the result to sc-inspector-data as one commit.
"""

import argparse
import json
import re
import shutil
import sys
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

from k8s_inspector import tasks
from k8s_inspector.model import ExitCode

GROUPS = ("llm", "vllm")
RERUN_PREFIX = "RERUN_"
# `task_hash` of the legacy llm and vllm tasks in their last version; any other hash of an exit code 0 run is stale
LEGACY_HASHES = {
    "llm": "e25296eadb4d38faa23965d201bba3e7cf5c0d45",
    "vllm": "423672d23c8f0d5838a08d902dad4aa3bcee2561",
}
UNREACHED_MESSAGE = "skipped: not reached by the monolithic run"
STDERR_TIME = re.compile(r"^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d),(\d{3}) - ")


@dataclass
class Summary:
    servers: int = 0
    subtask_folders: int = 0  # written
    schedule_metas: int = 0  # written, with the unreached ones
    unreached: Counter = field(default_factory=Counter)  # group -> schedule metas with exit code -2 written
    removed: int = 0  # legacy folders removed
    unknown_models: Counter = field(default_factory=Counter)  # (group, model) -> rows
    skipped: Counter = field(default_factory=Counter)  # reason -> legacy folders

    def lines(self) -> list[str]:
        lines = [
            f"servers with llm or vllm data: {self.servers}",
            f"subtask folders written: {self.subtask_folders}",
            f"schedule metas written: {self.schedule_metas}",
            *[f"  of which {group} subtasks not reached (-2): {n}" for group, n in sorted(self.unreached.items())],
            f"legacy folders removed: {self.removed}",
            f"unknown models: {sum(self.unknown_models.values())} rows in {len(self.unknown_models)} models",
        ]
        lines += [f"  {group} {model}: {rows} rows" for (group, model), rows in sorted(self.unknown_models.items())]
        lines.append(f"skipped legacy folders: {sum(self.skipped.values())}")
        lines += [f"  {reason}: {count}" for reason, count in sorted(self.skipped.items())]
        return lines


def row_model(group: str, row: dict) -> str | None:
    """The model a stdout row is of: llm `model_filename` (a path in /models), vllm `model_id` (the Hugging Face id)."""
    if group == "llm":
        filename = row.get("model_filename")
        return filename.rsplit("/", 1)[-1] if filename else None
    return row.get("model_id")


def split_rows(group: str, stdout: str) -> tuple[dict[str, list[tuple[str, dict]]], int]:
    """`({model: [(line, row)]}, unparsable line count)`, lines as they are in the file, in file order."""
    by_model: dict[str, list[tuple[str, dict]]] = {}
    unparsable = 0
    for line in stdout.splitlines(keepends=True):
        if not line.strip():
            continue
        try:
            row = json.loads(line)
            model = row_model(group, row)
        except ValueError, AttributeError:
            model = None
        if model is None:
            unparsable += 1
        else:
            by_model.setdefault(model, []).append((line, row))
    return by_model, unparsable


def llm_times(rows: list[dict]) -> tuple[str, str] | None:
    """First and last `test_time` of the rows (`2026-04-04T11:51:40Z`) as naive UTC, like the meta times."""
    times = sorted(row["test_time"].rstrip("Z") for row in rows if row.get("test_time"))
    return (times[0], times[-1]) if times else None


def vllm_times(stderr: str, model_id: str, short_name: str | None) -> tuple[str, str] | None:
    """The time of the log line that starts the model's server and of the last line that reports its rows."""
    start = end = None
    for line in stderr.splitlines():
        match = STDERR_TIME.match(line)
        if not match:
            continue
        timestamp = datetime.strptime(match[1], "%Y-%m-%d %H:%M:%S").replace(microsecond=int(match[2]) * 1000)
        if start is None and f"vllm serve {model_id} " in line:
            start = timestamp
        if short_name and f" rows model={short_name} " in line:
            end = timestamp
    if start is None or end is None or end < start:
        return None
    return start.isoformat(), end.isoformat()


def subtask_meta(parent: dict, group: str, sub: str, model: str, run_dir: Path, rows: list[tuple[str, dict]]) -> dict:
    """The parent's meta with the subtask's hash, times, stdout size and `migrated_from`."""
    if group == "llm":
        times = llm_times([row for _, row in rows])
    else:
        stderr_path = run_dir / "stderr"
        stderr = stderr_path.read_text(encoding="utf-8", errors="replace") if stderr_path.exists() else ""
        times = vllm_times(stderr, model, rows[0][1].get("model"))
    meta = dict(parent)
    meta["task_hash"] = tasks.subtask_hash(group, sub)
    if parent.get("task_hash") != LEGACY_HASHES[group]:
        meta["task_hash"] = RERUN_PREFIX + meta["task_hash"]  # still due
    meta["start"], meta["end"] = times or (parent.get("start"), parent.get("end"))
    meta["stdout_bytes"] = len("".join(line for line, _ in rows).encode())
    meta["stderr_bytes"] = None
    meta["outputs"] = ["stdout"]
    meta["migrated_from"] = {
        "task": group,
        "run_id": parent.get("run_id"),
        "task_hash": parent.get("task_hash"),
    }
    return meta


def unreached_meta(parent: dict, group: str, sub: str) -> dict:
    """The schedule-only meta of a subtask that an exit code 0 run did not reach: skipped (-2), final."""
    meta = dict(parent)
    meta["task_hash"] = tasks.subtask_hash(group, sub)
    meta["exit_code"] = int(ExitCode.SKIPPED)
    meta["error_msg"] = UNREACHED_MESSAGE
    meta["stdout_bytes"] = meta["stderr_bytes"] = None
    meta["outputs"] = []
    meta["migrated_from"] = {"task": group, "run_id": parent.get("run_id"), "task_hash": parent.get("task_hash")}
    return meta


def dump_meta(meta: dict) -> str:
    """Compact JSON without a trailing newline, as the publisher writes meta.json."""
    return json.dumps(meta, separators=(",", ":"), ensure_ascii=False)


def newest(metas: list[dict]) -> dict:
    """The schedule meta of a subtask: the one that ended last. `render.select_schedule_meta` reads the variant
    folders from disk and prefers current-hash results, which does not fit a dry run or `RERUN_` hashes."""
    return max(metas, key=lambda meta: (meta.get("end") or "", meta.get("start") or ""))


def migrate_server(server: Path, summary: Summary, dry_run: bool) -> None:
    schedule_metas: dict[str, list[dict]] = {}
    unreached: dict[str, list[dict]] = {}
    legacy = [server / "schedule" / group for group in GROUPS]
    for variant in sorted(p for p in server.iterdir() if p.is_dir() and p.name.isdigit()):
        for group in GROUPS:
            run_dir = variant / group
            if not run_dir.is_dir():
                continue
            legacy.append(run_dir)
            converted, missing = convert_run(run_dir, group, summary)
            for sub, meta in missing:
                unreached.setdefault(f"{group}{tasks.SUBTASK_SEPARATOR}{sub}", []).append(meta)
            for sub, meta, stdout in converted:
                folder = variant / f"{group}{tasks.SUBTASK_SEPARATOR}{sub}"
                if (folder / "meta.json").exists():  # a result already there (also after a crash) is kept
                    summary.skipped["subtask folder exists"] += 1
                    meta = json.loads((folder / "meta.json").read_text(encoding="utf-8"))
                else:
                    if not dry_run:
                        folder.mkdir(exist_ok=True)
                        (folder / "stdout").write_text(stdout, encoding="utf-8")
                        (folder / "meta.json").write_text(dump_meta(meta), encoding="utf-8")
                    summary.subtask_folders += 1
                schedule_metas.setdefault(f"{group}{tasks.SUBTASK_SEPARATOR}{sub}", []).append(meta)
    for name in sorted(schedule_metas.keys() | unreached.keys()):
        path = server / "schedule" / name / "meta.json"
        if path.exists():
            continue
        metas = schedule_metas.get(name)  # a model with rows in any variant: its real meta wins over -2
        if not dry_run:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(dump_meta(newest(metas or unreached[name])), encoding="utf-8")
        summary.schedule_metas += 1
        if not metas:
            summary.unreached[name.split(tasks.SUBTASK_SEPARATOR, 1)[0]] += 1
    for folder in legacy:
        if folder.exists():
            if not dry_run:
                shutil.rmtree(folder)
            summary.removed += 1


def convert_run(
    run_dir: Path, group: str, summary: Summary
) -> tuple[list[tuple[str, dict, str]], list[tuple[str, dict]]]:
    """`([(sub, meta, stdout)], [(sub, unreached meta)])` of one legacy run folder: the models with rows, and the
    other subtasks of the group when the run succeeded. Both empty (the reason counted) for a failed run."""
    try:
        parent = json.loads((run_dir / "meta.json").read_text(encoding="utf-8"))
    except OSError, ValueError:
        summary.skipped["no readable meta.json"] += 1
        return [], []
    if parent.get("exit_code") != 0:
        summary.skipped["failed run"] += 1
        return [], []
    try:
        stdout = (run_dir / "stdout").read_text(encoding="utf-8")
    except OSError:
        stdout = ""
    if not stdout.strip():  # a hidden failure (nothing was benchmarked): like a failed run, the subtasks are due
        summary.skipped["no stdout"] += 1
        return [], []
    by_model, unparsable = split_rows(group, stdout)
    if unparsable:
        print(f"warning: {run_dir}: {unparsable} lines without a model dropped", file=sys.stderr)
    converted = []
    for model, rows in by_model.items():
        key = tasks.subtask_for_model(group, model)
        if key is None:
            print(f"warning: {run_dir}: unknown {group} model {model!r}, skipped", file=sys.stderr)
            summary.unknown_models[(group, model)] += len(rows)
            continue
        sub = key.split(tasks.SUBTASK_SEPARATOR, 1)[1]
        meta = subtask_meta(parent, group, sub, model, run_dir, rows)
        converted.append((sub, meta, "".join(line for line, _ in rows)))
    if not converted:
        summary.skipped["no rows"] += 1
    if parent.get("task_hash") != LEGACY_HASHES[group]:
        return converted, []  # a RERUN_ or stale parent: what it did not reach stays due, no meta
    reached = {sub for sub, _, _ in converted}
    subs = [t.name.split(tasks.SUBTASK_SEPARATOR, 1)[1] for t in tasks.all_tasks() if t.group == group]
    return converted, [(sub, unreached_meta(parent, group, sub)) for sub in subs if sub not in reached]


def migrate(checkout: Path, dry_run: bool = False) -> Summary:
    summary = Summary()
    for server in sorted(checkout.glob("data/*/*")):
        if not server.is_dir():
            continue
        before = (summary.subtask_folders, summary.removed)
        migrate_server(server, summary, dry_run)
        if (summary.subtask_folders, summary.removed) != before:
            summary.servers += 1
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("checkout", type=Path, help="path to the sc-inspector-data checkout")
    parser.add_argument("--dry-run", action="store_true", help="print what would change, write nothing")
    args = parser.parse_args()
    if not (args.checkout / "data").is_dir():
        sys.exit(f"{args.checkout} has no data/ directory")
    summary = migrate(args.checkout, args.dry_run)
    print(("dry run, nothing written\n" if args.dry_run else "") + "\n".join(summary.lines()))


if __name__ == "__main__":
    main()
