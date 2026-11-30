"""Collector tests: sanitizers (poisoned input), the results-repo reader, the size cap and the S3 URL check.

Run from status-page/ with:  python3 -I -m unittest discover -s tests -v
"""
import datetime as dt
import json
import os
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import collector as c  # noqa: E402

NOW = dt.datetime.now(dt.timezone.utc)


def ago(**kw):
    return (NOW - dt.timedelta(**kw)).strftime("%Y-%m-%dT%H:%M:%SZ")


def run(**spec):
    """A BenchmarkRun as the API returns it, with fields the page must never publish."""
    return {
        "metadata": {"name": "run-secret-id", "creationTimestamp": ago(minutes=30),
                     "annotations": {"note": "ANNOTATION-SECRET"}, "labels": {"l": "LABEL-SECRET"}},
        "spec": {"vendor": "aws", "sku": "m5.large", **spec},
        "status": {"phase": "Running", "progress": "2/5", "capacityType": "spot", "region": "eu-central-1",
                   "zone": "eu-central-1a", "attempt": 1, "nodeName": "ip-10-1-2-3.internal",
                   "nodeClaim": "nc-SECRET-NODECLAIM", "step": {"env": [{"name": "TOKEN", "value": "SECRET-TOKEN"}]},
                   "tasks": [{"name": "stress_ng", "state": "Done", "exitCode": 0, "errorMsg": "ERRMSG-SECRET"},
                             {"name": "geekbench", "state": "Running"}],
                   "attempts": [{"start": ago(minutes=20)}]},
    }


class Sanitizers(unittest.TestCase):
    def test_good_run(self):
        a = c.clean_active(run())
        self.assertEqual((a["vendor"], a["sku"], a["phase"], a["capacity"], a["region"]),
                         ("aws", "m5.large", "Running", "spot", "eu-central-1"))
        self.assertEqual((a["done"], a["total"], a["attempt"]), (2, 5, 1))
        self.assertEqual(a["tasks"], [{"name": "stress_ng", "state": "done"}, {"name": "geekbench", "state": "running"}])

    def test_markup_in_sku_drops_the_run(self):
        for sku in ("<script>alert(1)</script>", "a b", "x\"onerror=1", "../etc", "", "a" * 65, None, 5, ["m5"]):
            self.assertIsNone(c.clean_active(run(sku=sku)), sku)

    def test_bad_vendor_drops_the_run(self):
        for vendor in ("AWS", "a", "aws/../x", "<b>", None):
            self.assertIsNone(c.clean_active(run(vendor=vendor)), vendor)

    def test_dbaas_run_is_none(self):
        self.assertIsNone(c.clean_active(run(database={"engine": "postgres"})))
        rec = {"vendor": "aws", "sku": "m5.large", "phase": "Done", "attempts": [{"end": ago(hours=1)}],
               "database": {"engine": "postgres"}}
        self.assertIsNone(c.clean_record(rec))

    def test_bad_fields_are_dropped_not_the_run(self):
        r = run()
        r["status"].update({"region": "eu<script>", "capacityType": "free", "attempt": True, "progress": "x/y"})
        r["status"]["tasks"] = [{"name": "Bad Name!", "state": "Done"}, {"name": "ok_task", "state": "Done", "exitCode": 1},
                                "not-a-dict", {"name": "x" * 41}]
        r["status"]["attempts"] = [{"start": "0001-01-01T00:00:00Z"}]
        r["metadata"]["creationTimestamp"] = "0001-01-01T00:00:00Z"
        a = c.clean_active(r)
        self.assertIsNone(a["region"])
        self.assertIsNone(a["capacity"])
        self.assertIsNone(a["attempt"], "a boolean is not a count")
        self.assertIsNone(a["done"])
        self.assertEqual(a["tasks"], [{"name": "ok_task", "state": "failed"}])
        self.assertIsNone(a["startedAt"])
        self.assertIsNone(a["queuedAt"])

    def test_unknown_phase_drops_the_run(self):
        r = run()
        r["status"]["phase"] = "<img src=x>"
        self.assertIsNone(c.clean_active(r))

    def test_small_int_rejects_booleans_and_out_of_range(self):
        self.assertIsNone(c.small_int(True))
        self.assertIsNone(c.small_int(False))
        self.assertIsNone(c.small_int(-1))
        self.assertIsNone(c.small_int(10**9))
        self.assertIsNone(c.small_int("5"))
        self.assertEqual(c.small_int(0), 0)

    def test_times(self):
        for bad in ("0001-01-01T00:00:00Z", "1999-01-01T00:00:00Z", "2999-01-01T00:00:00Z", "garbage", "", 5, None, True,
                    "2026-11-30T00:00:00Z" + "0" * 40):
            self.assertIsNone(c.parse_time(bad), bad)
        t = c.parse_time(ago(minutes=5))
        self.assertEqual(len(c.iso_minute(t)), len("2026-11-30T12:00Z"))

    def test_malformed_records_give_none(self):
        good = {"vendor": "aws", "sku": "m5.large", "phase": "Done", "attempts": [{"end": ago(hours=1)}]}
        self.assertIsNotNone(c.clean_record(good))
        for rec in (None, [], "x", 5, {}, {**good, "attempts": []}, {**good, "attempts": "x"}, {**good, "attempts": [5]},
                    {**good, "phase": "Running"}, {**good, "vendor": "<x>"}, {**good, "sku": "a b"},
                    {**good, "attempts": [{"end": "0001-01-01T00:00:00Z"}]}, {**good, "attempts": [{"end": None}]}):
            self.assertIsNone(c.clean_record(rec), rec)

    def test_record_fields(self):
        rec = {"vendor": "aws", "sku": "m5.large", "phase": "Failed", "plan": ["stress_ng", "Bad Task", 5, "geekbench"],
               "attempts": [{"api_start": ago(hours=2), "end": ago(hours=1, minutes=30), "outcome": "SpotInterrupted",
                             "capacity_type": "spot"},
                            {"api_start": ago(hours=1, minutes=20), "end": ago(hours=1), "capacity_type": "bogus"}]}
        r = c.clean_record(rec)
        self.assertEqual((r["tasks"], r["spotReclaims"], r["capacity"], r["minutes"]), (2, 1, None, 60))

    def test_vendor_names(self):
        rows = [{"vendor_id": "aws", "name": "Amazon Web Services"}, {"vendor_id": "x", "name": "bad"},
                {"vendor_id": "gcp", "name": "<b>Google</b>"}, "junk", {"vendor_id": 5, "name": "N"}]
        body = json.dumps(rows).encode()
        resp = mock.MagicMock()
        resp.__enter__.return_value.read.return_value = body
        with mock.patch.object(c.urllib.request, "urlopen", return_value=resp):
            self.assertEqual(c.vendor_names(), {"aws": "Amazon Web Services"})


class FakeAPI:
    def __init__(self, runs):
        self.runs = runs

    def get(self, path):
        if path == c.RUN_LIST:
            return {"items": self.runs}
        raise OSError("no configmap")  # offered listings unavailable: the vendors show no coverage


class FakeRepo:
    commit_time = NOW
    benchmarked = {}
    records = []


class Output(unittest.TestCase):
    def test_no_secret_or_node_names_in_output(self):
        runs = [run(), run(sku="<script>"), run(database={"x": 1}), "junk", {"spec": 5}]
        doc = c.build(FakeAPI(runs), FakeRepo(), {}, NOW)
        body = c.encode(doc)
        self.assertEqual(len(doc["active"]), 1)
        for secret in ("SECRET", "ip-10-1-2-3", "nc-", "eu-central-1a", "run-secret-id", "TOKEN", "script", "10.1.2.3"):
            self.assertNotIn(secret, body)

    def test_only_allowlisted_keys(self):
        a = c.build(FakeAPI([run()]), FakeRepo(), {}, NOW)["active"][0]
        self.assertEqual(set(a), {"vendor", "sku", "phase", "capacity", "region", "attempt", "done", "total", "tasks",
                                  "queuedAt", "startedAt"})

    def test_results_not_loaded_raises(self):
        repo = FakeRepo()
        repo.commit_time = None
        with self.assertRaises(RuntimeError):
            c.build(FakeAPI([]), repo, {}, NOW)

    def test_size_cap(self):
        c.encode({"schema": 1, "x": "a" * 1000})
        with self.assertRaises(ValueError):
            c.encode({"schema": 1, "x": "a" * c.MAX_OUTPUT_BYTES})


class S3URL(unittest.TestCase):
    def test_accepts_only_https_amazonaws(self):
        c.S3Object("https://b.s3.eu-central-1.amazonaws.com/data/status.json", "eu-central-1")
        for url in ("http://b.s3.eu-central-1.amazonaws.com/data/status.json", "https://example.com/data/status.json",
                    "https://amazonaws.com.evil.example/x", "https://evil.example/.amazonaws.com",
                    "https://evil-amazonaws.com/x", "file:///etc/passwd", "", "ftp://b.amazonaws.com/x"):
            with self.assertRaises(ValueError, msg=url):
                c.S3Object(url, "eu-central-1")


def git(cwd, *args):
    env = {"PATH": os.environ["PATH"], "HOME": cwd, "GIT_CONFIG_NOSYSTEM": "1", "GIT_AUTHOR_NAME": "t",
           "GIT_AUTHOR_EMAIL": "t@example.com", "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@example.com"}
    return subprocess.run(["git", "-C", cwd, *args], check=True, capture_output=True, text=True, env=env).stdout


class ResultsRepoTest(unittest.TestCase):
    """The reader against a tiny local repo, cloned over file:// (the test lifts the HTTPS-only setting)."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.src = os.path.join(self.tmp.name, "src")
        os.mkdir(self.src)
        git(self.src, "init", "-q")
        for k, v in (("uploadpack.allowFilter", "true"), ("uploadpack.allowAnySHA1InWant", "true")):
            git(self.src, "config", k, v)

        def put(path, content):
            full = os.path.join(self.src, path)
            os.makedirs(os.path.dirname(full), exist_ok=True)
            with open(full, "w") as f:
                f.write(content if isinstance(content, str) else json.dumps(content))

        put("data/aws/m5.large/runs/r1.json", {"vendor": "aws", "sku": "m5.large", "phase": "Done", "plan": ["a"],
                                               "attempts": [{"api_start": ago(hours=2), "end": ago(hours=1)}]})
        put("data/aws/m5.large/runs/r2.json", {"vendor": "aws", "sku": "m5.large", "phase": "Done", "database": 1,
                                               "attempts": [{"end": ago(hours=1)}]})
        put("data/aws/m5.large/runs/r3.json", "{not json")
        put("data/aws/m5.large/runs/r4.json", {"vendor": "aws", "sku": "m5.large", "phase": "Done",
                                               "attempts": [{"end": ago(hours=1)}], "pad": "x" * c.MAX_RECORD_BYTES})
        put("data/aws/m5.large/runs/bad name.json", {"vendor": "aws"})  # path not allowlisted
        put("data/aws/m5.large/1/stress_ng/meta.json", {"exit_code": 0, "end": ago(days=2)})
        put("data/aws/m5.large/2/stress_ng/meta.json", {"exit_code": 0, "end": ago(days=1)})
        put("data/aws/m5.large/3/stress_ng/meta.json", {"exit_code": 1, "end": ago(days=3)})
        put("data/gcp/n2-standard-2/1/Bad_Task/meta.json", {"exit_code": 0, "end": ago(days=1)})  # bad task name
        put("data/gcp/n2-standard-2/1/ok/meta.json", {"exit_code": True, "end": ago(days=1)})  # a boolean is not 0
        put("data/gcp/n2-standard-2/1/ok2/meta.json", {"exit_code": 0, "end": "0001-01-01T00:00:00Z"})
        os.symlink("/etc/passwd", os.path.join(self.src, "data/aws/m5.large/9.json"))
        os.makedirs(os.path.join(self.src, "data/aws/link/1/t"))
        os.symlink("/etc/passwd", os.path.join(self.src, "data/aws/link/1/t/meta.json"))
        git(self.src, "add", "-A")
        git(self.src, "commit", "-q", "-m", "results")

    def refresh(self, workdir):
        git_open = [*c.GIT, "-c", "protocol.file.allow=always"]
        repo = c.ResultsRepo(workdir)
        with mock.patch.object(c, "RESULTS_REPO", "file://" + self.src), mock.patch.object(c, "GIT", git_open):
            repo.refresh(NOW)
        return repo

    def test_reads_records_and_task_results(self):
        repo = self.refresh(self.tmp.name)
        self.assertEqual([(r["vendor"], r["sku"], r["phase"]) for r in repo.records], [("aws", "m5.large", "Done")])
        # earliest successful result only; failed, boolean exit code, bad task name, bad time and symlinks are ignored
        self.assertEqual(list(repo.benchmarked), ["aws"])
        self.assertEqual(list(repo.benchmarked["aws"]), ["m5.large"])
        self.assertEqual(repo.benchmarked["aws"]["m5.large"], c.parse_time(ago(days=2)))
        self.assertIsNotNone(repo.commit_time)
        # a bare clone: no working tree on disk
        self.assertFalse(os.path.exists(os.path.join(repo.dir, "data")))

    def test_second_refresh_fetches_nothing_new(self):
        repo = self.refresh(self.tmp.name)
        before = set(repo.fetched)
        git_open = [*c.GIT, "-c", "protocol.file.allow=always"]
        with mock.patch.object(c, "RESULTS_REPO", "file://" + self.src), mock.patch.object(c, "GIT", git_open):
            repo.refresh(NOW)
        self.assertEqual(before, repo.fetched)
        self.assertEqual(len(repo.records), 1)

    def test_path_patterns(self):
        ok = "data/aws/m5.large/runs/r12-ab.json"
        self.assertTrue(c.RECORD_PATH_RE.match(ok))
        for bad in ("data/aws/m5.large/runs/../r1.json", "data/AWS/m5.large/runs/r1.json", "data/aws/m5.large/runs/x1.json",
                    "data/aws/m5.large/runs/r1.json\nx", "data/aws/-bad/runs/r1.json"):
            self.assertIsNone(c.RECORD_PATH_RE.match(bad), bad)


if __name__ == "__main__":
    unittest.main()
