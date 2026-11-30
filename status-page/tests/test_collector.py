"""Collector tests: sanitizers (poisoned input), the results-repo reader, the size cap and the S3 URL check.

Run from status-page/ with:  python3 -I -m unittest discover -s tests -v
"""
import datetime as dt
import json
import os
import subprocess
import sys
import tempfile
import types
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

    @staticmethod
    def keeper_rows(rows):
        resp = mock.MagicMock()
        resp.__enter__.return_value.read.return_value = json.dumps(rows).encode()
        return mock.patch.object(c.urllib.request, "urlopen", return_value=resp)

    def test_vendor_info(self):
        logo = "https://sparecores.com/assets/images/vendors/aws.svg"
        rows = [{"vendor_id": "aws", "name": "Amazon Web Services", "logo": logo}, {"vendor_id": "x", "name": "bad"},
                {"vendor_id": "gcp", "name": "<b>Google</b>"}, "junk", {"vendor_id": 5, "name": "N"}]
        with self.keeper_rows(rows):
            self.assertEqual(c.vendor_info(), {"aws": {"name": "Amazon Web Services", "logo": logo}})

    def test_vendor_logo_accepts_only_sparecores_svg(self):
        good = "https://sparecores.com/assets/images/vendors/hcloud-2.svg"
        bad = ["javascript:alert(1)", "http://sparecores.com/assets/images/vendors/aws.svg",
               "https://evil.example/assets/images/vendors/aws.svg",
               "https://sparecores.com.evil.example/assets/images/vendors/aws.svg",
               "https://sparecores.com/assets/images/vendors/../../../x.svg",
               "https://sparecores.com/assets/images/vendors/aws.png",
               "https://sparecores.com/assets/images/vendors/aws.svg?x=1",
               "https://sparecores.com/assets/images/vendors/aws.svg\n",
               42, ["https://sparecores.com/assets/images/vendors/aws.svg"], None]
        rows = [{"vendor_id": "ok", "name": "Ok", "logo": good}]
        rows += [{"vendor_id": f"bad{i}", "name": "Bad", "logo": v} for i, v in enumerate(bad)]
        with self.keeper_rows(rows):
            info = c.vendor_info()
        self.assertEqual(info["ok"]["logo"], good)
        self.assertEqual([info[f"bad{i}"]["logo"] for i in range(len(bad))], [None] * len(bad))

    def test_vendor_info_when_keeper_is_down(self):
        with mock.patch.object(c.urllib.request, "urlopen", side_effect=OSError):
            self.assertEqual(c.vendor_info(), {})


class FakeAPI:
    def __init__(self, runs):
        self.runs = runs

    def get(self, path):
        if path == c.RUN_LIST:
            return {"items": self.runs}
        raise OSError("no configmap")  # offered listings unavailable: the vendors show no coverage


class FakeRepo:
    commit_time = NOW
    refreshed_at = NOW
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

    def test_vendor_logo_published_or_null(self):
        logo = "https://sparecores.com/assets/images/vendors/aws.svg"
        with_info = c.build(FakeAPI([]), FakeRepo(), {"aws": {"name": "Amazon Web Services", "logo": logo}}, NOW)
        without = c.build(FakeAPI([]), FakeRepo(), {}, NOW)
        aws = next(v for v in with_info["vendors"] if v["vendor"] == "aws")
        self.assertEqual((aws["name"], aws["logo"]), ("Amazon Web Services", logo))
        self.assertTrue(all(v["logo"] is None and v["name"] == v["vendor"] for v in without["vendors"]))

    def test_only_allowlisted_keys(self):
        a = c.build(FakeAPI([run()]), FakeRepo(), {}, NOW)["active"][0]
        self.assertEqual(set(a), {"vendor", "sku", "phase", "capacity", "region", "attempt", "done", "total", "tasks",
                                  "queuedAt", "startedAt"})

    def test_results_not_loaded_raises(self):
        repo = FakeRepo()
        repo.commit_time = None
        with self.assertRaises(RuntimeError):
            c.build(FakeAPI([]), repo, {}, NOW)

    def test_old_results_refresh_stops_the_output(self):
        repo = FakeRepo()
        repo.refreshed_at = NOW - c.MAX_RESULTS_AGE - dt.timedelta(minutes=1)
        with self.assertRaises(RuntimeError):
            c.build(FakeAPI([]), repo, {}, NOW)
        repo.refreshed_at = NOW - c.MAX_RESULTS_AGE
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


STS_RESPONSE = """<AssumeRoleWithWebIdentityResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">
<AssumeRoleWithWebIdentityResult><Credentials><AccessKeyId>AKIDTEST</AccessKeyId>
<SecretAccessKey>secret-test</SecretAccessKey><SessionToken>token-test</SessionToken>
<Expiration>{expiration}</Expiration></Credentials></AssumeRoleWithWebIdentityResult></AssumeRoleWithWebIdentityResponse>"""


def response(body=b""):
    resp = mock.MagicMock()
    resp.__enter__.return_value.read.return_value = body
    return resp


class S3Upload(unittest.TestCase):
    URL = "https://b.s3.eu-central-1.amazonaws.com/data/status.json"

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        token = os.path.join(tmp.name, "token")
        with open(token, "w") as f:
            f.write("web-identity-token\n")
        env = mock.patch.dict(os.environ, {"AWS_WEB_IDENTITY_TOKEN_FILE": token,
                                           "AWS_ROLE_ARN": "arn:aws:iam::123456789012:role/test"})
        env.start()
        self.addCleanup(env.stop)

    def sts_body(self, **delta):
        expiration = (dt.datetime.now(dt.timezone.utc) + dt.timedelta(**delta)).strftime("%Y-%m-%dT%H:%M:%SZ")
        return STS_RESPONSE.format(expiration=expiration).encode()

    def test_sts_exchange_and_caching(self):
        obj = c.S3Object(self.URL, "eu-central-1")
        with mock.patch.object(c.urllib.request, "urlopen", return_value=response(self.sts_body(hours=1))) as urlopen:
            keys = obj._credentials(dt.datetime.now(dt.timezone.utc))
            again = obj._credentials(dt.datetime.now(dt.timezone.utc))
        self.assertEqual(keys, {"AccessKeyId": "AKIDTEST", "SecretAccessKey": "secret-test", "SessionToken": "token-test"})
        self.assertEqual(again, keys)
        self.assertEqual(urlopen.call_count, 1, "the second call uses the cached keys")
        req = urlopen.call_args.args[0]
        self.assertEqual(req.full_url, "https://sts.eu-central-1.amazonaws.com/")
        query = c.urllib.parse.parse_qs(req.data.decode())
        self.assertEqual(query["Action"], ["AssumeRoleWithWebIdentity"])
        self.assertEqual(query["RoleArn"], ["arn:aws:iam::123456789012:role/test"])
        self.assertEqual(query["WebIdentityToken"], ["web-identity-token"])

    def test_keys_close_to_expiry_are_renewed(self):
        obj = c.S3Object(self.URL, "eu-central-1")
        with mock.patch.object(c.urllib.request, "urlopen", return_value=response(self.sts_body(minutes=3))) as urlopen:
            obj._credentials(dt.datetime.now(dt.timezone.utc))
            obj._credentials(dt.datetime.now(dt.timezone.utc))
        self.assertEqual(urlopen.call_count, 2, "keys with under 5 minutes left are not reused")

    def test_put_is_signed_with_the_session_token(self):
        obj = c.S3Object(self.URL, "eu-central-1")
        obj.keys, obj.expires = {"AccessKeyId": "AK", "SecretAccessKey": "SK", "SessionToken": "ST"}, NOW + dt.timedelta(hours=1)
        with mock.patch.object(c.urllib.request, "urlopen", return_value=response()) as urlopen:
            obj.put("{}", "public, max-age=30")
        req = urlopen.call_args.args[0]
        self.assertEqual((req.get_method(), req.full_url), ("PUT", self.URL))
        self.assertEqual(req.get_header("X-amz-security-token"), "ST")
        self.assertIn("Credential=AK/", req.get_header("Authorization"))

    def test_rejected_put_clears_the_cached_keys(self):
        for code, cleared in ((400, True), (403, True), (500, False)):
            obj = c.S3Object(self.URL, "eu-central-1")
            obj.keys, obj.expires = {"AccessKeyId": "AK", "SecretAccessKey": "SK", "SessionToken": "ST"}, NOW + dt.timedelta(hours=1)
            error = c.urllib.error.HTTPError(self.URL, code, "x", {}, None)
            with mock.patch.object(c.urllib.request, "urlopen", side_effect=error):
                with self.assertRaises(c.urllib.error.HTTPError):
                    obj.put("{}", "public, max-age=30")
            self.assertEqual(obj.keys is None, cleared, code)

    def test_missing_env_var_is_named_in_the_log(self):
        with mock.patch.dict(os.environ):
            del os.environ["AWS_ROLE_ARN"]
            with mock.patch.object(c, "log") as log, self.assertRaises(KeyError):
                c.require_env("AWS_ROLE_ARN")
        log.assert_called_once_with("missing environment variable: AWS_ROLE_ARN")


class Main(unittest.TestCase):
    """Argument precedence: --out wins over --s3-url and $SITE_DATA_URL; --s3-url wins over the environment."""
    ENV_URL = "https://env.s3.eu-central-1.amazonaws.com/data/status.json"
    ARG_URL = "https://arg.s3.eu-central-1.amazonaws.com/data/status.json"

    def run_main(self, argv, env=None, refreshed_at=NOW):
        repo = types.SimpleNamespace(commit_time=NOW, refreshed_at=refreshed_at, records=[], benchmarked={},
                                     refresh=lambda now: None)
        with mock.patch.object(sys, "argv", ["collector.py", "--interval", "0", "--dump-dir", "x", *argv]), \
                mock.patch.dict(os.environ, {"SITE_DATA_URL": "", **(env or {})}), \
                mock.patch.object(c, "S3Object") as s3, mock.patch.object(c, "write_file") as write, \
                mock.patch.object(c, "DumpDir", return_value=FakeAPI([])), \
                mock.patch.object(c, "ResultsRepo", return_value=repo), \
                mock.patch.object(c, "vendor_info", return_value={}):
            c.main()
        return s3, write

    def test_out_wins_over_s3_url(self):
        s3, write = self.run_main(["--out", "/tmp/o.json", "--s3-url", self.ARG_URL], {"SITE_DATA_URL": self.ENV_URL})
        s3.assert_not_called()
        self.assertEqual(write.call_args.args[0], "/tmp/o.json")

    def test_s3_url_wins_over_environment(self):
        s3, write = self.run_main(["--s3-url", self.ARG_URL], {"SITE_DATA_URL": self.ENV_URL})
        s3.assert_called_once_with(self.ARG_URL, mock.ANY)
        s3.return_value.put.assert_called_once()
        write.assert_not_called()

    def test_environment_is_the_default(self):
        s3, _ = self.run_main([], {"SITE_DATA_URL": self.ENV_URL})
        s3.assert_called_once_with(self.ENV_URL, mock.ANY)

    def test_no_target_is_an_error(self):
        with self.assertRaises(SystemExit):
            self.run_main([], {"SITE_DATA_URL": ""})

    def test_stale_results_are_not_uploaded(self):
        s3, _ = self.run_main(["--s3-url", self.ARG_URL], refreshed_at=NOW - dt.timedelta(hours=2))
        s3.return_value.put.assert_not_called()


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
        put("data/aws/m5.large/runs/bad name.json",  # a valid record at a path that is not allowlisted
            {"vendor": "aws", "sku": "m5.large", "phase": "Done", "attempts": [{"end": ago(hours=3)}]})
        put("data/aws/m5.large/1/stress_ng/meta.json", {"exit_code": 0, "end": ago(days=2)})
        put("data/aws/m5.large/2/stress_ng/meta.json", {"exit_code": 0, "end": ago(days=1)})
        put("data/aws/m5.large/3/stress_ng/meta.json", {"exit_code": 1, "end": ago(days=3)})
        put("data/gcp/n2-standard-2/1/Bad_Task/meta.json", {"exit_code": 0, "end": ago(days=1)})  # bad task name
        put("data/gcp/n2-standard-2/1/ok/meta.json", {"exit_code": True, "end": ago(days=1)})  # a boolean is not 0
        put("data/gcp/n2-standard-2/1/ok2/meta.json", {"exit_code": 0, "end": "0001-01-01T00:00:00Z"})
        # Symlinks at allowlisted paths whose target text is a valid, successful JSON document: only the mode check
        # can reject them.
        os.symlink(json.dumps({"vendor": "aws", "sku": "m5.large", "phase": "Done", "attempts": [{"end": ago(hours=1)}]}),
                   os.path.join(self.src, "data/aws/m5.large/runs/r9.json"))
        os.makedirs(os.path.join(self.src, "data/aws/link/1/t"))
        os.symlink(json.dumps({"exit_code": 0, "end": ago(hours=1)}), os.path.join(self.src, "data/aws/link/1/t/meta.json"))
        git(self.src, "add", "-A")
        git(self.src, "commit", "-q", "-m", "results")

    def refresh(self, workdir, repo=None, now=NOW, url=None):
        git_open = [*c.GIT, "-c", "protocol.file.allow=always"]
        repo = repo or c.ResultsRepo(workdir)
        with mock.patch.object(c, "RESULTS_REPO", url or "file://" + self.src), mock.patch.object(c, "GIT", git_open):
            repo.refresh(now)
        return repo

    def test_reads_records_and_task_results(self):
        repo = self.refresh(self.tmp.name)
        self.assertEqual([(r["vendor"], r["sku"], r["phase"]) for r in repo.records], [("aws", "m5.large", "Done")])
        # earliest successful result only; failed, boolean exit code, bad task name, bad time and symlinks are ignored
        self.assertEqual(list(repo.benchmarked), ["aws"])
        self.assertEqual(list(repo.benchmarked["aws"]), ["m5.large"])  # not "link": the symlink is rejected
        self.assertEqual(repo.benchmarked["aws"]["m5.large"], c.parse_time(ago(days=2)))
        self.assertIsNotNone(repo.commit_time)
        # a bare clone: no working tree on disk
        self.assertFalse(os.path.exists(os.path.join(repo.dir, "data")))

    def test_second_refresh_fetches_nothing_new(self):
        repo = self.refresh(self.tmp.name)
        before = set(repo.fetched)
        self.assertTrue(before)
        with mock.patch.object(repo, "git", wraps=repo.git) as git_call:
            self.refresh(self.tmp.name, repo)
        calls = [call.args for call in git_call.call_args_list]
        self.assertTrue(any("ls-tree" in args for args in calls), "the spy sees the git calls")
        self.assertFalse(any("--stdin" in args for args in calls), "no blob fetch ran")
        self.assertEqual(before, repo.fetched)
        self.assertEqual(len(repo.records), 1)

    def test_daily_reclone_failure_recovers(self):
        repo = self.refresh(self.tmp.name)
        later = NOW + 2 * c.RECLONE_AFTER
        with self.assertRaises(subprocess.CalledProcessError):
            self.refresh(self.tmp.name, repo, later, "file://" + os.path.join(self.tmp.name, "missing"))
        self.assertIsNone(repo.cloned_at)
        self.assertEqual(repo.fetched, set())
        self.refresh(self.tmp.name, repo, later + dt.timedelta(minutes=10))
        self.assertEqual(len(repo.records), 1)
        self.assertEqual(repo.refreshed_at, later + dt.timedelta(minutes=10))
        self.assertTrue(repo.fetched)

    def test_path_patterns(self):
        ok = "data/aws/m5.large/runs/r12-ab.json"
        self.assertTrue(c.RECORD_PATH_RE.match(ok))
        for bad in ("data/aws/m5.large/runs/../r1.json", "data/AWS/m5.large/runs/r1.json", "data/aws/m5.large/runs/x1.json",
                    "data/aws/m5.large/runs/r1.json\nx", "data/aws/-bad/runs/r1.json"):
            self.assertIsNone(c.RECORD_PATH_RE.match(bad), bad)


if __name__ == "__main__":
    unittest.main()
