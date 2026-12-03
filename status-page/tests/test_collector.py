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
                                  "queuedAt", "startedAt", "waitingForCapacity", "offeringsRefused", "lastRefusedAt"})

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


def attempt(start_ago, capacity="spot", outcome="Completed", end_ago=None, **extra):
    """A published attempt: api_start `start_ago` hours ago, API call 10 s, boot 20 s, join 60 s, ending at `end_ago` hours
    ago (default 1 h after the start). Pass a timestamp as None to drop it."""
    start = NOW - dt.timedelta(hours=start_ago)
    end = NOW - dt.timedelta(hours=start_ago - 1 if end_ago is None else end_ago)
    fmt = lambda t: t.strftime("%Y-%m-%dT%H:%M:%SZ")
    a = {"capacity_type": capacity, "outcome": outcome, "region": "eu-central-1", "api_start": fmt(start),
         "api_end": fmt(start + dt.timedelta(seconds=10)), "machine_start": fmt(start + dt.timedelta(seconds=30)),
         "node_ready": fmt(start + dt.timedelta(seconds=90)), "end": end.isoformat()}
    a.update(extra)
    return {k: v for k, v in a.items() if v is not None}


def record(*attempts, vendor="aws", phase="Done", sku="m5.large"):
    return c.clean_record({"vendor": vendor, "sku": sku, "phase": phase, "plan": ["a"], "attempts": list(attempts)})


class Percentiles(unittest.TestCase):
    def test_nearest_rank(self):
        self.assertIsNone(c.percentile([], 50))
        self.assertEqual(c.percentile([7], 90), 7)
        self.assertEqual(c.percentile([4, 1, 3, 2], 50), 2)  # the lower middle value, never an average
        self.assertEqual(c.percentile(list(range(1, 11)), 90), 9)
        self.assertEqual(c.percentile(list(range(1, 101)), 90), 90)
        self.assertEqual(c.percentile([1.4, 100.2], 90), 100)

    def test_seconds_validator(self):
        for bad in (True, -1, "5", None, c.MAX_SECONDS + 1, [1]):
            self.assertIsNone(c.seconds(bad), bad)
        self.assertEqual(c.seconds(12.6), 13)
        self.assertEqual(c.seconds(0), 0)


class WaitingForCapacity(unittest.TestCase):
    ICE_MESSAGE = ("insufficient capacity, tried 20 offerings in 8 regions / 20 zones; classes: InsufficientCapacity:20; "
                   "last error: InsufficientCapacity (InsufficientInstanceCapacity): operation error EC2: RunInstances")

    def provisioning(self, failures=(), events=(), uninitialized=(), phase="Provisioning"):
        r = run()
        r["status"].update({"phase": phase, "launchFailures": list(failures), "uninitializedClaims": list(uninitialized),
                            "attempts": [{"start": ago(minutes=60), "launchEvents": list(events)}]})
        return c.clean_active(r)

    @staticmethod
    def failure(message, **kw):
        return {"nodeClaim": "bench-SECRET", "message": message, "time": ago(minutes=kw.get("minutes", 57))}

    @staticmethod
    def event(minutes, refused=20, launched=False):
        e = {"name": "ev", "time": ago(minutes=minutes), "tried": refused,
             "failed": [{"outcome": "InsufficientCapacity", "region": "us-east-1", "message": "SECRET"}] * refused}
        return {**e, "launched": {"outcome": "launched"}} if launched else e

    def test_capacity_refusal_is_waiting(self):
        a = self.provisioning([self.failure(self.ICE_MESSAGE)], [self.event(57)])
        self.assertEqual((a["waitingForCapacity"], a["offeringsRefused"], a["lastRefusedAt"]),
                         (True, 20, c.iso_minute(c.parse_time(ago(minutes=57)))))
        body = json.dumps(a)
        self.assertNotIn("SECRET", body)
        self.assertNotIn("InsufficientInstanceCapacity", body)

    def test_a_newer_launch_means_starting(self):
        failure = self.failure(self.ICE_MESSAGE, minutes=57)
        claim = [{"nodeClaim": "bench-x", "capacityType": "spot", "launched": ago(minutes=50)}]
        self.assertFalse(self.provisioning([failure], [self.event(57)], uninitialized=claim)["waitingForCapacity"])
        self.assertFalse(self.provisioning([failure], [self.event(57), self.event(50, 0, launched=True)])["waitingForCapacity"])
        older = [{"nodeClaim": "bench-x", "launched": ago(minutes=70)}]  # launched before the refusal
        self.assertTrue(self.provisioning([failure], [self.event(57)], uninitialized=older)["waitingForCapacity"])

    def test_latest_failure_decides(self):
        old_ice = self.failure(self.ICE_MESSAGE, minutes=57)
        quota = self.failure("quota exceeded: QuotaExceeded (VcpuLimit): too many", minutes=10)
        self.assertFalse(self.provisioning([old_ice, quota], [self.event(57)])["waitingForCapacity"])
        self.assertTrue(self.provisioning([quota, self.failure(self.ICE_MESSAGE, minutes=5)])["waitingForCapacity"])

    def test_other_failures_are_starting(self):
        for message in ("Retryable (RequestLimitExceeded): slow down", "Unsupported (X): no", "boom", "", None, 5,
                        "insufficient capacity, tried 3 offerings; QuotaExceeded (Limit): last"):
            a = self.provisioning([self.failure(message)], [self.event(57)])
            self.assertFalse(a["waitingForCapacity"], message)
            self.assertEqual((a["offeringsRefused"], a["lastRefusedAt"]), (None, None))
        self.assertTrue(self.provisioning([self.failure("ZoneUnusable (Z): zone off")])["waitingForCapacity"])

    def test_no_failures_is_starting(self):
        self.assertFalse(self.provisioning()["waitingForCapacity"])
        self.assertFalse(c.clean_active(run())["waitingForCapacity"])

    def test_only_provisioning_runs_wait(self):
        a = self.provisioning([self.failure(self.ICE_MESSAGE)], phase="Running")
        self.assertEqual((a["waitingForCapacity"], a["lastRefusedAt"]), (False, None))

    def test_count_without_events_and_with_poisoned_data(self):
        a = self.provisioning([self.failure(self.ICE_MESSAGE)])
        self.assertEqual((a["waitingForCapacity"], a["offeringsRefused"]), (True, None))
        r = run()
        r["status"].update({"phase": "Provisioning", "launchFailures": ["x", {"time": "garbage", "message": self.ICE_MESSAGE}, 5],
                            "uninitializedClaims": "junk", "attempts": [{"launchEvents": [5, {"failed": "junk"}]}]})
        self.assertFalse(c.clean_active(r)["waitingForCapacity"])


class Provisioning(unittest.TestCase):
    def rel(self, *runs, vendor="aws"):
        return c.provisioning([r for r in runs if r], vendor, NOW)

    def test_start_time_and_its_parts(self):
        r = self.rel(record(attempt(5)), record(attempt(4, capacity="on-demand")))
        self.assertEqual(r["startSpot"], {"n": 1, "medianS": 90, "p90S": 90, "apiS": 10, "bootS": 20, "joinS": 60})
        self.assertEqual(r["startOnDemand"]["n"], 1)

    def test_create_call_that_blocks_until_boot_has_zero_boot(self):
        # Azure-like: machine_start (5 s) precedes api_end (40 s); the join counts from api_end
        a = attempt(5, api_end=(NOW - dt.timedelta(hours=5) + dt.timedelta(seconds=40)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                    machine_start=(NOW - dt.timedelta(hours=5) + dt.timedelta(seconds=5)).strftime("%Y-%m-%dT%H:%M:%SZ"))
        s = self.rel(record(a))["startSpot"]
        self.assertEqual((s["medianS"], s["apiS"], s["bootS"], s["joinS"]), (90, 40, 0, 50))

    def test_total_needs_start_and_ready_in_order_parts_are_dropped_separately(self):
        good = record(attempt(5))
        no_ready = record(attempt(5, node_ready=None))
        ready_before_start = record(attempt(5, node_ready=ago(days=40)))
        odd_launch = record(attempt(5, api_end=ago(days=40)))  # api_end before api_start: no API part, boot and join are fine
        no_machine = record(attempt(5, machine_start=None))
        no_node = record(attempt(5, outcome="ProvisioningFailed", region=None, api_end=None, machine_start=None, node_ready=None))
        r = self.rel(good, no_ready, ready_before_start, odd_launch, no_machine, no_node)
        self.assertEqual(r["startSpot"]["n"], 3)
        self.assertEqual(r["spotAttempts"], 5, "attempts with a node but odd times still count as spot servers")
        only = self.rel(no_machine)["startSpot"]
        self.assertEqual((only["medianS"], only["apiS"], only["bootS"], only["joinS"]), (90, 10, None, None))
        self.assertIsNone(self.rel(odd_launch)["startSpot"]["apiS"])

    def test_window_is_30_days_by_attempt_end(self):
        old = record(attempt(24 * 31 + 1, end_ago=24 * 31))
        edge = record(attempt(24 * 29 + 1, end_ago=24 * 29))
        self.assertEqual(self.rel(old)["spotAttempts"], 0)
        self.assertEqual(self.rel(edge)["spotAttempts"], 1)

    def test_on_demand_only_vendor_has_no_spot_numbers(self):
        r = self.rel(record(attempt(3, capacity="on-demand"), vendor="hcloud"), vendor="hcloud")
        self.assertEqual(r["startOnDemand"]["n"], 1)
        self.assertEqual(r["startSpot"]["n"], 0)
        self.assertIsNone(r["startSpot"]["medianS"])
        self.assertEqual((r["spotTypes"], r["spotAttempts"], r["spotNodeHours"]), (0, 0, 0))
        self.assertEqual(r["spotWait"], {"n": 0, "medianS": None, "p90S": None})
        self.assertEqual(self.rel(record(attempt(3), vendor="aws"), vendor="hcloud")["startSpot"]["n"], 0,
                         "other vendors' runs are not mixed in")

    def test_spot_wait_counts_first_nodes_only(self):
        runs = [record(attempt(10 + i, capacity_wait_s=w)) for i, w in enumerate([10, 20, 30, 40, 1000])]
        runs.append(record(attempt(3, capacity_wait_s=None)))  # an old record without the field
        runs.append(record(attempt(3, capacity="on-demand", capacity_wait_s=5000)))  # not a spot wait
        # interrupted, then a replacement node: the second wait (9000 s) is a re-acquisition, not a first-node wait
        runs.append(record(attempt(9, outcome="SpotInterrupted", end_ago=8.5, capacity_wait_s=50),
                           attempt(8, capacity_wait_s=9000)))
        # the first attempt got no node (waited, failed); the next one is the run's first node: it counts
        runs.append(record(attempt(7, capacity=None, outcome="LaunchFailed", region=None, api_end=None, machine_start=None,
                                   node_ready=None, capacity_wait_s=None), attempt(6, capacity_wait_s=60)))
        self.assertEqual(self.rel(*runs)["spotWait"], {"n": 7, "medianS": 40, "p90S": 1000})

    def test_spot_types_without_spot(self):
        def bare(outcome, **extra):
            return attempt(5, capacity=None, outcome=outcome, region=None, api_end=None, machine_start=None, node_ready=None,
                           **extra)
        spot_ice = {"capacity_type": "spot", "outcome": "InsufficientCapacity"}
        spot_unsupported = {"capacity_type": "spot", "outcome": "Unsupported"}
        runs = [
            record(bare("SpotUnavailable"), phase="Failed", sku="a-no-spot"),
            record(bare("SpotUnavailable"), phase="Failed", sku="a-no-spot"),  # the same type again: counted once
            record(bare("SpotRejected"), phase="Failed", sku="b-rejected"),  # a rejection is not missing capacity
            record(bare("LaunchFailed", launch_attempts=[spot_unsupported]), attempt(4, capacity="on-demand"), sku="c-refused"),
            record(bare("LaunchFailed", launch_attempts=[spot_ice]), attempt(4, capacity="on-demand"), sku="d-fell-back"),
            record(attempt(5), sku="e-spot"),
            record(bare("SpotUnavailable"), phase="Failed", sku="f-both"),
            record(attempt(4), sku="f-both"),  # the type did get spot in the window
            record(attempt(5, outcome="ProvisioningFailed", region=None, api_end=None, machine_start=None, node_ready=None),
                   sku="g-old-record"),  # a spot attempt without node or launch_attempts says nothing
            record(attempt(5, capacity="on-demand"), sku="h-on-demand"),
        ]
        r = self.rel(*runs)
        self.assertEqual((r["spotTypes"], r["spotTypesWithoutSpot"]), (4, 2))  # a, d, e, f tried; a and d never got spot

    def test_interruptions_and_completions(self):
        runs = [record(attempt(5, outcome="SpotInterrupted", end_ago=4), attempt(4)),  # 59 min + 59 min
                record(attempt(3, outcome="NodeLost")),
                record(attempt(3, capacity="on-demand", outcome="SpotInterrupted"))]  # not a spot attempt
        r = self.rel(*runs)
        self.assertEqual((r["spotAttempts"], r["spotInterrupted"], r["spotCompleted"]), (3, 1, 1))
        # node hours: ready (90 s after the start) to the end of the attempt
        self.assertAlmostEqual(r["spotNodeHours"], round(3 * (3600 - 90) / 3600, 1), places=1)

    def test_launches_that_hit_no_capacity(self):
        ice = {"outcome": "InsufficientCapacity", "capacity_type": "spot"}
        zone = {"outcome": "ZoneUnusable", "capacity_type": "spot"}
        other = {"outcome": "Unsupported", "capacity_type": "spot"}
        sweep = attempt(6, launch_attempts_tried=35, launch_attempts=[ice] * 30 + [zone] * 4 + [{"outcome": "launched"}])
        clean = attempt(5, capacity="on-demand", launch_attempts_tried=1, launch_attempts=[{"outcome": "launched"}])
        refused = attempt(4, launch_attempts_tried=2, launch_attempts=[other, {"outcome": "launched"}])
        no_data = attempt(3)  # an old record without launch attempts is no launch
        r = self.rel(record(sweep), record(clean), record(refused), record(no_data))
        self.assertEqual((r["launches"], r["launchesNoCapacity"]), (3, 1), "a launch counts once however many tries failed")

    def test_nan_and_infinity_are_dropped(self):
        for bad in (float("nan"), float("inf"), float("-inf")):
            a = record(attempt(5, capacity_wait_s=bad, launch_attempts_tried=bad))["attempts"][0]
            self.assertEqual((a["waitS"], a["tries"]), (None, None), bad)
        self.assertIsNone(c.seconds(float("nan")))

    def test_uppercase_region_counts_as_a_node(self):
        """OVH regions such as GRA11 are uppercase: they count as nodes in the provisioning numbers and show in Now."""
        rec = record(attempt(5, region="GRA11"), vendor="ovh")
        self.assertTrue(rec["attempts"][0]["node"])
        self.assertEqual(c.provisioning([rec], "ovh", NOW)["startSpot"]["n"], 1)
        self.assertEqual(c.clean_active(run(vendor="ovh", sku="b2-7"))["region"], "eu-central-1")
        r = run(vendor="ovh", sku="b2-7")
        r["status"]["region"] = "GRA11"
        self.assertEqual(c.clean_active(r)["region"], "GRA11")

    def test_poisoned_attempt_fields(self):
        a = attempt(5, capacity="<b>", outcome="x" * 100, region="<script>", capacity_wait_s="9", launch_attempts_tried=True,
                    launch_attempts="junk")
        clean = record(a)["attempts"][0]
        self.assertEqual((clean["capacity"], clean["outcome"], clean["node"], clean["waitS"], clean["tries"]),
                         (None, None, False, None, None))

    def test_only_allowlisted_keys_and_json_safe(self):
        doc = c.build(FakeAPI([]), FakeRepoWith([record(attempt(5))]), {}, NOW)
        self.assertEqual(set(doc["provisioning"][0]), {
            "vendor", "startSpot", "startOnDemand", "spotWait", "spotTypes", "spotTypesWithoutSpot", "spotAttempts",
            "spotInterrupted", "spotCompleted", "spotNodeHours", "launches", "launchesNoCapacity"})
        self.assertEqual([v["vendor"] for v in doc["provisioning"]], c.VENDORS)
        self.assertEqual(set(doc["recent"][0]), {"vendor", "sku", "phase", "endedAt", "minutes", "tasks", "capacity",
                                                 "spotReclaims"})
        c.encode(doc)

    def test_worst_case_document_fits(self):
        ice = {"outcome": "InsufficientCapacity", "capacity_type": "spot"}
        runs = [record(attempt(48 * i + 5, launch_attempts_tried=50, launch_attempts=[ice] * 50, capacity_wait_s=99999),
                       vendor=v, sku=f"type{i}")
                for v in c.VENDORS for i in range(40)]
        doc = c.build(FakeAPI([run() for _ in range(300)]), FakeRepoWith(runs), {}, NOW)
        self.assertEqual(len(doc["provisioning"]), len(c.VENDORS))
        self.assertLess(len(c.encode(doc)), c.MAX_OUTPUT_BYTES)


def ep(**kw):
    """Epoch seconds of NOW minus a delta, as the timeline publishes them."""
    return int((NOW - dt.timedelta(**kw)).timestamp())


def live_run(phase="Running", attempt_n=1, node="bench-1", started=dict(minutes=30), tasks=(), closed=None, **status):
    """A BenchmarkRun of the timeline: spec.runId, the current attempt and its tasks."""
    attempts = [{"n": attempt_n, "start": ago(**started)}] if started else []
    if attempts and node:
        attempts[0]["node"] = node
    if attempts and closed:  # the controller closes the attempt: (minutes ago, outcome)
        attempts[0].update(end=ago(minutes=closed[0]), outcome=closed[1])
    return {"metadata": {"creationTimestamp": ago(hours=2)},
            "spec": {"vendor": "aws", "sku": "m5.large", "runId": "r20261202t1000-ab12", "regions": ["eu-west-1", "us-east-1"]},
            "status": {"phase": phase, "capacityType": "spot", "region": "eu-central-1", "zone": "eu-central-1a",
                       "attempts": attempts, "tasks": list(tasks), **status}}


class Timeline(unittest.TestCase):
    def servers(self, records=(), runs=()):
        return c.timeline(list(records), list(runs), NOW)["servers"]

    def test_finished_attempt_from_a_record(self):
        rec = record(attempt(5, outcome="SpotInterrupted", zone="eu-central-1a", end_ago=4.5), vendor="gcp", sku="n2-standard-2")
        doc = c.timeline([rec], [], NOW)
        self.assertEqual(doc["days"], 7)
        self.assertEqual(doc["servers"], [["gcp", "eu-central-1", "eu-central-1a", "n2-standard-2", "spot", ep(hours=5),
                                           ep(hours=5) + 90, ep(hours=4.5), "SpotInterrupted"]])

    def test_every_attempt_with_a_node_counts_and_the_rest_do_not(self):
        rec = record(attempt(8, outcome="NodeLost", end_ago=7), attempt(6, outcome="ProvisioningFailed", region=None, node_ready=None),
                     attempt(5, capacity="on-demand", zone=None), attempt(4, api_start=None))
        rows = self.servers([rec])
        self.assertEqual([(r[4], r[2], r[8]) for r in rows], [("spot", None, "NodeLost"), ("on-demand", None, "Completed")])

    def test_seven_day_cutoff_is_on_the_end(self):
        old = record(attempt(7 * 24 + 5))  # ended 7 days and 4 hours ago
        edge = record(attempt(7 * 24 + 0.5))  # ended 30 min inside the window, started before it
        self.assertEqual([r[5] for r in self.servers([old, edge])], [ep(hours=7 * 24 + 0.5)])

    def test_running_server_startup_ends_at_the_first_task_of_the_current_attempt(self):
        tasks = [{"name": "a", "attempt": 1, "start": ago(minutes=25)},  # an earlier attempt: ignored
                 {"name": "b", "attempt": 2, "start": ago(minutes=11)}, {"name": "c", "attempt": 2, "start": ago(minutes=9)},
                 {"name": "d", "attempt": 2}, {"name": "e", "attempt": 2, "start": "junk"}]
        row = self.servers(runs=[live_run(attempt_n=2, tasks=tasks)])[0]
        self.assertEqual(row, ["aws", "eu-central-1", "eu-central-1a", "m5.large", "spot", ep(minutes=30), ep(minutes=11), None, "running"])
        self.assertIsNone(self.servers(runs=[live_run(attempt_n=3, tasks=tasks)])[0][6], "no task of this attempt yet")

    def test_only_the_current_attempt_is_shown(self):
        r = live_run()
        r["status"]["attempts"] = [{"n": 1, "start": ago(hours=3), "node": "old"}, {"n": 2, "start": ago(minutes=5), "node": "new"}]
        self.assertEqual([x[5] for x in self.servers(runs=[r])], [ep(minutes=5)])

    def test_waiting_and_starting_have_no_region(self):
        ice = {"time": ago(minutes=2), "message": "InsufficientCapacity (x): none"}
        starting = live_run("Provisioning", node=None)
        waiting = live_run("Provisioning", node=None, launchFailures=[ice])
        waiting["spec"]["sku"] = "w1"
        rows = {r[3]: r for r in self.servers(runs=[starting, waiting])}
        self.assertEqual(rows["m5.large"][8], "starting")
        self.assertEqual(rows["w1"][8], "waiting")
        for r in rows.values():  # the run's region is the previous attempt's: not published for a server not launched yet
            self.assertEqual(r[1:5], [None, None, r[3], None])
            self.assertEqual((r[5], r[6], r[7]), (ep(minutes=30), None, None))

    def test_provisioning_start_falls_back_to_the_creation_time(self):
        row = self.servers(runs=[live_run("Provisioning", node=None, started=None)])[0]
        self.assertEqual((row[5], row[8]), (ep(hours=2), "starting"))

    def test_publishing_run_with_a_closed_attempt_is_a_finished_server(self):
        tasks = [{"name": "a", "attempt": 1, "start": ago(minutes=25)}]
        run_ = live_run("Publishing", tasks=tasks, closed=(5, "Completed"))
        self.assertEqual(self.servers(runs=[run_])[0],
                         ["aws", "eu-central-1", "eu-central-1a", "m5.large", "spot", ep(minutes=30), ep(minutes=25), ep(minutes=5), "Completed"])
        interrupted = live_run("Releasing", closed=(5, "SpotInterrupted"))
        self.assertEqual(self.servers(runs=[interrupted])[0][7:], [ep(minutes=5), "SpotInterrupted"])
        self.assertEqual(self.servers(runs=[live_run("Publishing", closed=(5, "<b>"))])[0][7:], [None, "running"],
                         "an unknown outcome leaves it running")

    def test_runs_not_yet_deleted_after_finishing(self):
        done = live_run("Done", closed=(5, "Completed"))
        self.assertEqual([r[8] for r in self.servers(runs=[done, live_run("Failed", closed=(4, "NodeLost"))])], ["Completed", "NodeLost"])
        self.assertEqual(self.servers(runs=[live_run("Cancelled")]), [], "no closed attempt, no server")
        old = live_run("Done", started=dict(days=9), closed=(60 * 24 * 8, "Completed"))
        self.assertEqual(self.servers(runs=[old]), [], "outside the window")

    def test_done_run_with_a_record_is_deduplicated(self):
        rec = c.clean_record({"vendor": "aws", "sku": "m5.large", "phase": "Done", "run_id": "r20261202t1000-ab12",
                              "attempts": [attempt(2)]})
        done = live_run("Done", closed=(5, "Completed"))
        self.assertEqual(len(self.servers([rec], [done])), 1)
        self.assertEqual(len(self.servers([], [done])), 1)

    def test_other_phases_and_runs_without_node_are_not_servers(self):
        runs = [live_run("Pending", node=None), live_run("Running", node=None), live_run("Done", node=None),
                live_run("Provisioning", node=None)]
        runs[-1]["spec"]["database"] = {"engine": "postgres"}
        self.assertEqual(self.servers(runs=runs), [])

    def test_live_run_with_a_record_is_not_counted_twice(self):
        rec = c.clean_record({"vendor": "aws", "sku": "m5.large", "phase": "Done", "run_id": "r20261202t1000-ab12",
                              "attempts": [attempt(2)]})
        self.assertEqual(len(self.servers([rec], [live_run("Publishing")])), 1)
        self.assertEqual(len(self.servers([rec], [live_run("Publishing"), live_run(attempt_n=2)])), 1)
        other = live_run()
        other["spec"]["runId"] = "r20261202t1000-ffff"
        self.assertEqual(len(self.servers([rec], [other])), 2)

    def test_uppercase_region_and_zone(self):
        rows = self.servers([record(attempt(3, region="GRA11", zone="GRA11-A"), vendor="ovh")])
        self.assertEqual((rows[0][1], rows[0][2]), ("GRA11", "GRA11-A"))
        self.assertEqual(self.servers([record(attempt(3, zone="1"), vendor="azure")])[0][2], "1")

    def test_invalid_values_are_dropped(self):
        bad_region = record(attempt(3, region="eu<script>"))
        out_of_order = record(attempt(5, end_ago=6))  # ends an hour before it starts
        late_ready = record(attempt(5, end_ago=4.99, node_ready=ago(hours=4)))  # ready after the end
        early_ready = record(attempt(5, node_ready=ago(hours=6)))
        bad_state = record(attempt(5, outcome="<b>"))
        bad_zone = record(attempt(5, zone="a b<"))
        bad_cap = record(attempt(5, capacity="free"))
        future = record(attempt(-3, end_ago=-4))  # starts in 3 hours
        self.assertEqual(self.servers([bad_region, out_of_order, bad_state, future]), [])
        rows = self.servers([late_ready, early_ready, bad_zone, bad_cap])
        self.assertEqual(len(rows), 4)
        self.assertEqual([r[6] for r in rows], [None, None, rows[2][6], rows[3][6]], "an out-of-order startupEnd is dropped")
        self.assertEqual((rows[2][2], rows[3][4]), (None, None))
        self.assertEqual(self.servers(runs=[live_run(), live_run(region="x"), live_run(started=dict(minutes=-90))]), [self.servers(runs=[live_run()])[0]])
        for state in ("waiting", "starting"):  # a server not launched yet is never given a region
            self.assertEqual(c.server_row("aws", "eu-west-1", "z", "m5.large", "spot", NOW, None, None, state, NOW)[1:5],
                             [None, None, "m5.large", None])

    def test_live_servers_are_never_cut_by_the_cap(self):
        recs = [record(attempt(i + 2)) for i in range(5)]
        with mock.patch.object(c, "TIMELINE_MAX", 2):
            rows = self.servers(recs, [live_run(started=dict(days=6))])
        self.assertEqual([r[8] for r in rows], ["running", "Completed", "Completed"])

    def test_byte_budget_drops_the_oldest_finished_first(self):
        recs = [record(attempt(i + 2)) for i in range(10)]
        with mock.patch.object(c, "TIMELINE_MAX_BYTES", 400):
            rows = self.servers(recs, [live_run(started=dict(days=6))])
        self.assertLess(len(rows), 11)
        self.assertEqual(rows[0][8], "running")
        self.assertEqual([r[5] for r in rows[1:]], [ep(hours=i + 2) for i in range(len(rows) - 2, -1, -1)], "the newest finished ones stay")

    def test_sorted_by_start_and_capped_at_the_newest(self):
        recs = [record(attempt(i + 2)) for i in range(5)]
        rows = self.servers(recs[::-1] + [record(attempt(1, end_ago=0.5))])
        self.assertEqual([r[5] for r in rows], sorted(r[5] for r in rows))
        with mock.patch.object(c, "TIMELINE_MAX", 3):
            kept = self.servers(recs)
        self.assertEqual([r[5] for r in kept], [ep(hours=4), ep(hours=3), ep(hours=2)])

    def test_in_the_document_and_json_safe(self):
        doc = c.build(FakeAPI([live_run(), live_run("Provisioning", node=None)]), FakeRepoWith([record(attempt(5))]), {}, NOW)
        self.assertEqual(set(doc["timeline"]), {"days", "servers"})
        self.assertEqual(len(doc["timeline"]["servers"]), 3)
        self.assertEqual(doc["schema"], 1)
        for secret in ("bench-1", "ab12"):
            self.assertNotIn(secret, c.encode(doc))

    def test_full_timeline_fits_the_size_cap(self):
        rows = [["upcloud", "us-nyc1", "us-nyc1-a", "DEV-16xCPU-64GB-A100", "on-demand", 1_900_000_000 + i, 1_900_000_100 + i,
                 1_900_005_000 + i, "SpotInterrupted"] for i in range(c.TIMELINE_MAX)]
        self.assertLess(len(c.encode({"schema": 1, "timeline": {"days": 7, "servers": rows}})), c.MAX_OUTPUT_BYTES - 100_000)


class TimelineWorstCase(unittest.TestCase):
    def test_full_timeline_of_maximum_length_values_fits(self):
        vendor, sku, region, zone = "v" * 32, "s" * 64, "R" * 40, "Z" * 40
        recs = [record(attempt(1 + 160 * i / c.TIMELINE_MAX, region=region, zone=zone, end_ago=0.5 + 160 * i / c.TIMELINE_MAX),
                       vendor=vendor, sku=sku) for i in range(c.TIMELINE_MAX)]
        ice = {"outcome": "InsufficientCapacity", "capacity_type": "spot"}
        provisioning_runs = [record(attempt(48 * i + 5, launch_attempts_tried=50, launch_attempts=[ice] * 50, capacity_wait_s=99999),
                                    vendor=v, sku=f"type{i}") for v in c.VENDORS for i in range(40)]
        live = [live_run() for _ in range(300)]
        doc = c.build(FakeAPI(live), FakeRepoWith(recs + provisioning_runs), {}, NOW)
        body = c.encode(doc)  # does not raise
        servers = doc["timeline"]["servers"]
        self.assertLess(len(servers), c.TIMELINE_MAX + 300)
        self.assertEqual(sum(1 for r in servers if r[8] == "running"), 300, "live servers stay")
        self.assertLess(len(body), c.MAX_OUTPUT_BYTES)


class TimelineRoom(unittest.TestCase):
    def test_many_active_runs_leave_the_timeline_less_room_and_never_fail_encode(self):
        recs = [record(attempt(1 + i / 100)) for i in range(2000)]
        live = [live_run(tasks=[{"name": f"task_{k}", "attempt": 1, "start": ago(minutes=5)} for k in range(40)])
                for _ in range(550)]
        doc = c.build(FakeAPI(live), FakeRepoWith(recs), {}, NOW)
        body = c.encode(doc)  # does not raise
        self.assertLess(len(body), c.MAX_OUTPUT_BYTES)
        servers = doc["timeline"]["servers"]
        self.assertLess(len(servers), 2000 + 550)

    def test_live_rows_go_last_when_nothing_else_is_left(self):
        rows = [["aws", "eu-central-1", None, "m5.large", "spot", 1_900_000_000 + i, None, None if i % 2 else 1_900_000_900 + i,
                 "running" if i % 2 else "Completed"] for i in range(10)]
        self.assertEqual(c.fit_budget(rows, 10_000), rows)
        kept = c.fit_budget(rows, 300)
        self.assertLess(len(kept), 10)
        self.assertEqual(c.fit_budget(rows, 0), [])
        only_live = [r for r in rows if r[7] is None]
        self.assertEqual(c.fit_budget(only_live, 180), only_live[:2], "the newest live rows go first")


class FakeRepoWith(FakeRepo):
    def __init__(self, records, benchmarked=None):
        self.records = records
        self.benchmarked = benchmarked or {}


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
        put("data/aws/m5.large/runs/r5.json", "[" * 60000 + "]" * 60000)  # under the size cap, deeper than the parser allows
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
