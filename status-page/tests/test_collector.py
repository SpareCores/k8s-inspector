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


class Reliability(unittest.TestCase):
    def rel(self, *runs, vendor="aws"):
        return c.reliability([r for r in runs if r], vendor, NOW)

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

    def test_poisoned_attempt_fields(self):
        a = attempt(5, capacity="<b>", outcome="x" * 100, region="<script>", capacity_wait_s="9", launch_attempts_tried=True,
                    launch_attempts="junk")
        clean = record(a)["attempts"][0]
        self.assertEqual((clean["capacity"], clean["outcome"], clean["node"], clean["waitS"], clean["tries"]),
                         (None, None, False, None, None))

    def test_only_allowlisted_keys_and_json_safe(self):
        doc = c.build(FakeAPI([]), FakeRepoWith([record(attempt(5))]), {}, NOW)
        self.assertEqual(set(doc["reliability"][0]), {
            "vendor", "startSpot", "startOnDemand", "spotWait", "spotTypes", "spotTypesWithoutSpot", "spotAttempts",
            "spotInterrupted", "spotCompleted", "spotNodeHours", "launches", "launchesNoCapacity"})
        self.assertEqual([v["vendor"] for v in doc["reliability"]], c.VENDORS)
        self.assertEqual(set(doc["recent"][0]), {"vendor", "sku", "phase", "endedAt", "minutes", "tasks", "capacity",
                                                 "spotReclaims"})
        c.encode(doc)

    def test_worst_case_document_fits(self):
        ice = {"outcome": "InsufficientCapacity", "capacity_type": "spot"}
        runs = [record(attempt(48 * i + 5, launch_attempts_tried=50, launch_attempts=[ice] * 50, capacity_wait_s=99999),
                       vendor=v, sku=f"type{i}")
                for v in c.VENDORS for i in range(c.WAVE_LIMIT + 5)]
        doc = c.build(FakeAPI([run() for _ in range(300)]), FakeRepoWith(runs), {}, NOW)
        self.assertEqual(len(doc["waves"]), c.WAVE_LIMIT)
        self.assertEqual(len(doc["reliability"]), len(c.VENDORS))
        self.assertLess(len(c.encode(doc)), c.MAX_OUTPUT_BYTES)


class FakeRepoWith(FakeRepo):
    def __init__(self, records, benchmarked=None):
        self.records = records
        self.benchmarked = benchmarked or {}


def run_at(start_h, end_h, **kw):
    """A finished run from `start_h` to `end_h` hours ago."""
    return record(attempt(start_h, end_ago=end_h, **kw))


class Waves(unittest.TestCase):
    def test_no_runs_no_waves(self):
        self.assertEqual(c.waves([], {}, [], NOW), [])

    def test_split_at_the_24_hour_gap(self):
        # run A ends 100 h ago; B starts 77 h ago (23 h later): same wave; C starts 40 h ago (37 h after B ended): new wave
        a, b, cc = run_at(110, 100), run_at(77, 70), run_at(40, 30)
        out = c.waves([a, b, cc], {}, [], NOW)
        self.assertEqual(len(out), 2)
        self.assertEqual((out[0]["start"], out[0]["end"]), (c.iso_minute(cc["startedAt"]), c.iso_minute(cc["endedAt"])))  # newest first
        self.assertEqual((out[1]["runsDone"], out[0]["runsDone"]), (2, 1))

    def test_exactly_24_hours_does_not_split(self):
        self.assertEqual(len(c.waves([run_at(110, 100), run_at(76, 70)], {}, [], NOW)), 1)

    def test_a_long_run_keeps_the_wave_open(self):
        # the long run spans 160..10 h ago, so the 60 h hole between the two short runs is no gap
        out = c.waves([run_at(200, 190), run_at(120, 110), run_at(160, 10)], {}, [], NOW)
        self.assertEqual(len(out), 2)  # 200..190 ended 30 h before the long run starts
        self.assertEqual(out[0]["runsDone"], 2)

    def test_a_run_longer_than_7_days_is_skipped(self):
        bad = run_at(24 * 20, 1)
        out = c.waves([run_at(30, 28), bad, run_at(100, 98)], {}, [], NOW)
        self.assertEqual([w["runsDone"] for w in out], [1, 1])

    def test_counts_per_wave(self):
        spot_done = run_at(30, 28)
        spot_failed = record(attempt(29, outcome="SpotInterrupted", end_ago=28.5), phase="Failed")
        on_demand = run_at(29, 27, capacity="on-demand")
        no_spot = record(attempt(29, capacity=None, outcome="SpotUnavailable", region=None, end_ago=28.9), phase="Failed")
        cancelled = record(attempt(29, capacity=None, outcome="Cancelled", end_ago=28.8, region=None), phase="Cancelled")
        out = c.waves([spot_done, spot_failed, on_demand, no_spot, cancelled], {}, [], NOW)[0]
        self.assertEqual((out["runsDone"], out["runsFailed"]), (2, 1), "spot-unavailable and cancelled runs are no failures")
        self.assertEqual((out["spotRuns"], out["capacityKnown"]), (2, 3))  # the two without a node have no capacity
        self.assertEqual(out["spotReclaims"], 1)

    def test_new_types_by_first_result(self):
        runs = [run_at(60, 58), run_at(8, 6)]
        first = {"aws": {"in-first": NOW - dt.timedelta(hours=59), "in-second": NOW - dt.timedelta(hours=7),
                         "between": NOW - dt.timedelta(hours=30)},
                 "gcp": {"also-second": NOW - dt.timedelta(hours=6.5)}}
        out = c.waves(runs, first, [], NOW)
        self.assertEqual([w["newTypes"] for w in out], [2, 1])  # newest first

    def test_ongoing(self):
        self.assertTrue(c.waves([run_at(5, 3)], {}, [], NOW)[0]["ongoing"], "ended less than 24 h ago")
        old = run_at(100, 90)
        self.assertFalse(c.waves([old], {}, [], NOW)[0]["ongoing"])
        out = c.waves([old, run_at(5, 3)], {}, [], NOW)
        self.assertEqual([w["ongoing"] for w in out], [True, False], "only the latest wave can be ongoing")

    def test_active_run_continues_a_wave_only_within_24_hours_of_its_end(self):
        old = run_at(100, 90)  # ended 90 h ago
        started_just_after = [NOW - dt.timedelta(hours=80)]  # 10 h after the wave's end
        started_much_later = [NOW - dt.timedelta(hours=1)]  # 89 h after: a wave of its own, not in the records yet
        self.assertTrue(c.waves([old], {}, started_just_after, NOW)[0]["ongoing"])
        self.assertFalse(c.waves([old], {}, started_much_later, NOW)[0]["ongoing"])

    def test_list_is_capped_newest_first(self):
        runs = [run_at(48 * i + 2, 48 * i + 1) for i in range(c.WAVE_LIMIT + 5)]
        out = c.waves(runs, {}, [], NOW)
        self.assertEqual(len(out), c.WAVE_LIMIT)
        self.assertGreater(out[0]["start"], out[-1]["start"])

    def test_run_without_start_counts_at_its_end(self):
        r = record({"end": ago(hours=5), "outcome": "Completed", "capacity_type": "spot"})
        out = c.waves([r], {}, [], NOW)
        self.assertEqual(out[0]["start"], out[0]["end"])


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
