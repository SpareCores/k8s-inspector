"""Benchmark status collector.

Reads BenchmarkRuns and SCarpenter's offered-type listings from the Kubernetes API, and the published run records
from the public sc-inspector-data repo, and uploads one sanitized JSON document for the public status page to S3.

Every output field is copied on an allowlist basis and checked against a strict pattern or enum; a value that does
not match is dropped and a malformed run is skipped. Nothing from the input is passed through unchecked.
"""

import argparse
import base64
import datetime as dt
import gzip
import hashlib
import hmac
import json
import os
import re
import shutil
import ssl
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from xml.etree import ElementTree

SCHEMA_VERSION = 1
RESULTS_REPO = "https://github.com/SpareCores/sc-inspector-data"
KEEPER_VENDORS = os.environ.get("KEEPER_BASE", "https://keeper.sparecores.net") + "/table/vendor"
RUN_LIST = "/apis/inspector.sparecores.com/v1alpha1/namespaces/inspector/benchmarkruns"
OFFERED_CM = "/api/v1/namespaces/scarpenter-system/configmaps/scarpenter-offered-bench-{vendor}"
SA_DIR = "/var/run/secrets/kubernetes.io/serviceaccount"
# Deployment config, the same list as the RBAC resourceNames of the offered ConfigMaps (no `list` on ConfigMaps).
VENDORS = os.environ.get("VENDORS", "alicloud aws azure gcp hcloud oci ovh upcloud vultr").split()

VENDOR_RE = re.compile(r"^[a-z][a-z0-9-]{1,31}$")
SKU_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
REGION_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9-]{1,39}$")  # OVH has uppercase regions, such as GRA11
ZONE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,39}$")  # Azure zones are single digits
RUN_ID_RE = re.compile(r"^r[0-9a-z-]{1,40}$")  # only to match a live run to its record; never published
TASK_RE = re.compile(r"^[a-z0-9_]{1,40}$")
NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9 ()-]{0,39}$")
# Keeper's vendor logo: only a Spare Cores SVG, as the page's CSP allows.
LOGO_RE = re.compile(r"^https://sparecores\.com/assets/images/vendors/[a-z0-9-]{1,40}\.svg\Z")  # \Z, not $: no trailing newline
PROGRESS_RE = re.compile(r"^(\d{1,3})/(\d{1,3})$")
RECORD_PATH_RE = re.compile(r"^data/([a-z][a-z0-9-]{1,31})/([A-Za-z0-9][A-Za-z0-9._-]{0,63})/runs/r[0-9a-z-]{1,40}\.json$")
ACTIVE_PHASES = ("Pending", "Provisioning", "Running", "Releasing", "Publishing")
FINAL_PHASES = ("Done", "Failed", "Cancelled")
LIVE_PHASES = ("Provisioning", "Running", "Releasing", "Publishing")  # phases of a run that may hold a server
CAPACITY = ("spot", "on-demand")
OUTCOMES = ("Completed", "SpotInterrupted", "NodeLost", "ProvisioningFailed", "LaunchFailed", "SpotUnavailable",
            "SpotRejected", "Cancelled", "HarnessError")
# The state of a server on the timeline: how its attempt ended, or where a live one stands.
TIMELINE_STATES = (*OUTCOMES, "running", "waiting", "starting")
NOT_LAUNCHED = ("waiting", "starting")  # a run asking for a server: no region, zone or capacity yet
# SCarpenter's launch error classes that mean "the cloud has no capacity" (runner.py: CAPACITY_CLASSES).
CAPACITY_ERRORS = ("InsufficientCapacity", "ZoneUnusable")
# The classes SCarpenter names in a NodeClaim's launch failure message (launch.py: CLASS_REASONS), and the prefix of its
# "every candidate failed" message (launch.ICE_PREFIX).
LAUNCH_CLASS_RE = re.compile(r"\b(InsufficientCapacity|ZoneUnusable|QuotaExceeded|DailyLimit|Retryable|Unsupported|"
                             r"InvalidOffering|Fatal) \([^)]*\): ")
ICE_PREFIX = "insufficient capacity,"
RECENT_LIMIT = 25
NEW_LIMIT = 50
DAYS = 14
PROVISIONING_DAYS = 30
TIMELINE_DAYS = 7
TIMELINE_MAX = 5000  # finished servers; the newest are kept
TIMELINE_MARGIN_BYTES = 1000  # for the field name and the framing around the rows
TIMELINE_MAX_BYTES = 700_000  # of JSON; build() gives it less when the rest of the document leaves less room
MAX_ATTEMPTS = 50  # attempts read from one record
MAX_SECONDS = 90 * 86400
EPOCH = dt.datetime(2020, 1, 1, tzinfo=dt.timezone.utc)

MAX_RECORD_BYTES = 256 * 1024
MAX_RECORDS = 100_000  # 852 today; the scratch volume's size limit is the hard byte cap of the object store
MAX_META_BYTES = 64 * 1024
MAX_METAS = 500_000  # task result files, about 84k today
MAX_RESPONSE_BYTES = 32 * 1024 * 1024
MAX_OUTPUT_BYTES = 1024 * 1024  # the timeline can hold 5000 servers
RECLONE_AFTER = dt.timedelta(days=1)
# Past this age of the last successful results refresh nothing is uploaded, so the page's stale warning (which keys on
# generatedAt) fires instead of showing frozen results as current.
MAX_RESULTS_AGE = dt.timedelta(hours=1)

# The repo is data, never code: a bare clone with no working tree, hooks off, HTTPS only, no system or user config,
# objects checked on fetch.
GIT = ["git", "-c", "core.hooksPath=/dev/null", "-c", "protocol.allow=never", "-c", "protocol.https.allow=always",
       "-c", "core.fsmonitor=false", "-c", "transfer.fsckObjects=true"]
GIT_ENV = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "TMPDIR": os.environ.get("TMPDIR", "/tmp"),
           "HOME": "/nonexistent", "GIT_CONFIG_NOSYSTEM": "1", "GIT_TERMINAL_PROMPT": "0",
           "GIT_NO_LAZY_FETCH": "1"}  # a missing blob is skipped, never fetched one by one


def log(msg):
    print(msg, file=sys.stderr, flush=True)


def require_env(name):
    """A required environment variable; when it is missing, the log names it (never a value)."""
    try:
        return os.environ[name]
    except KeyError:
        log(f"missing environment variable: {name}")
        raise


# ---------- validators ----------

def match(pattern, value):
    return value if isinstance(value, str) and pattern.match(value) else None


def one_of(allowed, value):
    return value if isinstance(value, str) and value in allowed else None


def small_int(value, limit=10_000):
    return value if isinstance(value, int) and not isinstance(value, bool) and 0 <= value <= limit else None


def seconds(value):
    """A duration in seconds (a number from 0 to MAX_SECONDS), rounded; else None."""
    ok = isinstance(value, (int, float)) and not isinstance(value, bool) and 0 <= value <= MAX_SECONDS
    return round(value) if ok else None


def as_dict(value):
    return value if isinstance(value, dict) else {}


def as_dicts(value):
    return [x for x in value if isinstance(x, dict)] if isinstance(value, list) else []


def parse_time(value):
    """An ISO time between 2020 and one day from now, else None."""
    if not isinstance(value, str) or len(value) > 40:
        return None
    try:
        t = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
        t = t if t.tzinfo else t.replace(tzinfo=dt.timezone.utc)
        t = t.astimezone(dt.timezone.utc)
    except (ValueError, OverflowError):
        return None
    return t if EPOCH <= t <= dt.datetime.now(dt.timezone.utc) + dt.timedelta(days=1) else None


def iso_minute(t):
    """Timestamps are published to the minute only."""
    return t.replace(second=0, microsecond=0).strftime("%Y-%m-%dT%H:%MZ") if t else None


# ---------- Kubernetes ----------

class KubeAPI:
    """The pod's projected ServiceAccount token against the in-cluster API server: LIST runs and GET the offered
    ConfigMaps. Nothing else; the collector never writes to the cluster."""

    def __init__(self):
        host = require_env("KUBERNETES_SERVICE_HOST")
        port = os.environ.get("KUBERNETES_SERVICE_PORT", "443")
        self.base = f"https://{host}:{port}"
        self.ctx = ssl.create_default_context(cafile=f"{SA_DIR}/ca.crt")

    def get(self, path):
        with open(f"{SA_DIR}/token") as f:  # re-read: projected tokens rotate
            headers = {"Authorization": f"Bearer {f.read().strip()}"}
        req = urllib.request.Request(self.base + path, headers=headers)
        with urllib.request.urlopen(req, context=self.ctx, timeout=30) as resp:
            return json.loads(resp.read(MAX_RESPONSE_BYTES))


class S3Object:
    """Uploads one object with the pod's IAM role. The role comes from the cluster's OIDC provider: the projected token
    in AWS_WEB_IDENTITY_TOKEN_FILE is exchanged for short-lived keys (AssumeRoleWithWebIdentity, an unsigned call), and
    the PUT is signed with SigV4. The role may only put this one key, so no stored credential exists anywhere."""

    def __init__(self, url, region):
        host = urllib.parse.urlsplit(url).hostname or ""
        if not url.startswith("https://") or not host.endswith(".amazonaws.com"):
            raise ValueError("the S3 URL must be https://<bucket>.s3.<region>.amazonaws.com/<key>")
        self.url, self.region = url, region  # e.g. https://<bucket>.s3.<region>.amazonaws.com/data/status.json
        self.keys, self.expires = None, dt.datetime.min.replace(tzinfo=dt.timezone.utc)

    def _credentials(self, now):
        if self.keys and now < self.expires - dt.timedelta(minutes=5):
            return self.keys
        with open(require_env("AWS_WEB_IDENTITY_TOKEN_FILE")) as f:
            token = f.read().strip()
        query = urllib.parse.urlencode({"Action": "AssumeRoleWithWebIdentity", "Version": "2011-06-15",
                                        "RoleArn": require_env("AWS_ROLE_ARN"), "RoleSessionName": "benchmark-status",
                                        "DurationSeconds": "3600", "WebIdentityToken": token})
        req = urllib.request.Request(f"https://sts.{self.region}.amazonaws.com/", data=query.encode(), method="POST")
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                tree = ElementTree.fromstring(resp.read(64 * 1024))
        except urllib.error.HTTPError as e:
            log(f"sts: HTTP {e.code}")  # the status only; the body is never logged
            raise
        ns = "{https://sts.amazonaws.com/doc/2011-06-15/}"
        creds = tree.find(f"{ns}AssumeRoleWithWebIdentityResult/{ns}Credentials")
        self.keys = {k: creds.find(ns + k).text for k in ("AccessKeyId", "SecretAccessKey", "SessionToken")}
        self.expires = parse_time(creds.find(ns + "Expiration").text) or now
        return self.keys

    def put(self, body, cache_control, keys=None):
        now = dt.datetime.now(dt.timezone.utc)  # fresh: a slow git refresh must not age the signature or the keys
        keys = keys or self._credentials(now)
        data = body.encode()
        url = urllib.parse.urlsplit(self.url)
        stamp, day = now.strftime("%Y%m%dT%H%M%SZ"), now.strftime("%Y%m%d")
        headers = {"cache-control": cache_control, "content-type": "application/json", "host": url.netloc,
                   "x-amz-content-sha256": hashlib.sha256(data).hexdigest(), "x-amz-date": stamp}
        if keys.get("SessionToken"):
            headers["x-amz-security-token"] = keys["SessionToken"]
        names = sorted(headers)
        canonical = "\n".join(["PUT", urllib.parse.quote(url.path), "", *(f"{h}:{headers[h]}" for h in names), "",
                               ";".join(names), headers["x-amz-content-sha256"]])
        scope = f"{day}/{self.region}/s3/aws4_request"
        to_sign = f"AWS4-HMAC-SHA256\n{stamp}\n{scope}\n{hashlib.sha256(canonical.encode()).hexdigest()}"
        key = ("AWS4" + keys["SecretAccessKey"]).encode()
        for part in (day, self.region, "s3", "aws4_request"):
            key = hmac.new(key, part.encode(), hashlib.sha256).digest()
        signature = hmac.new(key, to_sign.encode(), hashlib.sha256).hexdigest()
        headers["authorization"] = (f"AWS4-HMAC-SHA256 Credential={keys['AccessKeyId']}/{scope}, "
                                    f"SignedHeaders={';'.join(names)}, Signature={signature}")
        del headers["host"]  # urllib sets it from the URL
        req = urllib.request.Request(self.url, data=data, method="PUT", headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                resp.read(1024)
        except urllib.error.HTTPError as e:
            log(f"s3 put: HTTP {e.code}")
            if e.code in (400, 403):
                self.keys = None  # expired or revoked keys: ask STS again next time
            raise


class DumpDir:
    """Local preview: the same objects, read from `kubectl get -o json` dumps."""

    def __init__(self, path):
        self.path = path

    def get(self, path):
        if path == RUN_LIST:
            with open(os.path.join(self.path, "br.json")) as f:
                return json.load(f)
        vendor = path.rsplit("-", 1)[1]
        with open(os.path.join(self.path, f"offered-{vendor}.json"), "rb") as f:
            data = base64.b64encode(gzip.compress(f.read())).decode()
        return {"binaryData": {"types.json.gz": data}}


def offered_types(api):
    """vendor -> the SKUs SCarpenter offers on the bench class (available ones). A missing or unreadable listing
    leaves the vendor out, so the page shows no coverage for it."""
    out = {}
    for vendor in VENDORS:
        try:
            cm = api.get(OFFERED_CM.format(vendor=vendor))
            raw = base64.b64decode(as_dict(cm.get("binaryData")).get("types.json.gz", ""))
            types = as_dict(json.loads(gzip.decompress(raw)).get("types"))
        except Exception as e:
            log(f"offered {vendor}: {type(e).__name__}")
            continue
        out[vendor] = {sku for key, entry in types.items()
                       if isinstance(key, str) and key.startswith(vendor + ".")
                       if (sku := match(SKU_RE, key[len(vendor) + 1:]))
                       if as_dict(entry).get("available") is True}
    return out


# ---------- published results ----------

class ResultsRepo:
    """A blobless, shallow clone of the public results repo, with no working tree. `ls-tree` lists the paths; only the
    blobs of run records and task results (meta.json), selected by exact, validated path, are fetched by object id and
    read straight from the object store with `cat-file`. Nothing from the repo is ever written out as a file."""

    def __init__(self, workdir):
        self.dir = os.path.join(workdir, "sc-inspector-data")
        self.cloned_at = None
        self.fetched = set()  # blob ids already in the object store
        self.records = []
        self.benchmarked = {}  # vendor -> {sku: time of the earliest successful task result}
        self.commit_time = None
        self.refreshed_at = None  # when the last refresh succeeded

    def git(self, *args, stdin=None, text=True):
        return subprocess.run([*GIT, "-C", self.dir, *args], check=True, capture_output=True, text=text,
                              timeout=300, env=GIT_ENV, input=stdin).stdout

    def refresh(self, now):
        if self.cloned_at and now - self.cloned_at > RECLONE_AFTER:
            shutil.rmtree(self.dir, ignore_errors=True)  # shallow fetches pile up tree objects; start over once a day
            self.cloned_at, self.fetched = None, set()  # so a failed clone below is retried from scratch
        if not os.path.isdir(self.dir):
            subprocess.run([*GIT, "clone", "-q", "--bare", "--depth", "1", "--filter=blob:none", RESULTS_REPO,
                            self.dir], check=True, capture_output=True, timeout=300, env=GIT_ENV)
            self.cloned_at, self.fetched = now, set()
        self.git("fetch", "-q", "--depth", "1", "origin", "HEAD")

        # No `-l`: sizes would make git fetch every blob of a blobless clone. Sizes are capped on read instead.
        metas, records = {}, {}  # blob id -> path
        for line in self.git("ls-tree", "-r", "FETCH_HEAD", "data").splitlines():
            info, _, path = line.partition("\t")
            mode, kind, oid = (info.split(" ") + ["", "", ""])[:3]
            if mode != "100644" or kind != "blob" or not re.fullmatch(r"[0-9a-f]{40}", oid):
                continue  # regular files only: no symlinks, submodules or executables
            parts = path.split("/")  # data/<vendor>/<sku>/<N>/<task>/meta.json
            if (len(parts) == 6 and parts[3].isdigit() and len(parts[3]) <= 3 and parts[5] == "meta.json"
                    and match(VENDOR_RE, parts[1]) and match(SKU_RE, parts[2]) and match(TASK_RE, parts[4])):
                metas[oid] = path
            elif RECORD_PATH_RE.match(path):
                records[oid] = path
        if len(records) > MAX_RECORDS or len(metas) > MAX_METAS:
            raise ValueError("too many files")

        # Fetch the selected blobs we don't have yet, by id: about 35 MB on the first run, a few KB after that.
        missing = [oid for oid in [*records, *metas] if oid not in self.fetched]
        if missing:
            self.git("-c", "fetch.negotiationAlgorithm=noop", "fetch", "-q", "--no-tags", "--no-write-fetch-head",
                     "--recurse-submodules=no", "--filter=blob:none", "--stdin", "origin", stdin="\n".join(missing) + "\n")
            self.fetched.update(missing)
        self.commit_time = parse_time(self.git("log", "-1", "--format=%cI", "FETCH_HEAD").strip())

        self.records = []
        for oid, rec in self.read_blobs(records, MAX_RECORD_BYTES):
            try:
                if c := clean_record(rec):
                    self.records.append(c)
            except Exception as e:  # one bad record never stops the page
                log(f"record skipped: {type(e).__name__}")

        # A type counts as benchmarked only with a successful task result. Variant folders also hold failed ones.
        benchmarked = {}
        for oid, meta in self.read_blobs(metas, MAX_META_BYTES):
            meta = as_dict(meta)
            ended = parse_time(meta.get("end"))
            if meta.get("exit_code") == 0 and ended:
                _, vendor, sku, *_ = metas[oid].split("/")
                skus = benchmarked.setdefault(vendor, {})
                skus[sku] = min(skus.get(sku, ended), ended)
        self.benchmarked = benchmarked
        self.refreshed_at = now

    def read_blobs(self, oids, limit):
        """(id, parsed JSON) for each blob of at most `limit` bytes that parses; anything else is skipped."""
        out = self.git("cat-file", "--batch", stdin="".join(f"{o}\n" for o in oids).encode(), text=False)
        pos = 0
        while pos < len(out):
            end = out.index(b"\n", pos)
            header = out[pos:end].split(b" ")
            pos = end + 1
            if len(header) != 3:
                continue  # "<id> missing"
            oid, size = header[0].decode(), int(header[2])
            blob, pos = out[pos:pos + size], pos + size + 1
            if size > limit:
                continue
            try:
                yield oid, json.loads(blob)
            except (ValueError, RecursionError):  # RecursionError: JSON nested deeper than the parser allows
                log("file skipped: ValueError")


def vendor_info():
    """vendor -> {name, logo} from Keeper's public vendor table; the page falls back to the vendor id and no image.
    A row needs a valid name; the logo is None unless it is a Spare Cores SVG URL."""
    try:
        with urllib.request.urlopen(KEEPER_VENDORS, timeout=30) as resp:
            rows = json.loads(resp.read(1024 * 1024))
    except Exception as e:
        log(f"keeper vendors: {type(e).__name__}")
        return {}
    return {v: {"name": n, "logo": match(LOGO_RE, r.get("logo"))}
            for r in as_dicts(rows) if (v := match(VENDOR_RE, r.get("vendor_id"))) and (n := match(NAME_RE, r.get("name")))}


# ---------- sanitizers ----------

def task_state(task):
    state = task.get("state")
    if state == "Done":
        return "done" if task.get("exitCode") == 0 else "failed"
    return "running" if state == "Running" else "pending"


def is_capacity_refusal(message):
    """A launch failure message that means the cloud had no capacity: the same decision as `launch.reason_of_class`
    giving ICE. The message's first class is InsufficientCapacity or ZoneUnusable; the "insufficient capacity," summary
    counts unless that class is QuotaExceeded. Only the decision leaves this function, never the message."""
    if not isinstance(message, str):
        return False
    found = LAUNCH_CLASS_RE.search(message)
    cls = found.group(1) if found else None
    if message.startswith(ICE_PREFIX):
        return cls != "QuotaExceeded"
    return cls in CAPACITY_ERRORS


def waiting_for_capacity(status):
    """(waiting, offerings refused, time of the last refusal) of a run in Provisioning. Waiting: the latest launch failure
    of the current attempt (`status.launchFailures`, newest by time) is a capacity refusal and no node has launched
    since: no `Launched` NodeClaim in `uninitializedClaims` and no `launched` outcome in the attempt's `launchEvents`
    is newer. A refusal for another reason (quota, rejection) or an older one, or none, is not waiting. The count is the
    capacity-refused offerings in the attempt's launch events, None when they are missing."""
    failures = [(t, f) for f in as_dicts(status.get("launchFailures")) if (t := parse_time(f.get("time")))]
    if not failures:
        return False, None, None
    last, failure = max(failures, key=lambda x: x[0])
    attempts = as_dicts(status.get("attempts"))
    events = as_dicts(attempts[-1].get("launchEvents")) if attempts else []
    launched = [parse_time(c.get("launched")) for c in as_dicts(status.get("uninitializedClaims"))]
    launched += [parse_time(e.get("time")) for e in events if isinstance(e.get("launched"), dict)]
    if not is_capacity_refusal(failure.get("message")) or any(t and t > last for t in launched):
        return False, None, None
    refused = sum(1 for e in events for x in as_dicts(e.get("failed")) if x.get("outcome") in CAPACITY_ERRORS)
    return True, small_int(refused, 10_000) if events else None, iso_minute(last)


def clean_active(run):
    """A running or queued server run from a BenchmarkRun, or None."""
    spec, status = as_dict(run.get("spec")), as_dict(run.get("status"))
    vendor, sku = match(VENDOR_RE, spec.get("vendor")), match(SKU_RE, spec.get("sku"))
    phase = one_of(ACTIVE_PHASES, status.get("phase") or "Pending")
    if not (vendor and sku and phase) or spec.get("database"):
        return None  # DBaaS runs are out of scope everywhere on this page
    tasks = [{"name": name, "state": task_state(t)} for t in as_dicts(status.get("tasks"))
             if (name := match(TASK_RE, t.get("name")))]
    done = total = None
    progress = status.get("progress")
    if m := PROGRESS_RE.match(progress) if isinstance(progress, str) else None:
        done, total = int(m.group(1)), int(m.group(2))
    attempts = as_dicts(status.get("attempts"))
    waiting, refused, refused_at = waiting_for_capacity(status) if phase == "Provisioning" else (False, None, None)
    return {
        "vendor": vendor,
        "sku": sku,
        "phase": phase,
        "waitingForCapacity": waiting,
        "offeringsRefused": refused,
        "lastRefusedAt": refused_at,
        "capacity": one_of(CAPACITY, status.get("capacityType")),
        "region": match(REGION_RE, status.get("region")),
        "attempt": small_int(status.get("attempt"), 100),
        "done": done,
        "total": total,
        "tasks": tasks[:40],
        "queuedAt": iso_minute(parse_time(as_dict(run.get("metadata")).get("creationTimestamp"))),
        "startedAt": iso_minute(parse_time(attempts[0].get("start"))) if attempts else None,
    }


def clean_attempt(a):
    """The fields of one attempt of a run record that the provisioning numbers need. The times stay datetimes."""
    candidates = as_dicts(a.get("launch_attempts"))[:MAX_ATTEMPTS]
    region = match(REGION_RE, a.get("region"))
    return {
        "capacity": one_of(CAPACITY, a.get("capacity_type")),
        "outcome": one_of(OUTCOMES, a.get("outcome")),
        "node": region is not None,  # only an attempt that got a node has a region
        "region": region,
        "zone": match(ZONE_RE, a.get("zone")),
        "apiStart": parse_time(a.get("api_start")),
        "apiEnd": parse_time(a.get("api_end")),
        "machineStart": parse_time(a.get("machine_start")),
        "ready": parse_time(a.get("node_ready")),
        "end": parse_time(a.get("end")),
        "waitS": seconds(a.get("capacity_wait_s")),
        "tries": small_int(a.get("launch_attempts_tried"), 1000),
        # a launch (one NodeClaim's Create) that hit at least one candidate refused for capacity
        "capacityHit": any(x.get("outcome") in CAPACITY_ERRORS for x in candidates),
        "spotCapacityFailed": any(x.get("capacity_type") == "spot" and x.get("outcome") in CAPACITY_ERRORS
                                  for x in candidates),
    }


def clean_attempts(attempts):
    """The cleaned attempts of a run. `firstNode` marks the attempt that got the run's first node: a later one that
    got a node again after an interruption waited for a replacement, not for the run's first server."""
    out, had_node = [], False
    for a in attempts:
        clean = clean_attempt(a)
        clean["firstNode"] = clean["node"] and not had_node
        had_node = had_node or clean["node"]
        out.append(clean)
    return out


def clean_record(rec):
    """A finished server run from a published run record, or None."""
    rec = as_dict(rec)
    vendor, sku = match(VENDOR_RE, rec.get("vendor")), match(SKU_RE, rec.get("sku"))
    phase = one_of(FINAL_PHASES, rec.get("phase"))
    attempts = as_dicts(rec.get("attempts"))
    if not (vendor and sku and phase and attempts) or rec.get("database"):
        return None
    ended = parse_time(attempts[-1].get("end"))
    started = parse_time(attempts[0].get("api_start")) or parse_time(attempts[0].get("first_try_at"))
    if not ended:
        return None
    plan = rec.get("plan") if isinstance(rec.get("plan"), list) else []
    return {
        "vendor": vendor,
        "sku": sku,
        "runId": match(RUN_ID_RE, rec.get("run_id")),
        "phase": phase,
        "endedAt": ended,
        "minutes": round((ended - started).total_seconds() / 60) if started and ended >= started else None,
        "tasks": sum(1 for t in plan if match(TASK_RE, t)),
        "capacity": one_of(CAPACITY, attempts[-1].get("capacity_type")),
        "spotReclaims": sum(1 for a in attempts if a.get("outcome") == "SpotInterrupted"),
        "attempts": clean_attempts(attempts[:MAX_ATTEMPTS]),
    }


# ---------- server provisioning ----------

def percentile(values, p):
    """Nearest-rank percentile of a list of numbers (p in 1..100), rounded; None for an empty list."""
    if not values:
        return None
    ranked = sorted(values)
    return round(ranked[max(0, -(-len(ranked) * p // 100) - 1)])


def start_times(attempts):
    """Time to start a server, in seconds, of attempts that got a node: api_start to node_ready (total) whenever those
    two are in order, and its parts: cloud API (api_start to api_end), boot (api_end to machine_start) and cluster join
    (machine_start to node_ready). A cloud whose create call blocks until the machine boots reports machine_start before
    api_end: its boot is 0 and the join counts from api_end. A part that is still negative or lacks a timestamp is
    left out."""
    total, api, boot, join = [], [], [], []
    for a in attempts:
        start, launched, booted, ready = a["apiStart"], a["apiEnd"], a["machineStart"], a["ready"]
        if not (start and ready and ready >= start):
            continue
        total.append((ready - start).total_seconds())
        if launched and launched >= start:
            api.append((launched - start).total_seconds())
        if launched and booted:
            boot.append(max((booted - launched).total_seconds(), 0))
            if ready >= max(launched, booted):
                join.append((ready - max(launched, booted)).total_seconds())
    return {"n": len(total), "medianS": percentile(total, 50), "p90S": percentile(total, 90),
            "apiS": percentile(api, 50), "bootS": percentile(boot, 50), "joinS": percentile(join, 50)}


def provisioning(records, vendor, now):
    """The vendor's last PROVISIONING_DAYS: how fast and how readily it gave us servers. Attempts count by
    their end, runs by the end of their last attempt. Every statistic comes with its sample size; the page decides
    what is large enough to show."""
    since = now - dt.timedelta(days=PROVISIONING_DAYS)
    runs = [r for r in records if r["vendor"] == vendor and r["endedAt"] >= since]
    pairs = [(r["sku"], a) for r in runs for a in r["attempts"] if a["end"] and a["end"] >= since]
    attempts = [a for _, a in pairs]
    spot = [a for a in attempts if a["capacity"] == "spot" and a["node"]]
    on_demand = [a for a in attempts if a["capacity"] == "on-demand" and a["node"]]
    waits = [a["waitS"] for a in spot if a["firstNode"] and a["waitS"] is not None]
    # Server types that tried spot: got a spot node, or found no spot capacity (a SpotUnavailable attempt, or a spot
    # candidate refused for capacity). A type without spot is retried in every slot, so types count, not runs.
    got_spot = {sku for sku, a in pairs if a["capacity"] == "spot" and a["node"]}
    tried = got_spot | {sku for sku, a in pairs if a["outcome"] == "SpotUnavailable" or a["spotCapacityFailed"]}
    launches = [a for a in attempts if a["tries"]]
    # Node hours: from the node being ready (else launched) to the end of the attempt.
    node_hours = 0.0
    for a in spot:
        began = a["ready"] or a["apiEnd"]
        if began and a["end"] >= began:
            node_hours += (a["end"] - began).total_seconds() / 3600
    return {
        "vendor": vendor,
        "startSpot": start_times(spot),
        "startOnDemand": start_times(on_demand),
        "spotWait": {"n": len(waits), "medianS": percentile(waits, 50), "p90S": percentile(waits, 90)},
        "spotTypes": len(tried),
        "spotTypesWithoutSpot": len(tried - got_spot),
        "spotAttempts": len(spot),
        "spotInterrupted": sum(1 for a in spot if a["outcome"] == "SpotInterrupted"),
        "spotCompleted": sum(1 for a in spot if a["outcome"] == "Completed"),
        "spotNodeHours": round(node_hours, 1),
        "launches": len(launches),
        "launchesNoCapacity": sum(1 for a in launches if a["capacityHit"]),
    }


# ---------- timeline ----------

def server_row(vendor, region, zone, sku, capacity, start, ready, end, state, now):
    """One timeline row, or None: [vendor, region, zone, sku, capacity, start, startupEnd, end, state] with times in epoch
    seconds. Every value is checked; `zone`, `capacity`, `startupEnd` and `end` may be null, and `region` for a server
    that is not launched yet (waiting, starting). A finished state needs an end and a live one has none. A start-up end
    that is out of order is dropped; an end before the start drops the server."""
    vendor, region, sku, state = match(VENDOR_RE, vendor), match(REGION_RE, region), match(SKU_RE, sku), one_of(TIMELINE_STATES, state)
    latest = now + dt.timedelta(hours=1)
    start, ready, end = (t if t and EPOCH <= t <= latest else None for t in (start, ready, end))
    launched = state not in NOT_LAUNCHED
    if not (vendor and sku and state and start) or (launched and not region) or (state in OUTCOMES) != (end is not None):
        return None
    if end and end < start:
        return None
    if ready and (ready < start or (end and ready > end)):
        ready = None
    epoch = lambda t: int(t.timestamp()) if t else None
    return [vendor, region if launched else None, match(ZONE_RE, zone) if launched else None, sku,
            one_of(CAPACITY, capacity) if launched else None, epoch(start), epoch(ready), epoch(end), state]


def live_server(run, now):
    """The server of a BenchmarkRun still in the cluster, from its current attempt, or None. With a node, the server sits in
    the run's region and zone (the node's): "running", or finished when the controller has closed the attempt (`end` and
    `outcome`, which happens before Publishing). Its start-up ends when the first task of that attempt starts. Without a
    node, a Provisioning run is "waiting" for capacity or "starting", in no region yet."""
    spec, status = as_dict(run.get("spec")), as_dict(run.get("status"))
    phase = one_of((*LIVE_PHASES, *FINAL_PHASES), status.get("phase"))
    if not phase or spec.get("database"):
        return None
    attempts = as_dicts(status.get("attempts"))
    attempt = attempts[-1] if attempts else {}
    start = parse_time(attempt.get("start"))
    if attempt.get("node"):
        n = small_int(attempt.get("n"), 100)
        tasks = [t for x in as_dicts(status.get("tasks")) if n is not None and x.get("attempt") == n and (t := parse_time(x.get("start")))]
        outcome, end = one_of(OUTCOMES, attempt.get("outcome")), parse_time(attempt.get("end"))
        if not (outcome and end) and phase in FINAL_PHASES:
            return None  # a finished run without a closed attempt has no server
        return server_row(spec.get("vendor"), status.get("region"), status.get("zone"), spec.get("sku"),
                          status.get("capacityType"), start, min(tasks, default=None), end if outcome else None,
                          outcome or "running", now)
    if phase != "Provisioning":
        return None
    state = "waiting" if waiting_for_capacity(status)[0] else "starting"
    return server_row(spec.get("vendor"), None, None, spec.get("sku"), None,
                      start or parse_time(as_dict(run.get("metadata")).get("creationTimestamp")), None, None, state, now)


def fit_budget(rows, budget):
    """`rows` (oldest first) trimmed to `budget` bytes of JSON: the oldest finished servers go first, then, as a last
    resort, the newest live ones. The timeline never makes the whole document too large."""
    sizes = [len(json.dumps(r, separators=(",", ":"))) + 1 for r in rows]
    total, keep = sum(sizes), [True] * len(rows)
    finished = [i for i, r in enumerate(rows) if r[7] is not None]
    live = [i for i, r in enumerate(rows) if r[7] is None]
    for i in finished + live[::-1]:
        if total <= budget:
            break
        keep[i], total = False, total - sizes[i]
    return [r for r, k in zip(rows, keep) if k]


def timeline(records, runs, now, budget=None):
    """The servers of the last TIMELINE_DAYS, one row each, oldest start first: every finished attempt that got a node
    (from the run records; only the newest TIMELINE_MAX of those), and the current server of each run still in the cluster (from the
    BenchmarkRuns). A run whose record exists already is left out, so a server never shows twice. Only benchmark
    servers are in these sources. The rows fit `budget` bytes (default TIMELINE_MAX_BYTES)."""
    since = now - dt.timedelta(days=TIMELINE_DAYS)
    rows = [server_row(r["vendor"], a["region"], a["zone"], r["sku"], a["capacity"], a["apiStart"], a["ready"], a["end"],
                       a["outcome"], now)
            for r in records for a in r["attempts"] if a["region"] and a["apiStart"] and a["end"] and a["end"] >= since]
    rows = sorted((r for r in rows if r), key=lambda r: r[5])[-TIMELINE_MAX:]
    recorded = {r["runId"] for r in records if r["runId"]}
    for run in runs:
        try:
            row = None if match(RUN_ID_RE, as_dict(run.get("spec")).get("runId")) in recorded else live_server(run, now)
            if row and (row[7] is None or row[7] >= since.timestamp()):
                rows.append(row)
        except Exception as e:
            log(f"timeline run skipped: {type(e).__name__}")
    return {"days": TIMELINE_DAYS, "servers": fit_budget(sorted(rows, key=lambda r: r[5]), TIMELINE_MAX_BYTES if budget is None else budget)}


# ---------- aggregate ----------

def build(api, repo, info, now):
    if repo.commit_time is None or repo.refreshed_at is None:
        raise RuntimeError("results not loaded yet")  # never replace a good document with an empty history
    if now - repo.refreshed_at > MAX_RESULTS_AGE:
        raise RuntimeError("results refresh keeps failing")  # no upload: the page's stale warning fires
    runs = as_dicts(api.get(RUN_LIST).get("items"))
    active = []
    for run in runs:
        try:
            if a := clean_active(run):
                active.append(a)
        except Exception as e:
            log(f"run skipped: {type(e).__name__}")
    order = {p: i for i, p in enumerate(ACTIVE_PHASES[::-1])}  # most advanced first
    active.sort(key=lambda a: (order[a["phase"]], a["startedAt"] or a["queuedAt"] or ""))
    offered = offered_types(api)

    finished = sorted(repo.records, key=lambda c: c["endedAt"], reverse=True)
    week = [c for c in finished if now - c["endedAt"] <= dt.timedelta(days=7)]

    day0 = (now - dt.timedelta(days=DAYS - 1)).date()
    per_day = {(day0 + dt.timedelta(days=i)).isoformat(): {} for i in range(DAYS)}
    for c in finished:
        day = per_day.get(c["endedAt"].date().isoformat())
        if day is not None and c["phase"] == "Done":
            day[c["vendor"]] = day.get(c["vendor"], 0) + 1

    vendors, new_types = [], []
    for v in VENDORS:
        skus = offered.get(v)
        first_ok = repo.benchmarked.get(v, {})
        done_skus = set(first_ok)
        new_types += [{"vendor": v, "sku": sku, "firstAt": t} for sku, t in first_ok.items()
                      if now - t <= dt.timedelta(days=7)]
        mine = [c for c in week if c["vendor"] == v]
        on_spot = [c["capacity"] == "spot" for c in mine if c["capacity"]]
        minutes = sorted(c["minutes"] for c in mine if c["phase"] == "Done" and c["minutes"] is not None)
        vendors.append({
            "vendor": v,
            "name": info.get(v, {}).get("name", v),
            "logo": info.get(v, {}).get("logo"),
            "benchmarked": len(done_skus),
            "offered": len(skus) if skus is not None else None,
            "offeredBenchmarked": len(skus & done_skus) if skus is not None else None,
            "runs7d": sum(1 for c in week if c["vendor"] == v and c["phase"] == "Done"),
            "failed7d": sum(1 for c in week if c["vendor"] == v and c["phase"] != "Done"),
            "spotRuns7d": sum(on_spot),
            "capacityKnown7d": len(on_spot),
            "spotReclaims7d": sum(c["spotReclaims"] for c in mine),
            "medianMinutes7d": minutes[len(minutes) // 2] if minutes else None,
            "new7d": sum(1 for n in new_types if n["vendor"] == v),
        })
    new_types.sort(key=lambda n: n["firstAt"], reverse=True)

    doc = {
        "schema": SCHEMA_VERSION,
        "generatedAt": iso_minute(now),
        "resultsAt": iso_minute(repo.commit_time),
        "active": active,
        "recent": [{"vendor": c["vendor"], "sku": c["sku"], "phase": c["phase"], "endedAt": iso_minute(c["endedAt"]),
                    "minutes": c["minutes"], "tasks": c["tasks"], "capacity": c["capacity"],
                    "spotReclaims": c["spotReclaims"]} for c in finished[:RECENT_LIMIT]],
        "vendors": vendors,
        "newTypes": [{**n, "firstAt": iso_minute(n["firstAt"])} for n in new_types[:NEW_LIMIT]],
        "daily": [{"day": d, "byVendor": per_day[d]} for d in per_day],
        "provisioning": [provisioning(finished, v, now) for v in VENDORS],
    }
    # The timeline gets the room the rest of the document leaves, so it can never make `encode` fail.
    rest = len(json.dumps(doc, separators=(",", ":"), sort_keys=True))
    left = MAX_OUTPUT_BYTES - rest - TIMELINE_MARGIN_BYTES
    doc["timeline"] = timeline(repo.records, runs, now, min(TIMELINE_MAX_BYTES, left))
    return doc


def encode(doc):
    body = json.dumps(doc, separators=(",", ":"), sort_keys=True)
    if len(body) > MAX_OUTPUT_BYTES:
        raise ValueError("status document too large")
    return body


def write_file(path, body):
    fd, tmp = tempfile.mkstemp(dir=os.path.dirname(path) or ".", prefix=".status-")
    with os.fdopen(fd, "w") as f:
        f.write(body)
    os.chmod(tmp, 0o644)
    os.replace(tmp, path)


def main():
    p = argparse.ArgumentParser(description="Collect the benchmark status and upload it to S3 (or write it locally).")
    p.add_argument("--s3-url", default=os.environ.get("SITE_DATA_URL"),
                   help="object URL, e.g. https://<bucket>.s3.<region>.amazonaws.com/data/status.json (default: $SITE_DATA_URL)")
    p.add_argument("--out", help="local preview: write status.json to this file instead of S3")
    p.add_argument("--s3-region", default=os.environ.get("AWS_REGION", "eu-central-1"))
    p.add_argument("--workdir", default="/scratch")
    p.add_argument("--dump-dir", help="local preview: read kubectl dumps instead of the API")
    p.add_argument("--interval", type=int, default=60, help="seconds between runs; 0 = run once")
    p.add_argument("--git-every", type=int, default=10, help="refresh results and vendor info every N runs")
    args = p.parse_args()
    if not (args.out or args.s3_url):
        p.error("set --s3-url (or SITE_DATA_URL), or --out for a local file")

    target = None if args.out else S3Object(args.s3_url, args.s3_region)  # first: a bad URL fails at start
    api = DumpDir(args.dump_dir) if args.dump_dir else KubeAPI()
    repo = ResultsRepo(args.workdir)
    info, n = {}, 0
    while True:
        now = dt.datetime.now(dt.timezone.utc)
        try:
            if n % args.git_every == 0 or repo.commit_time is None:
                repo.refresh(now)
                info = vendor_info() or info
            body = encode(build(api, repo, info, now))
            if target:
                target.put(body, "public, max-age=30")
            else:
                write_file(args.out, body)
        except Exception as e:  # the last good document stays; log the type only, never payloads
            log(f"collect failed: {type(e).__name__}")
        n += 1
        if not args.interval:
            return
        time.sleep(args.interval)


if __name__ == "__main__":
    main()
