# Checks the collector's SigV4 PutObject signature against botocore's signer. botocore is a test dependency only
# (never in the image); install it in a throwaway venv, then run this file with that venv's python:
#   python3 -m venv /tmp/sigv4 && /tmp/sigv4/bin/pip -q install botocore==1.35.99 && /tmp/sigv4/bin/python -I tests/sigv4_vs_botocore.py
# Exits non-zero on a mismatch. It is not named test_*, so `unittest discover` does not pick it up.
import datetime as dt, os, sys, urllib.request
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import collector as c
from botocore.auth import S3SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials
from unittest import mock

now = dt.datetime(2026, 11, 30, 12, 0, 0, tzinfo=dt.timezone.utc)
keys = {"AccessKeyId": "AKIDEXAMPLE", "SecretAccessKey": "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY", "SessionToken": "tok/en+="}
body = '{"schema":1}'
url = "https://example-bucket.s3.eu-central-1.amazonaws.com/data/status.json"
sent = {}
def fake_urlopen(req, timeout):
    sent.update({k.lower(): v for k, v in req.header_items()})
    class R:
        def __enter__(s): return s
        def __exit__(s, *a): pass
        def read(s, n): return b""
    return R()
with mock.patch.object(urllib.request, "urlopen", fake_urlopen):
    with mock.patch.object(c.dt, "datetime", wraps=dt.datetime) as fake_dt:
        fake_dt.now.return_value = now
        c.S3Object(url, "eu-central-1").put(body, "public, max-age=30", keys=keys)

req = AWSRequest(method="PUT", url=url, data=body.encode(), headers={"Cache-Control": "public, max-age=30", "Content-Type": "application/json"})
creds = Credentials(keys["AccessKeyId"], keys["SecretAccessKey"], keys["SessionToken"])
with mock.patch("botocore.auth.datetime") as m:
    m.datetime.utcnow.return_value = now.replace(tzinfo=None)
    m.datetime.now.return_value = now
    S3SigV4Auth(creds, "s3", "eu-central-1").add_auth(req)
ours = sent["authorization"].split("Signature=")[1]
ref = req.headers["Authorization"].split("Signature=")[1]
print("signed headers ours:", sent["authorization"].split("SignedHeaders=")[1].split(",")[0])
print("signed headers ref: ", req.headers["Authorization"].split("SignedHeaders=")[1].split(",")[0])
if ours != ref:
    sys.exit(f"MISMATCH {ours} {ref}")
print("MATCH")
