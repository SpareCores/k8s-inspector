"""Post-deploy check of the live site: python3 -I tests/post_deploy.py https://benchmark-status.sparecores.net

Requests every known path, a missing path, a query string and a POST, and checks the security headers (DESIGN.md,
"Web hardening") on all of them, including errors CloudFront generates itself. `/data/status.json` must be JSON with the
sandbox CSP and a short cache lifetime. Exits non-zero on any failure. Standard library only.
"""
import http.client
import json
import re
import sys
import urllib.parse

PAGE_CSP = ("default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self'; font-src 'self'; connect-src 'self'; "
            "manifest-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'; "
            "require-trusted-types-for 'script'; trusted-types 'none'")
DATA_CSP = "default-src 'none'; sandbox"
# Exact values; HSTS and Permissions-Policy are checked separately below.
EXACT = {
    "x-content-type-options": "nosniff",
    "referrer-policy": "no-referrer",
    "x-frame-options": "DENY",
    "cross-origin-opener-policy": "same-origin",
    "cross-origin-resource-policy": "same-origin",
}
KNOWN = {  # path -> content type prefix
    "/": "text/html",
    "/index.html": "text/html",
    "/404.html": "text/html",
    "/app.js": "text/javascript",
    "/style.css": "text/css",
    "/assets/favicon-32x32.png": "image/png",
    "/assets/logo_header.png": "image/png",
    "/assets/vendors/aws.svg": "image/svg+xml",
    "/assets/fonts/inter-v3-latin-ext_latin-regular.woff2": "font/woff2",
    "/assets/fonts/roboto-mono-v13-latin-ext_latin-regular.woff2": "font/woff2",
}
failures = []


def check(ok, what):
    if not ok:
        failures.append(what)
        print(f"FAIL {what}")


def request(base, method, path):
    url = urllib.parse.urlsplit(base)
    conn_class = http.client.HTTPSConnection if url.scheme == "https" else http.client.HTTPConnection
    conn = conn_class(url.netloc, timeout=30)
    try:
        conn.request(method, path, body=b"x=1" if method == "POST" else None,
                     headers={"User-Agent": "benchmark-status-post-deploy"})
        resp = conn.getresponse()
        return resp.status, {k.lower(): v for k, v in resp.getheaders()}, resp.read(2 * 1024 * 1024)
    finally:
        conn.close()


def check_headers(label, headers, data=False):
    check(headers.get("content-security-policy") == (DATA_CSP if data else PAGE_CSP), f"{label}: Content-Security-Policy")
    for name, value in EXACT.items():
        check(headers.get(name) == value, f"{label}: {name}")
    hsts = headers.get("strict-transport-security", "")
    m = re.search(r"max-age=(\d+)", hsts)
    check(bool(m) and int(m.group(1)) >= 31536000 and "includesubdomains" in hsts.lower(), f"{label}: Strict-Transport-Security")
    perms = headers.get("permissions-policy", "")
    check(all(f"{f}=()" in perms for f in ("camera", "microphone", "geolocation", "payment", "usb")), f"{label}: Permissions-Policy")


def main(base):
    for path, ctype in KNOWN.items():
        status, headers, _ = request(base, "GET", path)
        check(status == 200, f"GET {path}: status {status}")
        check(headers.get("content-type", "").startswith(ctype), f"GET {path}: content-type {headers.get('content-type')}")
        check_headers(f"GET {path}", headers)

    status, headers, body = request(base, "GET", "/data/status.json")
    if status in (403, 404):  # S3 answers 403 for a missing key; CloudFront maps it to 404
        check(False, f"GET /data/status.json: status {status}; the collector has not written data/status.json yet")
    else:
        check(status == 200, f"GET /data/status.json: status {status}")
    check(headers.get("content-type", "").split(";")[0].strip() == "application/json", "data: content-type is application/json")
    check_headers("GET /data/status.json", headers, data=True)
    m = re.search(r"max-age=(\d+)", headers.get("cache-control", ""))
    check(bool(m) and int(m.group(1)) <= 60, f"data: Cache-Control {headers.get('cache-control')}")
    check("content-encoding" not in headers and "content-disposition" not in headers, "data: no Content-Encoding or Content-Disposition")
    try:
        doc = json.loads(body)
    except ValueError:
        check(False, "data: valid JSON")
    else:
        check(isinstance(doc, dict) and doc.get("schema") == 1, "data: a JSON object with schema 1")

    status, headers, _ = request(base, "GET", "/no-such-page-" + "x" * 8)
    check(status == 404, f"GET missing path: status {status}")
    check_headers("GET missing path", headers)

    status, headers, _ = request(base, "GET", "/?cachebust=1")  # no query strings reach the origin
    check(status in (200, 404), f"GET /?query: status {status}")
    check_headers("GET /?query", headers)

    status, headers, _ = request(base, "POST", "/")
    check(status in (403, 404, 405), f"POST /: status {status}")  # the distribution allows GET and HEAD only
    check_headers("POST /", headers)

    print(f"{len(failures)} failure(s)" if failures else "post-deploy checks passed")
    return 1 if failures else 0


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit("usage: post_deploy.py SITE_URL")
    sys.exit(main(sys.argv[1].rstrip("/")))
