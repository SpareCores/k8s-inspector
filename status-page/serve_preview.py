"""Local preview only: serves web/ and data/status.json on 127.0.0.1 with the response headers CloudFront adds.

Usage: [STATUS_FILE=path] python3 serve_preview.py [port]   (STATUS_FILE: a path inside this directory,
default data/sample-status.json). The sample's timeline is moved forward in time so that it ends now.
"""
import datetime as dt
import http.server
import json
import os
import sys

ROOT = os.path.dirname(os.path.abspath(__file__))
HEADERS = {
    "Content-Security-Policy": ("default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self' https://sparecores.com; font-src 'self'; "
                                "connect-src 'self'; manifest-src 'self'; base-uri 'none'; form-action 'none'; "
                                "frame-ancestors 'none'; require-trusted-types-for 'script'; trusted-types 'none'"),
    "Strict-Transport-Security": "max-age=31536000; includeSubDomains",
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "no-referrer",
    "Permissions-Policy": "camera=(), microphone=(), geolocation=(), payment=(), usb=()",
    "Cross-Origin-Opener-Policy": "same-origin",
    "Cross-Origin-Resource-Policy": "same-origin",
    "X-Frame-Options": "DENY",
}
FILES = {"/": "web/index.html", "/data/status.json": os.environ.get("STATUS_FILE", "data/sample-status.json")}


class Handler(http.server.SimpleHTTPRequestHandler):
    extensions_map = {**http.server.SimpleHTTPRequestHandler.extensions_map, ".woff2": "font/woff2"}  # not in every mime.types

    def translate_path(self, path):
        rel = FILES.get(path) or "web" + os.path.normpath(path)
        full = os.path.realpath(os.path.join(ROOT, rel))
        return full if full.startswith(ROOT + os.sep) else os.path.join(ROOT, "missing")

    def end_headers(self):
        data = self.path == "/data/status.json"
        headers = dict(HEADERS)
        if data:  # the edge function's sandbox CSP replaces the page CSP on the data object
            headers["Content-Security-Policy"] = "default-src 'none'; sandbox"
        for k, v in headers.items():
            self.send_header(k, v)
        self.send_header("Cache-Control", "public, max-age=30" if data else "public, max-age=300")
        super().end_headers()

    def do_GET(self):
        if "?" in self.path:  # like production: no query strings, so none can bypass the edge cache
            return self.send_error(404)
        if self.path == "/data/status.json" and "STATUS_FILE" not in os.environ:
            return self.sample_with_current_timeline()
        return super().do_GET()

    def sample_with_current_timeline(self):
        with open(os.path.join(ROOT, "data/sample-status.json"), "rb") as f:
            doc = json.load(f)
        shift = int(dt.datetime.now(dt.timezone.utc).timestamp() - dt.datetime.fromisoformat(doc["generatedAt"].replace("Z", "+00:00")).timestamp())
        for row in doc["timeline"]["servers"]:
            for i in (5, 6, 7):
                row[i] = row[i] + shift if row[i] is not None else None
        body = json.dumps(doc, separators=(",", ":")).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        self.send_error(405)


http.server.ThreadingHTTPServer(("127.0.0.1", int(sys.argv[1]) if len(sys.argv) > 1 else 8088), Handler).serve_forever()
