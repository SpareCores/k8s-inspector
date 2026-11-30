"""Tests for the Content-Encoding decision in post_deploy.py. Run from status-page/ with:
python3 -I -m unittest discover -s tests -v
"""
import gzip
import json
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from post_deploy import encoding_problem  # noqa: E402

JSON = json.dumps({"schema": 1}).encode()
HTML = "<p>héllo</p>".encode()


class EncodingProblem(unittest.TestCase):
    def test_identity_json_and_text_pass(self):
        self.assertIsNone(encoding_problem(JSON, "", "json"))
        self.assertIsNone(encoding_problem(HTML, "", "text"))

    def test_compressed_body_without_header_fails(self):
        self.assertIsNotNone(encoding_problem(gzip.compress(JSON), "", "json"))
        self.assertIsNotNone(encoding_problem(gzip.compress(HTML), "", "text"))

    def test_json_with_any_content_encoding_fails(self):
        self.assertIsNotNone(encoding_problem(gzip.compress(JSON), "gzip", "json"))
        self.assertIsNotNone(encoding_problem(JSON, "gzip", "json"))
        self.assertIsNotNone(encoding_problem(JSON, "br", "json"))

    def test_invalid_json_fails(self):
        self.assertIsNotNone(encoding_problem(b"<html>", "", "json"))

    def test_text_gzip_must_gunzip(self):
        self.assertIsNone(encoding_problem(gzip.compress(HTML), "gzip", "text"))
        self.assertIsNotNone(encoding_problem(HTML, "gzip", "text"))

    def test_text_br_accepted_with_header(self):
        self.assertIsNone(encoding_problem(b"\x8b\x03\x80opaque", "br", "text"))

    def test_unknown_encoding_fails(self):
        self.assertIsNotNone(encoding_problem(HTML, "zstd", "text"))


if __name__ == "__main__":
    unittest.main()
