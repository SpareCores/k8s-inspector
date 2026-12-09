"""The offline parts of scripts/refresh_digests.py (registry access is not tested)."""

import importlib.util
from pathlib import Path

SCRIPT = Path(__file__).parents[1] / "scripts" / "refresh_digests.py"
spec = importlib.util.spec_from_file_location("refresh_digests", SCRIPT)
refresh = importlib.util.module_from_spec(spec)
spec.loader.exec_module(refresh)

CATALOGUE = """\
# comment kept
tasks:
  - name: a
    image: ghcr.io/x/a:main
    digest: sha256:old
    command: run
  - name: v
    images:
      - ghcr.io/x/g:main
      - ghcr.io/x/c:main
    digests:
      ghcr.io/x/g:main: sha256:old
    command: null
  - name: b
    image: nvidia/cuda:11.4
    command: run
  - name: grp
    image: ghcr.io/x/a:main
    subtasks:
      - {name: s, command: --x, artifacts: [{id: s, hf: o/r}]}
services:
  - name: fetcher
    image: ghcr.io/x/f:main
"""
DIGESTS = {
    "ghcr.io/x/a:main": "sha256:a",
    "ghcr.io/x/g:main": "sha256:g",
    "ghcr.io/x/c:main": "sha256:c",
    "nvidia/cuda:11.4": "sha256:n",
    "ghcr.io/x/f:main": "sha256:f",
}


def test_split_reference():
    assert refresh.split_reference("ghcr.io/sparecores/dmidecode:main") == ("ghcr.io", "sparecores/dmidecode", "main")
    assert refresh.split_reference("nvidia/cuda:11.4.3-base") == ("registry-1.docker.io", "nvidia/cuda", "11.4.3-base")
    assert refresh.split_reference("python:3.12") == ("registry-1.docker.io", "library/python", "3.12")
    assert refresh.split_reference("alpine") == ("registry-1.docker.io", "library/alpine", "latest")


def test_catalogue_images_are_distinct_and_in_order():
    assert refresh.catalogue_images(CATALOGUE) == list(DIGESTS)


def test_rewrite_sets_digests_keeps_the_rest_and_is_idempotent():
    out = refresh.rewrite(CATALOGUE, DIGESTS)
    assert out.startswith("# comment kept\n")
    assert "    images:\n      - ghcr.io/x/g:main\n" in out
    assert "    image: ghcr.io/x/a:main\n    digest: sha256:a\n    command: run\n" in out
    assert (
        "      - ghcr.io/x/c:main\n    digests:\n      ghcr.io/x/g:main: sha256:g\n      ghcr.io/x/c:main: sha256:c\n"
        in out
    )
    assert "    image: nvidia/cuda:11.4\n    digest: sha256:n\n" in out
    assert "    image: ghcr.io/x/f:main\n    digest: sha256:f\n" in out  # a service gets its digest too
    assert "subtasks:\n      - {name: s, command: --x, artifacts: [{id: s, hf: o/r}]}\n" in out
    assert "sha256:old" not in out
    assert refresh.rewrite(out, DIGESTS) == out


def test_rewrite_writes_one_digest_key_for_a_repeated_ladder_image():
    text = CATALOGUE.replace("      - ghcr.io/x/c:main\n", "      - ghcr.io/x/c:main\n      - ghcr.io/x/g:main\n")
    out = refresh.rewrite(text, DIGESTS)
    assert out.count("      ghcr.io/x/g:main: sha256:g\n") == 1


SUBTASK_IMAGE = """\
tasks:
  - name: g
    image: ghcr.io/x/g:old
    digest: sha256:old
    subtasks:
      - name: a
        command: --a
      - name: b
        image: ghcr.io/x/g:new
        digest: sha256:stale
        command: --b
        artifacts:
          - id: b
            url: https://example.com/b.gguf
"""


def test_subtask_image_digests_are_refreshed():
    digests = {"ghcr.io/x/g:old": "sha256:1", "ghcr.io/x/g:new": "sha256:2"}
    assert refresh.catalogue_images(SUBTASK_IMAGE) == list(digests)
    out = refresh.rewrite(SUBTASK_IMAGE, digests)
    assert "    image: ghcr.io/x/g:old\n    digest: sha256:1\n" in out
    assert "        image: ghcr.io/x/g:new\n        digest: sha256:2\n        command: --b\n" in out
    assert "sha256:stale" not in out
    assert refresh.rewrite(out, digests) == out


def test_every_catalogue_image_is_found_by_the_script():
    from k8s_inspector import tasks

    found = set(refresh.catalogue_images(refresh.CATALOGUE.read_text()))
    assert {t.image for t in tasks.all_tasks() if not t.images} <= found
