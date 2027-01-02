"""log/errors.jsonl stays within its limit while OpenAlgo runs, not only at a start.

It was cut at startup only, and read whole for that. On a server that ran for
weeks it reached 1.5 GB and helped to fill the disk.
"""

import json
import logging
import re
import subprocess
import sys
import tracemalloc
from pathlib import Path

import pytest

from utils import logging as openalgo_logging
from utils.logging import BoundedFileHandler, errors_jsonl_handler, keep_newest_lines

ROOT = Path(__file__).resolve().parents[1]


def _numbers(path):
    return [json.loads(line)["n"] for line in path.read_text(encoding="utf-8").splitlines()]


def _fill(path, count):
    path.write_text("".join(f'{{"n": {i}}}\n' for i in range(count)), encoding="utf-8")


def test_the_handler_keeps_the_file_within_its_limit(tmp_path):
    path = tmp_path / "errors.jsonl"
    handler = BoundedFileHandler(str(path), max_bytes=10_000)
    log = logging.getLogger("test.errors_jsonl.limit")
    log.handlers, log.propagate = [handler], False
    largest = 0
    try:
        for i in range(5000):
            log.error(json.dumps({"n": i}))
            largest = max(largest, path.stat().st_size)
    finally:
        handler.close()
    assert largest <= 10_000
    numbers = _numbers(path)
    assert numbers == list(range(numbers[0], 5000)), "the newest entries, whole and in order"
    assert len(numbers) > 300


def test_errors_jsonl_uses_the_limit(tmp_path, monkeypatch):
    monkeypatch.setattr(openalgo_logging, "ERRORS_JSONL_MAX_BYTES", 20_000)
    handler = errors_jsonl_handler(tmp_path / "errors.jsonl")
    log = logging.getLogger("test.errors_jsonl.used")
    log.handlers, log.propagate = [handler], False
    try:
        for i in range(500):
            log.error("error %s", i)
    finally:
        handler.close()
    lines = (tmp_path / "errors.jsonl").read_text(encoding="utf-8").splitlines()
    assert (tmp_path / "errors.jsonl").stat().st_size <= 20_000
    assert json.loads(lines[-1])["message"] == "error 499"


def test_the_start_keeps_the_last_lines_and_leaves_a_small_file_alone(tmp_path):
    path = tmp_path / "errors.jsonl"
    _fill(path, 2500)
    keep_newest_lines(path, 10_000_000, 1000)
    assert _numbers(path) == list(range(1500, 2500))
    before = path.read_bytes()
    keep_newest_lines(path, 10_000_000, 1000)
    assert path.read_bytes() == before


def test_the_start_does_not_read_a_large_file_whole(tmp_path):
    path = tmp_path / "errors.jsonl"
    line = json.dumps({"n": 1, "message": "m" * 1000}) + "\n"
    with path.open("w", encoding="utf-8") as f:
        for _ in range(40):
            f.write(line * 1000)
    assert path.stat().st_size > 40_000_000
    tracemalloc.start()
    try:
        keep_newest_lines(path, 1_000_000, 1000)
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()
    assert peak < 5_000_000
    assert 900 < len(_numbers(path)) <= 1000


def test_another_process_goes_on_writing_to_the_same_file(tmp_path):
    path = tmp_path / "errors.jsonl"
    writer = subprocess.Popen(
        [
            sys.executable,
            "-c",
            "import sys\nf = open(sys.argv[1], 'a', encoding='utf-8')\n"
            "for line in sys.stdin:\n    f.write(line)\n    f.flush()\n    print('ok', flush=True)",
            str(path),
        ],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    )
    to_writer, from_writer = writer.stdin, writer.stdout
    assert to_writer is not None and from_writer is not None

    def write(n):
        to_writer.write(f'{{"n": {n}}}\n')
        to_writer.flush()
        assert from_writer.readline().strip() == "ok"

    try:
        for n in range(50):
            write(n)
        keep_newest_lines(path, 10_000, 10)
        write(50)
    finally:
        to_writer.close()
        writer.wait(timeout=10)
        from_writer.close()
    assert _numbers(path) == list(range(40, 51))


@pytest.mark.parametrize(
    "name",
    [
        "docker-compose.yaml",
        "install/install-docker.sh",
        "install/install-docker-multi-custom-ssl.sh",
        "install/docker-run.sh",
        "install/docker-run.bat",
    ],
)
def test_each_way_to_start_the_container_limits_dockers_own_log(name):
    text = (ROOT / name).read_text(encoding="utf-8")
    assert re.search(r'max-size[=:] ?"?50m', text)
    assert re.search(r'max-file[=:] ?"?5', text)
