"""log/errors.jsonl stays within its limit while OpenAlgo runs, not only at a start.

It was cut at startup only, and read whole for that. On a server that ran for
weeks it reached 1.5 GB and helped to fill the disk.
"""

import json
import logging
import queue
import re
import subprocess
import sys
import threading
import tracemalloc
from pathlib import Path

import pytest
from filelock import FileLock

from utils import logging as openalgo_logging
from utils.logging import BoundedFileHandler, errors_jsonl_handler, keep_newest_lines

ROOT = Path(__file__).resolve().parents[1]
#: Ends a test that hangs. No result depends on it.
HANG_S = 60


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


@pytest.mark.parametrize(
    ("content", "kept"),
    [
        (b"aaaa\nbbbb\ncccc\n", b"bbbb\ncccc\n"),  # the limit falls exactly between two lines
        (b"aaaaa\nbbbb\ncccc\n", b"bbbb\ncccc\n"),
        (b"aaaa\nbbbbb\ncccc\n", b"cccc\n"),  # one byte too many: only whole lines stay
        (b"a" * 30, b""),  # no whole line within the limit
        (b"bbbb\nccc", b"bbbb\n"),  # an interrupted write, file within the limit
    ],
)
def test_only_whole_lines_are_kept(tmp_path, content, kept):
    path = tmp_path / "errors.jsonl"
    path.write_bytes(content)
    keep_newest_lines(path, 10)
    assert path.read_bytes() == kept


def test_an_entry_after_an_interrupted_write_is_readable(tmp_path, monkeypatch):
    path = tmp_path / "errors.jsonl"
    path.write_bytes(b'{"n": 1}\n{"n": 2')
    root = logging.getLogger()
    monkeypatch.setattr(root, "handlers", list(root.handlers))
    monkeypatch.setenv("LOG_DIR", str(tmp_path))
    monkeypatch.setenv("LOG_TO_FILE", "False")
    openalgo_logging.setup_logging()
    try:
        logging.getLogger("test.errors_jsonl.start").error("after the start")
    finally:
        for handler in root.handlers:
            if isinstance(handler, BoundedFileHandler):
                handler.close()
    first, second = (json.loads(line) for line in path.read_text("utf-8").splitlines())
    assert first == {"n": 1}
    assert second["message"] == "after the start"


def test_one_huge_error_does_not_push_out_the_others(tmp_path, monkeypatch):
    monkeypatch.setattr(openalgo_logging, "ERRORS_JSONL_MAX_BYTES", 200_000)
    path = tmp_path / "errors.jsonl"
    handler = errors_jsonl_handler(path)
    log = logging.getLogger("test.errors_jsonl.huge")
    log.handlers, log.propagate = [handler], False
    try:
        log.error("before")
        log.error("x" * 300_000)
        try:
            raise ValueError("y" * 300_000)
        except ValueError:
            log.exception("with a traceback")
    finally:
        handler.close()
    before, huge, raised = (json.loads(line) for line in path.read_text("utf-8").splitlines())
    assert before["message"] == "before"
    assert huge["message"].startswith("xxx")
    assert huge["message"].endswith("...[cut, 300000 characters]")
    assert raised["exception"][-1].startswith("ValueError: yyy")
    assert path.stat().st_size < 200_000


def test_a_long_traceback_keeps_its_end(tmp_path):
    lines = [f"frame {i} {'z' * 1000}\n" for i in range(100)] + ["ValueError: the cause\n"]
    kept = openalgo_logging._end_of_traceback(lines)
    assert kept[-1] == "ValueError: the cause\n"
    assert kept[-2] == lines[-2]
    assert kept[0] == f"...[cut, {len(lines) - len(kept) + 1} earlier lines]\n"
    assert sum(map(len, kept)) < 40_000


#: Writes each number it is sent to the same log, through a handler of its own.
OTHER_PROCESS = """
import logging, sys
from utils import logging as openalgo_logging
from utils.logging import BoundedFileHandler
openalgo_logging.ERRORS_JSONL_LOCK_TIMEOUT_S = 60  # not what these tests are about
log = logging.getLogger("other")
log.handlers, log.propagate = [BoundedFileHandler(sys.argv[1], int(sys.argv[2]))], False
print("ready", flush=True)
for line in sys.stdin:
    first, last = map(int, line.split())
    for n in range(first, last):
        log.error('{"who": "other", "n": %d}', n)
    print("ok", flush=True)
"""


@pytest.fixture
def other_process(monkeypatch):
    """Starts a second process that logs to the same file, and ends it."""
    monkeypatch.setattr(openalgo_logging, "ERRORS_JSONL_LOCK_TIMEOUT_S", HANG_S)
    processes: list[subprocess.Popen[str]] = []
    readers: list[threading.Thread] = []

    def start(path, max_bytes):
        process = subprocess.Popen(
            [sys.executable, "-c", OTHER_PROCESS, str(path), str(max_bytes)],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
            cwd=ROOT,
        )
        processes.append(process)
        to_it, from_it = process.stdin, process.stdout
        assert to_it is not None and from_it is not None
        answers: queue.Queue[str] = queue.Queue()

        def read():
            for answer in from_it:
                answers.put(answer.strip())

        readers.append(threading.Thread(target=read))
        readers[-1].start()
        while answers.get(timeout=HANG_S) != "ready":
            pass

        def write(first, last):
            to_it.write(f"{first} {last}\n")
            to_it.flush()

        return write, answers

    yield start
    for process, reader in zip(processes, readers, strict=True):
        assert process.stdin is not None and process.stdout is not None
        process.stdin.close()
        process.wait(timeout=HANG_S)
        reader.join(timeout=HANG_S)
        process.stdout.close()


def test_an_entry_the_other_process_writes_during_a_cut_is_kept(
    tmp_path, monkeypatch, other_process
):
    path = tmp_path / "errors.jsonl"
    write, answers = other_process(path, 1_000_000)
    read_newest = openalgo_logging._newest_lines
    answered_during_the_cut = []

    def read_then_let_the_other_write(*args):
        data = read_newest(*args)
        write(0, 1)  # lands between the read and the rewrite, unless it has to wait
        try:
            answered_during_the_cut.append(answers.get(timeout=0.5))
        except queue.Empty:
            pass
        return data

    monkeypatch.setattr(openalgo_logging, "_newest_lines", read_then_let_the_other_write)
    _fill(path, 200)
    handler = BoundedFileHandler(str(path), max_bytes=1_000)
    log = logging.getLogger("test.errors_jsonl.cut")
    log.handlers, log.propagate = [handler], False
    try:
        log.error('{"n": 200}')
    finally:
        handler.close()
    assert answered_during_the_cut == []
    assert answers.get(timeout=HANG_S) == "ok"
    lines = [json.loads(line) for line in path.read_text("utf-8").splitlines()]
    assert lines[-1] == {"who": "other", "n": 0}
    assert lines[-2] == {"n": 200}


def test_two_processes_that_write_and_cut_together_leave_only_whole_entries(
    tmp_path, other_process
):
    path = tmp_path / "errors.jsonl"
    write, answers = other_process(path, 5_000)
    handler = BoundedFileHandler(str(path), max_bytes=5_000)
    log = logging.getLogger("test.errors_jsonl.together")
    log.handlers, log.propagate = [handler], False
    try:
        write(0, 600)
        for n in range(600):
            log.error('{"who": "this", "n": %d}', n)
        assert answers.get(timeout=HANG_S) == "ok"
    finally:
        handler.close()
    entries = [json.loads(line) for line in path.read_text("utf-8").splitlines()]
    assert entries
    for who in ("this", "other"):
        numbers = [e["n"] for e in entries if e["who"] == who]
        assert numbers == list(range(600 - len(numbers), 600)), "the newest, none missing"


def test_an_entry_is_written_even_when_the_lock_is_not_free(tmp_path, monkeypatch):
    monkeypatch.setattr(openalgo_logging, "ERRORS_JSONL_LOCK_TIMEOUT_S", 0)
    path = tmp_path / "errors.jsonl"
    _fill(path, 200)
    handler = BoundedFileHandler(str(path), max_bytes=1_000)
    log = logging.getLogger("test.errors_jsonl.held")
    log.handlers, log.propagate = [handler], False
    try:
        with FileLock(f"{path}.lock"):
            log.error('{"n": 200}')
        assert _numbers(path) == list(range(201)), "written, and not cut"
        log.error('{"n": 201}')
        assert _numbers(path)[-2:] == [200, 201]
        assert path.stat().st_size <= 1_000, "the next entry cuts it"
    finally:
        handler.close()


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
    assert re.search(r'max-size[=:] ?"?50m"?(?![0-9A-Za-z])', text)
    assert re.search(r'max-file[=:] ?"?5"?(?![0-9A-Za-z])', text)
