# Copyright 2026 TiKV Project Authors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Actual native artifact API; stdlib only, no PD tests or failpoints."""
import contextlib
import errno
import importlib.util
import io
import json
import os
from pathlib import Path
import select
import shutil
import signal
import subprocess
import sys
import tempfile
import tracemalloc
import unittest
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location("ci_shard", Path(__file__).with_name("native-go-test.py"))
SHARD = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(SHARD)


def replay_pipe(chunks):
    class RawChunks(io.RawIOBase):
        def __init__(self):
            super().__init__()
            self.chunks = iter(chunks)
            self.pending = b""
        def readable(self):
            return True
        def readinto(self, buffer):
            if not self.pending:
                self.pending = next(self.chunks, b"")
            size = min(len(buffer), len(self.pending))
            buffer[:size], self.pending = self.pending[:size], self.pending[size:]
            return size
    return io.BufferedReader(RawChunks())


class NativeCaptureTests(unittest.TestCase):
    def test_retains_durable_module_json_and_original_result(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "client").mkdir()
            replay = root / "replay.py"
            events = [
                {"Action": "output", "Package": "github.com/tikv/pd/client/a", "Test": "TestA/leaf", "Output": "--- FAIL: TestA/leaf (1s)\n"},
                {"Action": "fail", "Package": "github.com/tikv/pd/client/a", "Test": "TestA/leaf"},
                {"Action": "fail", "Package": "github.com/tikv/pd/client/a", "Test": "TestA"},
                {"Action": "output", "Package": "github.com/tikv/pd/client/a", "Output": "FAIL github.com/tikv/pd/client/a\n"},
            ]
            raw = ("\n".join(json.dumps(event) for event in events) + "\n").encode()
            replay.write_text("import sys\nsys.stdout.buffer.write(" + repr(raw) + ")\nraise SystemExit(7)\n")
            output = io.StringIO()
            with patch.dict(os.environ, {"PD_NATIVE_JSON_DIR": str(root / "artifacts")}), contextlib.redirect_stdout(output):
                result = SHARD.run_native_tests([sys.executable, str(replay)], root / "client", dict(os.environ))
            self.assertEqual(result, 7)
            self.assertEqual(output.getvalue(), "--- FAIL: TestA/leaf (1s)\nFAIL github.com/tikv/pd/client/a\n")
            self.assertEqual((root / "artifacts/client.jsonl").read_bytes(), raw)
            status = json.loads((root / "artifacts/client.status.json").read_text())
            self.assertEqual((status["state"], status["test_exit"], status["bytes"]), ("complete", 7, len(raw)))

    def test_default_is_noop_and_does_not_create_results(self):
        with patch.dict(os.environ, {}, clear=True), SHARD.NativeJSONCapture("client") as capture:
            capture.write(b"raw\n")
            capture.test_exit = 0
            self.assertIsNone(capture.stream)

    @unittest.skipUnless(os.name == "posix", "requires file-size limits")
    def test_final_bytes_match_real_files_after_write_or_close_failure(self):
        script = '''import importlib.util,json,os,pathlib,resource,signal,sys
spec=importlib.util.spec_from_file_location("shard",sys.argv[1])
shard=importlib.util.module_from_spec(spec);spec.loader.exec_module(shard)
signal.signal(signal.SIGXFSZ,signal.SIG_IGN)
resource.setrlimit(resource.RLIMIT_FSIZE,(4096,4096))
with shard.NativeJSONCapture("client") as capture:
    for size in json.loads(sys.argv[2]): capture.write(b"x"*size)
    capture.test_exit=7
root=pathlib.Path(os.environ["PD_NATIVE_JSON_DIR"])
print(json.dumps({"status":json.loads((root/"client.status.json").read_text()),"actual":(root/"client.jsonl").stat().st_size}))
'''
        for chunks in ([4000, 4000], [10000]):
            with self.subTest(chunks=chunks), tempfile.TemporaryDirectory() as directory:
                result = subprocess.run([sys.executable, "-c", script, str(Path(SHARD.__file__)), json.dumps(chunks)], env=dict(os.environ, PD_NATIVE_JSON_DIR=directory), stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=5)
                self.assertEqual(result.returncode, 0, result.stderr)
                observed = json.loads(result.stdout)
                self.assertEqual(observed["actual"], 4096)
                self.assertEqual(observed["status"]["bytes"], observed["actual"])
                self.assertEqual((observed["status"]["state"], observed["status"]["test_exit"]), ("incomplete", 7))

    def test_final_size_mismatch_is_incomplete_even_for_valid_json_prefix(self):
        prefix = b'{"Action":"fail","Package":"example/a","Test":"TestA"}\n'
        suffix = b'{"Action":"fail","Package":"example/b","Test":"TestB"}\n'
        raw = prefix + suffix
        for retained in (None, 0, len(prefix)):
            for code in (0, 7):
                for capped in (False, True):
                    with self.subTest(retained=retained, test_exit=code, capped=capped), tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {"PD_NATIVE_JSON_DIR": directory}), patch.object(SHARD.os, "write") as warning:
                        path = Path(directory) / "client.jsonl"
                        with SHARD.NativeJSONCapture("client", limit=len(raw)) as capture:
                            capture.write(prefix)
                            capture.write(suffix)
                            if capped:
                                capture.write(b"over cap")
                            capture.stream.flush()
                            if retained is not None:
                                with path.open("r+b") as artifact:
                                    artifact.truncate(retained)
                            capture.test_exit = code
                        status = json.loads(path.with_name("client.status.json").read_text())
                        actual = raw if retained is None else raw[:retained]
                        self.assertEqual(path.read_bytes(), actual)
                        for line in actual.splitlines():
                            json.loads(line)
                        self.assertEqual((status["bytes"], status["test_exit"]), (len(actual), code))
                        incomplete = capped or retained is not None
                        self.assertEqual(status["state"], "incomplete" if incomplete else "complete")
                        if capped:
                            self.assertEqual(status["error"], "capture write failed: per-module capture limit exceeded")
                        elif retained is not None:
                            self.assertEqual(status["error"], "capture size mismatch: expected " + str(len(raw)) + " bytes, got " + str(retained))
                        else:
                            self.assertIsNone(status["error"])
                        self.assertEqual(warning.call_count, int(incomplete))

    def test_unobservable_final_size_is_unknown_and_incomplete(self):
        original_stat = Path.stat
        def stat(path, *args, **kwargs):
            if path.name == "client.jsonl":
                raise PermissionError("injected stat failure")
            return original_stat(path, *args, **kwargs)
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {"PD_NATIVE_JSON_DIR": directory}), patch.object(Path, "stat", stat):
            with SHARD.NativeJSONCapture("client") as capture:
                capture.write(b"raw\n")
                capture.test_exit = 7
            status = json.loads((Path(directory) / "client.status.json").read_text())
        self.assertIsNone(status["bytes"])
        self.assertEqual((status["state"], status["test_exit"]), ("incomplete", 7))
        self.assertIn("size", status["error"])

    def test_cap_is_visible_and_incomplete(self):
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {"PD_NATIVE_JSON_DIR": directory}), patch.object(SHARD.os, "write") as warning:
            with SHARD.NativeJSONCapture("tools", limit=1) as capture:
                capture.write(b"more than cap\n")
                capture.test_exit = 0
            status = json.loads((Path(directory) / "tools.status.json").read_text())
            self.assertEqual(status["state"], "incomplete")
            self.assertEqual(status["test_exit"], 0)
            warning.assert_called_once_with(2, b"WARNING: incomplete native Go JSON: capture write failed: per-module capture limit exceeded\n")

    def test_early_exception_stays_incomplete(self):
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {"PD_NATIVE_JSON_DIR": directory}):
            with self.assertRaises(KeyboardInterrupt):
                with SHARD.NativeJSONCapture("client"):
                    raise KeyboardInterrupt()
            status = json.loads((Path(directory) / "client.status.json").read_text())
            self.assertEqual((status["state"], status["test_exit"]), ("incomplete", None))

    def test_existing_capture_is_never_overwritten(self):
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {"PD_NATIVE_JSON_DIR": directory}), contextlib.redirect_stderr(io.StringIO()):
            path = Path(directory) / "client.jsonl"
            path.write_text("old result")
            with SHARD.NativeJSONCapture("client") as capture:
                capture.write(b"replacement")
                capture.test_exit = 0
            self.assertEqual(path.read_text(), "old result")
            status = json.loads(path.with_name("client.status.json").read_text())
            self.assertEqual(status["state"], "incomplete")
            self.assertIsNone(status["bytes"], "a rejected stale artifact is not owned by this capture")

    def test_open_failure_never_replaces_test_status(self):
        with tempfile.TemporaryDirectory() as directory, patch.object(SHARD.os, "write") as warning:
            path = Path(directory) / "not-a-directory"
            path.write_text("file")
            with patch.dict(os.environ, {"PD_NATIVE_JSON_DIR": str(path)}), SHARD.NativeJSONCapture("client") as capture:
                capture.write(b"raw")
                capture.test_exit = 7
            self.assertEqual(capture.test_exit, 7)
            warning.assert_called_once()
            self.assertEqual(warning.call_args[0][0], 2)
            self.assertIn(b"incomplete", warning.call_args[0][1])

    def test_disk_write_and_close_errors_are_incomplete(self):
        class BrokenFile:
            def write(self, _):
                raise OSError("disk full")
            def close(self):
                raise OSError("close failed")
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {"PD_NATIVE_JSON_DIR": directory}), patch.object(SHARD, "open", return_value=BrokenFile(), create=True), contextlib.redirect_stderr(io.StringIO()):
            with SHARD.NativeJSONCapture("tools") as capture:
                capture.write(b"raw")
                capture.test_exit = 7
            status = json.loads((Path(directory) / "tools.status.json").read_text())
            self.assertEqual((status["state"], status["test_exit"]), ("incomplete", 7))

    def test_close_failure_alone_is_not_complete(self):
        class CloseFailure:
            def write(self, _):
                pass
            def close(self):
                raise OSError("flush failed on close")
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {"PD_NATIVE_JSON_DIR": directory}), patch.object(SHARD, "open", return_value=CloseFailure(), create=True), contextlib.redirect_stderr(io.StringIO()):
            with SHARD.NativeJSONCapture("client") as capture:
                capture.write(b"raw\n")
                capture.test_exit = 0
            status = json.loads((Path(directory) / "client.status.json").read_text())
            self.assertEqual(status["state"], "incomplete")
            self.assertIn("close failed", status["error"])

    def test_cached_skipped_passed_results_keep_original_output(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "tools").mkdir()
            replay = root / "replay.py"
            events = [{"Action": "pass", "Package": "github.com/tikv/pd/tools/a", "Test": "TestA", "Elapsed": 1}, {"Action": "skip", "Package": "github.com/tikv/pd/tools/a", "Test": "TestSkip"}, {"Action": "output", "Package": "github.com/tikv/pd/tools/a", "Output": "ok github.com/tikv/pd/tools/a (cached)\n"}]
            replay.write_text("import sys\nfor line in " + repr([json.dumps(event) + "\n" for event in events]) + ": sys.stdout.write(line)\n")
            with patch.dict(os.environ, {"PD_NATIVE_JSON_DIR": str(root / "artifacts")}), contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(SHARD.run_native_tests([sys.executable, str(replay)], root / "tools", dict(os.environ)), 0)

    @unittest.skipUnless(os.name == "posix", "requires POSIX pipes and file-size limits")
    def test_broken_stderr_never_prevents_native_tests_or_changes_exit(self):
        script = '''import errno, importlib.util, json, os, pathlib, resource, signal, sys
from unittest.mock import patch
spec = importlib.util.spec_from_file_location("native_go_test", sys.argv[1])
shard = importlib.util.module_from_spec(spec)
spec.loader.exec_module(shard)
stage, stderr_mode, directory, replay = sys.argv[2:]
reached, warnings, warning_errors = [], [], []
class ArtifactFile:
    def write(self, raw):
        reached.append("write")
        if stage == "write":
            raise OSError("artifact write failed")
    def close(self):
        reached.append("close")
        if stage == "close":
            raise OSError("artifact close failed")
def artifact_open(*args, **kwargs):
    reached.append("open")
    if stage == "open":
        raise OSError("artifact open failed")
    return ArtifactFile()
original_write = os.write
def warning_write(fd, raw):
    warnings.append(raw.decode("utf-8"))
    try:
        return original_write(fd, raw)
    except OSError as error:
        warning_errors.append(errno.errorcode[error.errno])
        raise
if stderr_mode == "full":
    signal.signal(signal.SIGXFSZ, signal.SIG_IGN)
    resource.setrlimit(resource.RLIMIT_FSIZE, (65536, 65536))
with patch.object(shard, "open", side_effect=artifact_open, create=True), patch.object(shard.os, "write", side_effect=warning_write):
    result = shard.run_native_tests([sys.executable, replay], pathlib.Path(directory), dict(os.environ))
status = json.loads((pathlib.Path(os.environ["PD_NATIVE_JSON_DIR"])/"client.status.json").read_text())
print(json.dumps({"reached":reached,"warnings":warnings,"warning_errors":warning_errors,"status":status}),flush=True)
raise SystemExit(result)
'''
        for stage in ("open", "write", "close"):
            for stderr_mode in ("pipe", "full"):
                for code in (0, 7):
                    with self.subTest(stage=stage, stderr=stderr_mode, test_exit=code), tempfile.TemporaryDirectory() as directory:
                        root = Path(directory)
                        (root / "client").mkdir()
                        replay = root / "replay.py"
                        marker = root / "started"
                        replay.write_text("from pathlib import Path\nPath(" + repr(str(marker)) + ").write_text('1')\nprint('{\"Action\":\"pass\",\"Package\":\"example/client\"}')\nraise SystemExit(" + str(code) + ")\n")
                        environment = dict(os.environ, PD_NATIVE_JSON_DIR=str(root / "artifacts"))
                        if stderr_mode == "pipe":
                            reader, writer = os.pipe()
                            os.close(reader)
                            stderr = os.fdopen(writer, "wb")
                        else:
                            stderr = tempfile.TemporaryFile()
                            stderr.write(b"x" * 65536)
                            stderr.flush()
                        with stderr:
                            result = subprocess.run([sys.executable, "-c", script, str(Path(SHARD.__file__)), stage, stderr_mode, str(root / "client"), str(replay)], env=environment, stdout=subprocess.PIPE, stderr=stderr, timeout=10)
                        self.assertTrue(marker.exists(), "artifact warning prevented test startup")
                        self.assertEqual(result.returncode, code, result.stdout)
                        observed = json.loads(result.stdout)
                        expected_error = "capture " + stage + " failed: artifact " + stage + " failed"
                        self.assertIn(stage, observed["reached"])
                        self.assertEqual(observed["warnings"], ["WARNING: incomplete native Go JSON: " + expected_error + "\n"])
                        self.assertEqual(observed["warning_errors"], ["EFBIG" if stderr_mode == "full" else "EPIPE"])
                        self.assertEqual(observed["status"]["error"], expected_error)
                        self.assertEqual((observed["status"]["state"], observed["status"]["test_exit"]), ("incomplete", code))

    def test_output_buffer_is_bounded_after_capture_failure(self):
        class Sink:
            def write(self, message):
                return len(message)
            def flush(self):
                pass
        for capture_mode in ("complete", "capped", "open-error"):
            with self.subTest(capture=capture_mode), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                module = root / "client"
                module.mkdir()
                capture_dir = root / "capture"
                if capture_mode == "open-error":
                    capture_dir.write_text("not a directory")
                original_capture = SHARD.NativeJSONCapture
                def capture(module):
                    return original_capture(module, limit=1 if capture_mode == "capped" else 128 << 20)
                def lines():
                    for index in range(4096):
                        yield (json.dumps({"Action": "output", "Package": "example/client", "Test": "Test" + str(index % 8), "Output": "x" * 1024 + "\n"}) + "\n").encode("utf-8")
                    for index in range(8):
                        yield (json.dumps({"Action": "fail", "Package": "example/client", "Test": "Test" + str(index)}) + "\n").encode("utf-8")
                with patch.dict(os.environ, {"PD_NATIVE_JSON_DIR": str(capture_dir)}), patch.object(SHARD, "NativeJSONCapture", side_effect=capture), patch.object(SHARD, "OUTPUT_LIMIT", 64 << 10, create=True), patch.object(SHARD.subprocess, "Popen") as popen, contextlib.redirect_stdout(Sink()), contextlib.redirect_stderr(io.StringIO()):
                    process = popen.return_value.__enter__.return_value
                    process.stdout = replay_pipe(lines())
                    process.wait.return_value = 7
                    tracemalloc.start()
                    try:
                        SHARD.run_native_tests(["go", "test"], module, dict(os.environ))
                        _, peak = tracemalloc.get_traced_memory()
                    finally:
                        tracemalloc.stop()
                self.assertLess(peak, 1 << 20, "output kept growing after the buffer/capture limit")

    def test_overflow_streams_every_diagnostic_once_before_test_finishes(self):
        events = [
            {"Action": "output", "Package": "example/a", "Test": "TestA", "Output": "first diagnostic\n"},
            {"Action": "output", "Package": "example/b", "Test": "TestB", "Output": "second diagnostic\n"},
            {"Action": "output", "Package": "example/a", "Test": "TestA", "Output": "third diagnostic\n"},
        ]
        output = io.StringIO()
        def lines():
            for event in events:
                yield (json.dumps(event) + "\n").encode("utf-8")
            self.assertEqual(output.getvalue(), "first diagnostic\nsecond diagnostic\nthird diagnostic\n")
            yield (json.dumps({"Action": "fail", "Package": "example/a", "Test": "TestA"}) + "\n").encode("utf-8")
            yield (json.dumps({"Action": "pass", "Package": "example/b", "Test": "TestB"}) + "\n").encode("utf-8")
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {}, clear=True), patch.object(SHARD, "OUTPUT_LIMIT", 20, create=True), patch.object(SHARD.subprocess, "Popen") as popen, contextlib.redirect_stdout(output):
            process = popen.return_value.__enter__.return_value
            process.stdout = replay_pipe(lines())
            process.wait.return_value = 7
            SHARD.run_native_tests(["go", "test"], Path(directory), dict(os.environ))
        self.assertEqual(output.getvalue(), "first diagnostic\nsecond diagnostic\nthird diagnostic\n")

    def test_signal_handlers_are_restored_on_normal_and_exceptional_exit(self):
        handlers = {number: signal.getsignal(number) for number in (signal.SIGINT, signal.SIGTERM)}
        for failure in ("none", "launch", "read"):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {}, clear=True), patch.object(SHARD.subprocess, "Popen") as popen:
                process = popen.return_value.__enter__.return_value
                process.stdout = replay_pipe(())
                process.wait.return_value = 0
                if failure == "launch":
                    popen.side_effect = OSError("cannot launch test")
                if failure == "read":
                    def broken_output():
                        raise OSError("cannot read test output")
                        yield
                    process.stdout = replay_pipe(broken_output())
                if failure == "none":
                    self.assertEqual(SHARD.run_native_tests(["go", "test"], Path(directory), {}), 0)
                else:
                    with self.assertRaises(OSError):
                        SHARD.run_native_tests(["go", "test"], Path(directory), {})
                self.assertEqual({number: signal.getsignal(number) for number in handlers}, handlers)

    def test_live_cr_banner_is_visible_before_child_exit(self):
        for prefix in (b"banner\rx", b"banner\nx"):
            with self.subTest(prefix=prefix), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                (root / "client").mkdir()
                child = root / "live.py"
                child.write_text("import sys\nsys.stdout.buffer.write(" + repr(prefix) + ")\nsys.stdout.buffer.flush()\nsys.stdin.buffer.readline()\nsys.stdout.buffer.write(b'\\ntail\\n')\nsys.stdout.buffer.flush()\n")
                environment = dict(os.environ, PD_NATIVE_JSON_DIR=str(root / "capture"))
                with subprocess.Popen([sys.executable, str(Path(SHARD.__file__)), "client", "--", sys.executable, str(child)], cwd=root / "client", env=environment, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as process:
                    try:
                        visible = bool(select.select([process.stdout], [], [], 3)[0])
                        first = os.read(process.stdout.fileno(), len(b"banner\n")) if visible else b""
                        still_running = process.poll() is None
                        rest, error = process.communicate(input=b"continue\n", timeout=5)
                        self.assertEqual(process.returncode, 0, error)
                        self.assertTrue(visible, "CR banner waited for LF/EOF instead of being displayed live")
                        self.assertEqual(first, b"banner\n")
                        self.assertTrue(still_running)
                        self.assertEqual(first + rest, b"banner\nx\ntail\n")
                        self.assertEqual((root / "capture/client.jsonl").read_bytes(), prefix + b"\ntail\n")
                    finally:
                        if process.poll() is None:
                            process.kill()
                            process.communicate(timeout=5)

    def test_capture_reads_bounded_chunks_before_decoding(self):
        sizes = []
        original_capture = SHARD.NativeJSONCapture
        class Capture(original_capture):
            def write(self, raw):
                sizes.append(len(raw))
                return super().write(raw)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "client").mkdir()
            raw = b"x" * (3 * io.DEFAULT_BUFFER_SIZE) + b"\n"
            replay = root / "replay.py"
            replay.write_text("import sys\nsys.stdout.buffer.write(" + repr(raw) + ")\n")
            with patch.dict(os.environ, {"PD_NATIVE_JSON_DIR": str(root / "capture")}), patch.object(SHARD, "NativeJSONCapture", Capture), contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(SHARD.run_native_tests([sys.executable, str(replay)], root / "client", dict(os.environ)), 0)
            self.assertGreater(len(sizes), 1)
            self.assertLessEqual(max(sizes), io.DEFAULT_BUFFER_SIZE)
            self.assertEqual((root / "capture/client.jsonl").read_bytes(), raw)

    def test_utf8_and_crlf_decode_across_raw_chunks(self):
        raw = b"banner\r" + json.dumps({"Action": "output", "Package": "example/client", "Output": "caf\u00e9\n"}, ensure_ascii=False).encode("utf-8") + b"\r\n"
        accent = raw.index(b"\xc3\xa9")
        cuts = [0, len(b"banner\r"), accent + 1, len(raw) - 1, len(raw)]
        chunks = [raw[start:end] for start, end in zip(cuts, cuts[1:])]
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {"PD_NATIVE_JSON_DIR": directory}), patch.object(SHARD.subprocess, "Popen") as popen, contextlib.redirect_stdout(io.StringIO()) as output:
            process = popen.return_value.__enter__.return_value
            process.stdout = replay_pipe(chunks)
            process.wait.return_value = 0
            self.assertEqual(SHARD.run_native_tests(["go", "test"], Path(directory) / "client", dict(os.environ)), 0)
            self.assertEqual(output.getvalue(), "banner\ncaf\u00e9\n")
            self.assertEqual((Path(directory) / "client.jsonl").read_bytes(), raw)

    def test_capture_preserves_raw_line_endings_before_text_normalization(self):
        message = "assertion caf\u00e9\u0085detail\n"
        events = [
            {"Action": "output", "Package": "example/client", "Test": "TestA", "Output": message},
            {"Action": "fail", "Package": "example/client", "Test": "TestA"},
            {"Action": "output", "Package": "example/client", "Output": "FAIL package\n"},
        ]
        for ending in (b"\n", b"\r\n", b"\r"):
            with self.subTest(ending=ending), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                (root / "client").mkdir()
                raw = ending.join([b"launcher banner"] + [json.dumps(event, ensure_ascii=False).encode("utf-8") for event in events]) + ending
                replay = root / "replay.py"
                replay.write_text("import sys\nsys.stdout.buffer.write(" + repr(raw) + ")\nraise SystemExit(7)\n")
                output = io.StringIO()
                with patch.dict(os.environ, {"PD_NATIVE_JSON_DIR": str(root / "capture")}), contextlib.redirect_stdout(output):
                    result = SHARD.run_native_tests([sys.executable, str(replay)], root / "client", dict(os.environ))
                self.assertEqual(result, 7)
                self.assertEqual((root / "capture/client.jsonl").read_bytes(), raw)
                self.assertEqual(json.loads((root / "capture/client.status.json").read_text())["bytes"], len(raw))
                self.assertEqual(output.getvalue(), "launcher banner\n" + message + "FAIL package\n")

    def test_invalid_launcher_bytes_only_replace_display_not_raw_or_exit(self):
        raw = b'caf\xe9\r\n' + b'{"Action":"output","Package":"example/client","Output":"valid event\\n"}\n'
        for code in (0, 7):
            with self.subTest(child_exit=code), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                (root / "client").mkdir()
                replay = root / "replay.py"
                replay.write_text("import sys\nsys.stdout.buffer.write(" + repr(raw) + ")\nraise SystemExit(" + str(code) + ")\n")
                result = subprocess.run([sys.executable, str(Path(SHARD.__file__)), "client", "--", sys.executable, str(replay)], cwd=root / "client", env=dict(os.environ, PD_NATIVE_JSON_DIR=str(root / "capture")), stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=5)
                self.assertEqual(result.returncode, code, result.stderr)
                self.assertEqual(result.stdout.decode("utf-8"), "caf\ufffd\nvalid event\n")
                self.assertEqual((root / "capture/client.jsonl").read_bytes(), raw)
                status = json.loads((root / "capture/client.status.json").read_text())
                self.assertEqual((status["state"], status["test_exit"], status["bytes"]), ("complete", code, len(raw)))

    def test_non_event_launcher_json_passes_through_before_valid_events(self):
        values = [None, True, 2.5, [], [1], {}, {"launcher": "ready"}, {"Action": []}, {"Action": "launcher"}]
        for field in ("Package", "Test", "Output"):
            for value in (None, True, 1, [], {}, "\udcff"):
                values.append({"Action": "output", "Package": "example/client", "Test": "TestA", "Output": "invalid event", field: value})
        noise = ("\r\n".join(json.dumps(value) for value in values) + "\r\n").encode()
        valid = b'{"Action":"output","Package":"example/client","Test":"TestA","Output":"valid diagnostic\\n"}\n{"Action":"fail","Package":"example/client","Test":"TestA"}\n'
        raw = noise + valid
        for code in (0, 7):
            with self.subTest(child_exit=code), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                (root / "client").mkdir()
                replay = root / "replay.py"
                replay.write_text("import sys\nsys.stdout.buffer.write(" + repr(raw) + ")\nraise SystemExit(" + str(code) + ")\n")
                result = subprocess.run([sys.executable, str(Path(SHARD.__file__)), "client", "--", sys.executable, str(replay)], cwd=root / "client", env=dict(os.environ, PD_NATIVE_JSON_DIR=str(root / "capture")), stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=5)
                self.assertEqual(result.returncode, code, result.stderr)
                self.assertEqual(result.stdout, noise.replace(b"\r\n", b"\n") + b"valid diagnostic\n")
                self.assertEqual(result.stderr, b"")
                self.assertEqual((root / "capture/client.jsonl").read_bytes(), raw)
                status = json.loads((root / "capture/client.status.json").read_text())
                self.assertEqual((status["state"], status["test_exit"], status["bytes"]), ("complete", code, len(raw)))

    def test_native_json_is_utf8_even_with_an_ascii_locale(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "client").mkdir()
            replay = root / "replay.py"
            raw = (json.dumps({"Action": "output", "Package": "example/client", "Output": "caf\u00e9 \u4e2d\u6587\n"}, ensure_ascii=False) + "\n").encode("utf-8")
            replay.write_text("import sys\nsys.stdout.buffer.write(" + repr(raw) + ")\n")
            environment = dict(os.environ, PD_NATIVE_JSON_DIR=str(root / "capture"), LC_ALL="C", PYTHONUTF8="0", PYTHONCOERCECLOCALE="0")
            environment.pop("PYTHONIOENCODING", None)
            result = subprocess.run([sys.executable, str(Path(SHARD.__file__)), "client", "--", sys.executable, str(replay)], cwd=root / "client", env=environment, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=5)
            self.assertEqual(result.returncode, 0, result.stderr.decode("utf-8", "replace"))
            self.assertEqual(result.stdout.decode("utf-8"), "caf\u00e9 \u4e2d\u6587\n")
            self.assertEqual((root / "capture/client.jsonl").read_bytes(), raw)


class ReleaseMakefileTests(unittest.TestCase):
    @unittest.skipUnless(os.name == "posix", "requires POSIX pipes and signals")
    def test_final_diagnostics_preserve_exit_with_draining_closed_and_stalled_pipes(self):
        diagnostic = ("pending caf\u00e9 \u4e2d\u6587\n" * 8000).encode()
        raw = (json.dumps({"Action": "output", "Package": "example/client", "Test": "TestPending", "Output": diagnostic.decode()}) + "\r\n").encode()
        for mode in ("draining", "closed", "nonblocking", "SIGINT", "SIGTERM"):
            for code in (0, 7):
                # Exit zero has no pending flush unless it was interrupted earlier.
                if mode.startswith("SIG") and code == 0:
                    continue
                with self.subTest(mode=mode, child_exit=code), tempfile.TemporaryDirectory() as directory, contextlib.ExitStack() as cleanup:
                    root = Path(directory)
                    (root / "client").mkdir()
                    child = root / "finished.py"
                    child.write_text("import sys\nsys.stdout.buffer.write(" + repr(raw) + ")\nraise SystemExit(" + str(code) + ")\n")
                    reader, writer = os.pipe()
                    sink = cleanup.enter_context(os.fdopen(writer, "wb"))
                    if mode == "closed":
                        os.close(reader)
                    else:
                        cleanup.callback(os.close, reader)
                    if mode == "nonblocking":
                        os.set_blocking(writer, False)
                        while True:
                            try:
                                os.write(writer, b"x" * 4096)
                            except BlockingIOError:
                                break
                    blocking = os.get_blocking(writer)
                    process = subprocess.Popen([sys.executable, str(Path(SHARD.__file__)), "client", "--", sys.executable, str(child)], cwd=root / "client", env=dict(os.environ, PD_NATIVE_JSON_DIR=str(root / "capture")), stdout=writer, stderr=subprocess.PIPE)
                    def reap():
                        if process.poll() is None:
                            process.kill()
                        process.communicate(timeout=5)
                    cleanup.callback(reap)
                    if mode == "draining":
                        # Close our duplicate so EOF proves the runner exited too.
                        sink.close()
                        # The shared descriptor is checked in the other modes.
                        received = bytearray()
                        while select.select([reader], [], [], 5)[0]:
                            chunk = os.read(reader, 8192)
                            if not chunk:
                                break
                            received.extend(chunk)
                        else:
                            self.fail("final diagnostics did not finish")
                        self.assertEqual(bytes(received), diagnostic if code else b"")
                    elif mode.startswith("SIG"):
                        self.assertTrue(select.select([reader], [], [], 5)[0], "final diagnostics never reached the real pipe")
                        self.assertEqual(os.read(reader, 1), diagnostic[:1])
                        self.assertEqual(os.get_blocking(writer), blocking, "do not change shared-fd mode during final output")
                        process.send_signal(getattr(signal, mode))
                    try:
                        _, error = process.communicate(timeout=5)
                    except subprocess.TimeoutExpired:
                        self.fail("signal did not interrupt the stalled final diagnostic write")
                    self.assertEqual(process.returncode, code, error)
                    self.assertEqual(error, b"", "failed final output must not retry at interpreter shutdown")
                    if mode != "draining":
                        self.assertEqual(os.get_blocking(writer), blocking, "do not change the parent's shared open-file description")
                    self.assertEqual((root / "capture/client.jsonl").read_bytes(), raw)
                    status = json.loads((root / "capture/client.status.json").read_text())
                    self.assertEqual((status["state"], status["test_exit"], status["bytes"]), ("complete", code, len(raw)))

    def test_launch_time_signals_reach_the_real_child_before_binding(self):
        original_popen = subprocess.Popen
        for phase in ("constructor", "context-entry", "read-loop"):
            for signum in (signal.SIGINT, signal.SIGTERM):
                for code in (None, 0, 1, 7):
                    with self.subTest(phase=phase, signal=signum, child_exit=code), tempfile.TemporaryDirectory() as directory, contextlib.ExitStack() as cleanup:
                        root = Path(directory)
                        (root / "client").mkdir()
                        reader, writer = os.pipe()
                        cleanup.callback(os.close, reader)
                        cleanup.callback(os.close, writer)
                        children, forwarded = [], []
                        def reap_children():
                            for process in children:
                                if process.poll() is None:
                                    process.kill()
                                process.wait(timeout=5)
                                process.stdout.close()
                        cleanup.callback(reap_children)
                        handlers = {number: signal.getsignal(number) for number in (signal.SIGINT, signal.SIGTERM)}
                        def unhandled(number, frame):
                            for child in children:
                                if child.poll() is None:
                                    child.kill()
                            raise AssertionError("native runner did not handle cancellation")
                        for number, handler in handlers.items():
                            cleanup.callback(signal.signal, number, handler)
                            signal.signal(number, unhandled)
                        child = root / "quiet.py"
                        action = "signal.SIG_DFL" if code is None else "lambda *args: sys.exit(" + str(code) + ")"
                        child.write_text("import os,signal,sys,time\nsignal.signal(" + str(int(signum)) + "," + action + ")\nos.write(" + str(writer) + ",b'1')\nos.close(" + str(writer) + ")\ntime.sleep(10)\n")

                        class ReadBoundary:
                            def __init__(self, stream):
                                self.stream = stream
                                self.signalled = False
                            def read1(self, size):
                                if not self.signalled:
                                    self.signalled = True
                                    os.kill(os.getpid(), signum)
                                return self.stream.read1(size)
                            def close(self):
                                self.stream.close()

                        class LaunchBoundary(original_popen):
                            def __init__(self, *args, **kwargs):
                                super().__init__(*args, pass_fds=(writer,), **kwargs)
                                children.append(self)
                                if not select.select([reader], [], [], 5)[0] or os.read(reader, 1) != b"1":
                                    raise AssertionError("real child did not become ready")
                                if phase == "constructor":
                                    os.kill(os.getpid(), signum)
                            def __enter__(self):
                                if phase == "context-entry":
                                    os.kill(os.getpid(), signum)
                                if phase == "read-loop":
                                    self.stdout = ReadBoundary(self.stdout)
                                return super().__enter__()
                            def send_signal(self, number):
                                forwarded.append(number)
                                return super().send_signal(number)

                        with patch.dict(os.environ, {"PD_NATIVE_JSON_DIR": str(root / "capture")}), patch.object(SHARD.subprocess, "Popen", LaunchBoundary):
                            result = SHARD.run_native_tests([sys.executable, str(child)], root / "client", dict(os.environ))
                        expected = -signum if code is None else code
                        self.assertEqual(result, expected)
                        self.assertEqual(forwarded, [signum], "signal was lost or forwarded twice")
                        self.assertEqual(len(children), 1)
                        self.assertEqual(children[0].poll(), expected, "helper returned with a live child")
                        status = json.loads((root / "capture/client.status.json").read_text())
                        self.assertEqual((status["state"], status["test_exit"]), ("incomplete", expected))
                        self.assertIn("signal " + str(int(signum)), status["error"])
                        self.assertTrue(all(signal.getsignal(number) is unhandled for number in handlers))

    def test_signal_fixture_setup_errors_restore_handlers_and_close_pipes(self):
        original_pipe, original_write, original_signal = os.pipe, Path.write_text, signal.signal
        for failure in ("fixture", "handler"):
            with self.subTest(failure=failure):
                handlers = {number: signal.getsignal(number) for number in (signal.SIGINT, signal.SIGTERM)}
                descriptors = []
                def pipe():
                    pair = original_pipe()
                    descriptors.extend(pair)
                    return pair
                def write(path, *args, **kwargs):
                    if failure == "fixture" and path.name == "quiet.py":
                        raise OSError("injected fixture setup failure")
                    return original_write(path, *args, **kwargs)
                def install(number, handler):
                    if failure == "handler" and number == signal.SIGTERM and getattr(handler, "__name__", "") == "unhandled":
                        raise OSError("injected handler setup failure")
                    return original_signal(number, handler)
                try:
                    result = unittest.TestResult()
                    with patch.object(os, "pipe", pipe), patch.object(Path, "write_text", write), patch.object(signal, "signal", install):
                        self.__class__("test_launch_time_signals_reach_the_real_child_before_binding").run(result)
                    self.assertEqual(len(result.errors), 24)
                    self.assertTrue(all("injected " + failure + " setup failure" in error for _, error in result.errors))
                    self.assertEqual({number: signal.getsignal(number) for number in handlers}, handlers)
                    for descriptor in descriptors:
                        with self.assertRaises(OSError):
                            os.fstat(descriptor)
                finally:
                    for number, handler in handlers.items():
                        original_signal(number, handler)
                    for descriptor in descriptors:
                        with contextlib.suppress(OSError):
                            os.close(descriptor)

    def test_finalization_signals_respect_the_status_commit_boundary(self):
        original_stat, original_dump, original_replace = Path.stat, json.dump, os.replace
        original_signal, original_unlink = signal.signal, os.unlink
        original_mask, original_temporary = signal.pthread_sigmask, tempfile.NamedTemporaryFile
        raw = b'{"Action":"output","Package":"example/client","Test":"TestPending","Output":"nonempty diagnostic\\n"}\r\n'
        phases = ("stat", "serialize", "staged", "pending", "replace", "after-replace", "cleanup", "handoff")
        for phase in phases:
            for signum in (signal.SIGINT, signal.SIGTERM):
                for child_exit in (0, 7):
                    with self.subTest(phase=phase, signal=signum, child_exit=child_exit), tempfile.TemporaryDirectory() as directory:
                        root = Path(directory)
                        (root / "client").mkdir()
                        child = root / "finished.py"
                        child.write_text("import sys\nsys.stdout.buffer.write(" + repr(raw) + ")\nraise SystemExit(" + str(child_exit) + ")\n")
                        numbers = (signal.SIGINT, signal.SIGTERM)
                        previous = {number: signal.getsignal(number) for number in numbers}
                        previous_mask = original_mask(signal.SIG_BLOCK, set())
                        # A caller's unrelated blocked signal must survive the commit.
                        original_mask(signal.SIG_BLOCK, {signal.SIGUSR1})
                        expected_mask = previous_mask | {signal.SIGUSR1}
                        def unhandled(number, frame):
                            raise AssertionError("cancellation handler ended before final I/O")
                        for number in numbers:
                            original_signal(number, unhandled)
                        triggered, snapshots = [], []
                        staged = [None]
                        def protected():
                            self.assertTrue(all(signal.getsignal(number) is not unhandled for number in numbers))
                        class ProtectedOutput(io.StringIO):
                            def write(self, message):
                                protected()
                                return super().write(message)
                            def flush(self):
                                protected()
                                return super().flush()
                        def interrupt():
                            if not triggered:
                                protected()
                                triggered.append(True)
                                os.kill(os.getpid(), signum)
                        def stat(path, *args, **kwargs):
                            if phase == "stat" and path.name == "client.jsonl":
                                interrupt()
                            return original_stat(path, *args, **kwargs)
                        def dump(value, stream, *args, **kwargs):
                            staged[0] = value
                            result = original_dump(value, stream, *args, **kwargs)
                            if phase == "serialize" and value["test_exit"] == child_exit:
                                interrupt()
                            return result
                        @contextlib.contextmanager
                        def temporary(*args, **kwargs):
                            with original_temporary(*args, **kwargs) as stream:
                                yield stream
                            if phase == "staged" and staged[0]["test_exit"] == child_exit:
                                interrupt()
                        def mask(how, signals):
                            result = original_mask(how, signals)
                            if phase == "pending" and how == signal.SIG_BLOCK and staged[0] and staged[0]["test_exit"] == child_exit:
                                interrupt()
                            return result
                        def replace(source, destination):
                            protected()
                            value = json.loads(Path(source).read_text())
                            if value["state"] == "complete":
                                self.assertTrue(set(numbers) <= original_mask(signal.SIG_BLOCK, set()), "both cancellation signals must stay blocked through publication")
                            if value["test_exit"] == child_exit and phase == "replace":
                                interrupt()
                            result = original_replace(source, destination)
                            snapshots.append(value)
                            if value["test_exit"] == child_exit and phase == "after-replace":
                                interrupt()
                            return result
                        def unlink(path, *args, **kwargs):
                            protected()
                            if phase == "cleanup" and snapshots and snapshots[-1]["test_exit"] == child_exit:
                                interrupt()
                            return original_unlink(path, *args, **kwargs)
                        def install(number, handler):
                            if phase == "handoff" and number == signum and handler is unhandled:
                                # Restoration itself performs no artifact/output I/O;
                                # the other handler may already have been restored.
                                self.assertIsNot(signal.getsignal(signum), unhandled)
                                triggered.append(True)
                                os.kill(os.getpid(), signum)
                            return original_signal(number, handler)
                        diagnostic_output = ProtectedOutput()
                        try:
                            with patch.dict(os.environ, {"PD_NATIVE_JSON_DIR": str(root / "capture")}), patch.object(Path, "stat", stat), patch.object(SHARD.json, "dump", dump), patch.object(SHARD.os, "replace", replace), patch.object(SHARD.os, "unlink", unlink), patch.object(SHARD.signal, "signal", install), patch.object(SHARD.signal, "pthread_sigmask", mask), patch.object(SHARD.tempfile, "NamedTemporaryFile", temporary), contextlib.redirect_stdout(diagnostic_output):
                                code = SHARD.run_native_tests([sys.executable, str(child)], root / "client", dict(os.environ))
                            self.assertEqual(triggered, [True])
                            self.assertEqual(code, child_exit)
                            status = json.loads((root / "capture/client.status.json").read_text())
                            cancelled = phase in ("stat", "serialize", "staged", "pending")
                            self.assertEqual(diagnostic_output.getvalue(), "nonempty diagnostic\n" if child_exit or cancelled else "")
                            self.assertEqual((status["state"], status["test_exit"], status["bytes"]), ("incomplete" if cancelled else "complete", child_exit, len(raw)))
                            self.assertEqual([value["state"] for value in snapshots], ["incomplete", status["state"]], "never publish complete and repair it later")
                            if cancelled:
                                self.assertIn("signal " + str(int(signum)), status["error"])
                            else:
                                self.assertIsNone(status["error"])
                            self.assertEqual((root / "capture/client.jsonl").read_bytes(), raw)
                            self.assertTrue(all(signal.getsignal(number) is unhandled for number in numbers))
                            self.assertEqual(original_mask(signal.SIG_BLOCK, set()), expected_mask)
                        finally:
                            original_mask(signal.SIG_SETMASK, previous_mask)
                            for number, handler in previous.items():
                                original_signal(number, handler)

    def test_cancelled_status_update_and_cleanup_keep_both_handlers_active(self):
        original_dump, original_replace = json.dump, os.replace
        original_temporary, original_unlink = tempfile.NamedTemporaryFile, os.unlink
        raw = b'{"Action":"output","Package":"example/client","Output":"retained bytes\\n"}\n'
        cases = [(stage, False) for stage in ("create", "serialize", "replace", "cleanup")]
        cases += [(stage, True) for stage in ("create", "serialize", "replace")]
        for stage, blocked in cases:
            for first in (signal.SIGINT, signal.SIGTERM):
                for child_exit in (0, 7):
                    with self.subTest(second_signal_stage=stage, writes_and_deletes_blocked=blocked, first_signal=first, child_exit=child_exit), tempfile.TemporaryDirectory() as directory:
                        root = Path(directory)
                        (root / "client").mkdir()
                        child = root / "finished.py"
                        child.write_text("import sys\nsys.stdout.buffer.write(" + repr(raw) + ")\nraise SystemExit(" + str(child_exit) + ")\n")
                        numbers = (signal.SIGINT, signal.SIGTERM)
                        previous = {number: signal.getsignal(number) for number in numbers}
                        def unhandled(number, frame):
                            raise AssertionError("second signal escaped the capture handlers")
                        for number in numbers:
                            signal.signal(number, unhandled)
                        cancelled, updating, second, snapshots = [], [], [], []
                        deny, denied_operations = [], []
                        def protected():
                            self.assertTrue(all(signal.getsignal(number) is not unhandled for number in numbers))
                        def inject_second():
                            if not second:
                                protected()
                                second.append(True)
                                os.kill(os.getpid(), numbers[1] if first == numbers[0] else numbers[0])
                                if blocked:
                                    deny.append(True)
                        def temporary(*args, **kwargs):
                            protected()
                            if cancelled:
                                updating.append(True)
                                if stage == "create":
                                    inject_second()
                            if deny:
                                denied_operations.append("create")
                                raise PermissionError(errno.EACCES, "injected status create denial")
                            return original_temporary(*args, **kwargs)
                        def dump(value, stream, *args, **kwargs):
                            protected()
                            if updating and stage == "serialize":
                                inject_second()
                            if deny:
                                denied_operations.append("serialize")
                                raise PermissionError(errno.EACCES, "injected status serialization denial")
                            result = original_dump(value, stream, *args, **kwargs)
                            if value["state"] == "complete" and not cancelled:
                                cancelled.append(True)
                                os.kill(os.getpid(), first)
                            return result
                        def replace(source, destination):
                            protected()
                            value = json.loads(Path(source).read_text())
                            if updating and stage == "replace":
                                inject_second()
                            if deny:
                                denied_operations.append("replace")
                                raise PermissionError(errno.EACCES, "injected status replace denial")
                            result = original_replace(source, destination)
                            snapshots.append(value)
                            return result
                        def unlink(path, *args, **kwargs):
                            protected()
                            if updating and stage == "cleanup":
                                inject_second()
                            if deny:
                                denied_operations.append("cleanup")
                                raise PermissionError(errno.EACCES, "injected status cleanup denial")
                            return original_unlink(path, *args, **kwargs)
                        try:
                            with patch.dict(os.environ, {"PD_NATIVE_JSON_DIR": str(root / "capture")}), patch.object(SHARD.tempfile, "NamedTemporaryFile", temporary), patch.object(SHARD.json, "dump", dump), patch.object(SHARD.os, "replace", replace), patch.object(SHARD.os, "unlink", unlink), patch.object(Path, "unlink", side_effect=AssertionError("must not rely on invalidating a published complete sidecar")), patch.object(SHARD.os, "write"), contextlib.redirect_stdout(io.StringIO()):
                                code = SHARD.run_native_tests([sys.executable, str(child)], root / "client", dict(os.environ))
                            self.assertEqual((cancelled, updating, second), ([True], [True], [True]))
                            self.assertEqual(code, child_exit)
                            status = json.loads((root / "capture/client.status.json").read_text())
                            self.assertEqual(status["state"], "incomplete")
                            self.assertTrue(all(value["state"] == "incomplete" for value in snapshots))
                            self.assertEqual((status["test_exit"], status["bytes"]), (None, 0) if blocked else (child_exit, len(raw)))
                            if blocked:
                                self.assertIn(stage, denied_operations)
                                self.assertIn("cleanup", denied_operations)
                            else:
                                self.assertEqual(status["error"], "interrupted by signal " + str(int(first)), "second signal must not overwrite the original interruption")
                            self.assertEqual((root / "capture/client.jsonl").read_bytes(), raw)
                            self.assertTrue(all(signal.getsignal(number) is unhandled for number in numbers))
                        finally:
                            for number, handler in previous.items():
                                signal.signal(number, handler)

    def test_failed_status_update_preserves_initial_incomplete(self):
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {"PD_NATIVE_JSON_DIR": directory}):
            capture = SHARD.NativeJSONCapture("client")
            capture.status()
            capture.test_exit = 7
            with patch.object(SHARD.tempfile, "NamedTemporaryFile", side_effect=OSError(errno.ENOSPC, "injected status write failure")), patch.object(Path, "unlink", side_effect=AssertionError("initial incomplete must remain")), patch.object(SHARD.os, "write") as warning:
                capture.status()
            self.assertEqual(capture.test_exit, 7)
            status = json.loads((Path(directory) / "client.status.json").read_text())
            self.assertEqual((status["state"], status["test_exit"]), ("incomplete", None))
            self.assertIn("status write failed", capture.error)
            warning.assert_called_once_with(2, ("WARNING: incomplete native Go JSON: " + capture.error + "\n").encode("utf-8"))

    def test_pending_signal_and_launch_error_restore_handlers(self):
        handlers = {number: signal.getsignal(number) for number in (signal.SIGINT, signal.SIGTERM)}
        def launch_error(*args, **kwargs):
            os.kill(os.getpid(), signal.SIGTERM)
            raise OSError("cannot launch child")
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {"PD_NATIVE_JSON_DIR": directory}), patch.object(SHARD.subprocess, "Popen", side_effect=launch_error):
            with self.assertRaises(OSError):
                SHARD.run_native_tests(["go", "test"], Path(directory), dict(os.environ))
            status = json.loads((Path(directory) / (Path(directory).name + ".status.json")).read_text())
            self.assertEqual((status["state"], status["test_exit"]), ("incomplete", None))
            self.assertIn("signal 15", status["error"])
        self.assertEqual({number: signal.getsignal(number) for number in handlers}, handlers)

    def test_handled_signals_still_mark_positive_child_exits_incomplete(self):
        for signum, code in ((signal.SIGINT, 1), (signal.SIGTERM, 7), (signal.SIGINT, 0)):
            with self.subTest(signal=signum, test_exit=code), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                (root / "client").mkdir()
                child = root / "handled.py"
                child.write_text("import json,signal,time\ndef stop(*args): raise SystemExit(" + str(code) + ")\nsignal.signal(signal.SIGINT,stop)\nsignal.signal(signal.SIGTERM,stop)\nprint(json.dumps({'Action':'output','Package':'example/client','Output':'ready\\n'}),flush=True)\ntime.sleep(10)\n")
                environment = dict(os.environ, PD_NATIVE_JSON_DIR=str(root / "capture"))
                with subprocess.Popen([sys.executable, str(Path(SHARD.__file__)), "client", "--", sys.executable, str(child)], cwd=root / "client", env=environment, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as process:
                    try:
                        self.assertTrue(select.select([process.stdout], [], [], 5)[0], "child never became ready")
                        self.assertEqual(process.stdout.readline(), b"ready\n")
                        process.send_signal(signum)
                        process.communicate(timeout=5)
                        self.assertEqual(process.returncode, code)
                    finally:
                        if process.poll() is None:
                            process.kill()
                            process.communicate()
                status = json.loads((root / "capture/client.status.json").read_text())
                self.assertEqual(status["state"], "incomplete")
                self.assertEqual(status["test_exit"], code)


    def test_cli_forwards_catchable_signals_without_hiding_interruption(self):
        for signum in (signal.SIGTERM, signal.SIGINT):
            with self.subTest(signal=signum), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                (root / "client").mkdir()
                child = root / "slow.py"
                child.write_text("import json,signal,time\nsignal.signal(signal.SIGINT,signal.SIG_DFL)\nprint(json.dumps({'Action':'output','Output':'ready\\n'}),flush=True)\ntime.sleep(10)\n")
                environment = dict(os.environ, PD_NATIVE_JSON_DIR=str(root / "capture"))
                with subprocess.Popen([sys.executable, str(Path(SHARD.__file__)), "client", "--", sys.executable, str(child)], cwd=root / "client", env=environment, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as process:
                    try:
                        self.assertTrue(select.select([process.stdout], [], [], 5)[0], "child never became ready")
                        self.assertEqual(process.stdout.readline(), b"ready\n")
                        process.send_signal(signum)
                        process.communicate(timeout=5)
                        self.assertEqual(process.returncode, 128 + signum)
                    finally:
                        if process.poll() is None:
                            process.kill()
                            process.communicate()

                state = json.loads((root / "capture/client.status.json").read_text())
                self.assertEqual(state["state"], "incomplete")
                self.assertEqual(state["test_exit"], -signum)

    def test_opt_in_preserves_both_module_arguments_environment_and_make_exit(self):
        source = Path(__file__).resolve().parent.parent
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "scripts").mkdir()
            shutil.copyfile(source / "scripts/native-go-test.py", root / "scripts/native-go-test.py")
            (root / "bin").mkdir()
            (root / "bin/python3").symlink_to(sys.executable)
            go = root / "bin/go"
            go.write_text("#!" + sys.executable + "\n" + '''import json,os,pathlib,sys
if sys.argv[1:]==['env','GOVERSION']:
    print('go1.27.3');raise SystemExit(0)
pathlib.Path(os.environ['GO_ARGS']).write_text(json.dumps({'args':sys.argv[1:],'cgo':os.getenv('CGO_ENABLED'),'toolchain':os.getenv('GOTOOLCHAIN')}))
if '-json' in sys.argv:
    pkg='github.com/tikv/pd/'+pathlib.Path.cwd().name+'/a'
    print(json.dumps({'Package':pkg,'Test':'TestA','Action':'fail'}))
    print(json.dumps({'Package':pkg,'Action':'fail'}))
else: print('original native stdout')
raise SystemExit(7)
''')
            go.chmod(0o700)
            for module in ("client", "tools"):
                directory = root / module
                directory.mkdir()
                shutil.copyfile(source / module / "Makefile", directory / "Makefile")
                environment = dict(os.environ, PATH=str(root / "bin") + os.pathsep + os.environ["PATH"], GO_ARGS=str(root / "args.json"))
                environment.pop("PD_NATIVE_JSON_DIR", None)
                original = subprocess.run(["make", "ci-test-job"], cwd=directory, env=environment, capture_output=True, text=True)
                before = json.loads((root / "args.json").read_text())
                self.assertEqual(before["cgo"], "1")
                self.assertNotIn("-json", before["args"])
                self.assertIn("original native stdout", original.stdout)
                environment["PD_NATIVE_JSON_DIR"] = str(root / ("captured-" + module))
                captured = subprocess.run(["make", "ci-test-job"], cwd=directory, env=environment, capture_output=True, text=True)
                after = json.loads((root / "args.json").read_text())
                self.assertEqual(after["args"], ["test", "-json", *before["args"][1:]])
                self.assertEqual(after["cgo"], before["cgo"])
                self.assertEqual(after["toolchain"], before["toolchain"])
                self.assertEqual(captured.returncode, original.returncode)
                status = json.loads((Path(environment["PD_NATIVE_JSON_DIR"]) / (module + ".status.json")).read_text())
                self.assertEqual(status["test_exit"], 7)
                self.assertEqual(status["state"], "complete")


if __name__ == "__main__":
    unittest.main()
