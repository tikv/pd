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
import importlib.util
import io
import json
import os
from pathlib import Path
import select
import signal
import subprocess
import sys
import tempfile
import tracemalloc
import unittest
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location("ci_shard", Path(__file__).with_name("ci-shard.py"))
SHARD = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(SHARD)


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
            self.assertEqual(result, (7, []))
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

    @unittest.skipUnless(os.name == "posix", "requires POSIX pipes and file-size limits")
    def test_broken_stderr_never_prevents_native_tests_or_changes_exit(self):
        # A subprocess also checks CPython's final flush, not just exception handling.
        script = '''import errno, importlib.util, json, os, pathlib, resource, signal, sys
from unittest.mock import patch
spec = importlib.util.spec_from_file_location("ci_shard", sys.argv[1])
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
    result, _ = shard.run_native_tests([sys.executable, replay], pathlib.Path(directory), dict(os.environ))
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
                        replay.write_text("from pathlib import Path\nPath(" + repr(str(marker)) + ").write_text('1')\nprint('{\"Action\":\"pass\",\"Package\":\"github.com/tikv/pd/client\"}')\nraise SystemExit(" + str(code) + ")\n")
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
                            result = subprocess.run(
                                [sys.executable, "-c", script, str(Path(SHARD.__file__)), stage, stderr_mode, str(root / "client"), str(replay)],
                                env=environment, stdout=subprocess.PIPE, stderr=stderr, timeout=10,
                            )
                        self.assertTrue(marker.exists(), "artifact warning prevented the native test from starting")
                        self.assertEqual(result.returncode, code, result.stdout)
                        observed = json.loads(result.stdout)
                        expected_error = "capture " + stage + " failed: artifact " + stage + " failed"
                        self.assertIn(stage, observed["reached"])
                        self.assertEqual(observed["warnings"], ["WARNING: incomplete native Go JSON: " + expected_error + "\n"])
                        self.assertEqual(observed["warning_errors"], ["EFBIG" if stderr_mode == "full" else "EPIPE"])
                        self.assertEqual(observed["status"]["error"], expected_error)
                        self.assertEqual((observed["status"]["state"], observed["status"]["test_exit"]), ("incomplete", code))

    def test_native_files_survive_shard_temporary_directory_and_modules_do_not_overwrite(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for name in ("client", "tools", "fake-bin"):
                (root / name).mkdir()
            executable = root / "fake-bin/go"
            executable.write_text("#!" + sys.executable + "\n" + '''import json,pathlib
package='github.com/tikv/pd/'+pathlib.Path.cwd().name+'/a'
for event in [{'Action':'pass','Package':package,'Test':'TestPass','Elapsed':1}, {'Action':'pass','Package':package}]: print(json.dumps(event))
''')
            executable.chmod(0o700)
            environment = {"PD_NATIVE_JSON_DIR": str(root / "artifacts"), "PATH": str(root / "fake-bin") + os.pathsep + os.environ["PATH"]}
            packages = [SHARD.Package(module, "a", 1, 1) for module in ("client", "tools")]
            with patch.dict(os.environ, environment), contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(SHARD.run_shard(root, packages, None, 1), 0)
            for module in ("client", "tools"):
                self.assertTrue((root / "artifacts" / (module + ".jsonl")).exists())
                self.assertEqual(json.loads((root / "artifacts" / (module + ".status.json")).read_text())["state"], "complete")
            self.assertTrue((root / "junitfile").exists())
            self.assertEqual(sorted(SHARD.successful_test_timings(root / "junitfile")), [(1, "github.com/tikv/pd/client/a", "TestPass"), (1, "github.com/tikv/pd/tools/a", "TestPass")])
            profile = SHARD.update_profile(SHARD.empty_profile(), [root / "junitfile"])
            self.assertEqual(profile["tests"], {"github.com/tikv/pd/client/a.TestPass": 1, "github.com/tikv/pd/tools/a.TestPass": 1})

    def test_capture_preserves_raw_line_endings_before_text_normalization(self):
        message = "assertion caf\u00e9\u0085detail\n"
        events = [
            {"Action": "output", "Package": "github.com/tikv/pd/client/a", "Test": "TestA", "Output": message},
            {"Action": "fail", "Package": "github.com/tikv/pd/client/a", "Test": "TestA"},
            {"Action": "output", "Package": "github.com/tikv/pd/client/a", "Output": "FAIL package\n"},
            {"Action": "fail", "Package": "github.com/tikv/pd/client/a"},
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
                self.assertEqual(result, (7, []))
                self.assertEqual((root / "capture/client.jsonl").read_bytes(), raw)
                self.assertEqual(json.loads((root / "capture/client.status.json").read_text())["bytes"], len(raw))
                self.assertEqual(output.getvalue(), "launcher banner\n" + message + "FAIL package\n")

    def test_native_json_decodes_utf8_under_an_ascii_locale(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "client").mkdir()
            raw = (json.dumps({"Action": "output", "Package": "github.com/tikv/pd/client", "Output": "caf\u00e9 \u4e2d\u6587\n"}, ensure_ascii=False) + "\n").encode("utf-8")
            replay = root / "replay.py"
            replay.write_text("import sys\nsys.stdout.buffer.write(" + repr(raw) + ")\n")
            script = '''import importlib.util,os,pathlib,sys
spec=importlib.util.spec_from_file_location("shard",sys.argv[1])
shard=importlib.util.module_from_spec(spec);spec.loader.exec_module(shard)
code,_=shard.run_native_tests([sys.executable,sys.argv[2]],pathlib.Path(sys.argv[3]),dict(os.environ))
raise SystemExit(code)
'''
            environment = dict(os.environ, LC_ALL="C", PYTHONUTF8="0", PYTHONCOERCECLOCALE="0", PYTHONIOENCODING="utf-8", PD_NATIVE_JSON_DIR=str(root / "capture"))
            result = subprocess.run([sys.executable, "-c", script, str(Path(SHARD.__file__)), str(replay), str(root / "client")], env=environment, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=5)
            self.assertEqual(result.returncode, 0, result.stderr.decode("utf-8", "replace"))
            self.assertEqual(result.stdout.decode("utf-8"), "caf\u00e9 \u4e2d\u6587\n")
            self.assertEqual((root / "capture/client.jsonl").read_bytes(), raw)

    @unittest.skipUnless(os.name == "posix", "requires surrogate-escaped argv")
    def test_update_source_with_surrogate_round_trips_through_prepare(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            history, report = root / "history.json", root / "junit.xml"
            history.write_text(json.dumps({"packages": {}, "tests": {}}))
            report.write_text('<testsuite><testcase classname="example/pkg" name="TestPass" time="1"/></testsuite>')
            source = "caf\u00e9-\udcff"
            environment = dict(os.environ, LC_ALL="C", PYTHONUTF8="1")
            updated = subprocess.run([sys.executable, str(Path(SHARD.__file__)), "update", str(report), "--durations", str(history), "--source", source], env=environment, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=5)
            self.assertEqual(updated.returncode, 0, updated.stderr)
            prepared = subprocess.run([sys.executable, str(Path(SHARD.__file__)), "prepare", "--history", str(history), "--output", str(root / "prepared.json")], env=environment, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=5)
            self.assertEqual(prepared.returncode, 0, prepared.stderr)
            self.assertIn("caf\u00e9-\\udcff", prepared.stdout.decode("utf-8"))
            self.assertEqual(json.loads((root / "prepared.json").read_text())["source"], source)

    def test_cli_prints_utf8_under_an_ascii_locale(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            history = root / "history.json"
            history.write_text(json.dumps({"packages": {}, "tests": {}, "source": "caf\u00e9 \u4e2d\u6587"}))
            environment = dict(os.environ, LC_ALL="C", PYTHONUTF8="0", PYTHONCOERCECLOCALE="0")
            environment.pop("PYTHONIOENCODING", None)
            result = subprocess.run([sys.executable, str(Path(SHARD.__file__)), "prepare", "--history", str(history), "--output", str(root / "prepared.json")], env=environment, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=5)
            self.assertEqual(result.returncode, 0, result.stderr.decode("utf-8", "replace"))
            self.assertIn("caf\u00e9 \u4e2d\u6587", result.stdout.decode("utf-8"))
            self.assertEqual(json.loads((root / "prepared.json").read_text())["source"], "caf\u00e9 \u4e2d\u6587")

    def test_output_buffer_is_bounded_after_capture_failure(self):
        class Sink:
            def write(self, message):
                return len(message)
            def flush(self):
                pass
        for mode in ("complete", "capped", "open-error"):
            with self.subTest(capture=mode), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                (root / "client").mkdir()
                capture_dir = root / "capture"
                if mode == "open-error":
                    capture_dir.write_text("not a directory")
                original_capture = SHARD.NativeJSONCapture
                def capture(module):
                    return original_capture(module, limit=1 if mode == "capped" else 128 << 20)
                def lines():
                    for index in range(4096):
                        yield (json.dumps({"Action": "output", "Package": "example/client", "Test": "Test" + str(index % 8), "Output": "x" * 1024 + "\n"}) + "\n").encode("utf-8")
                    for index in range(8):
                        yield (json.dumps({"Action": "fail", "Package": "example/client", "Test": "Test" + str(index)}) + "\n").encode("utf-8")
                with patch.dict(os.environ, {"PD_NATIVE_JSON_DIR": str(capture_dir)}), patch.object(SHARD, "NativeJSONCapture", side_effect=capture), patch.object(SHARD, "OUTPUT_LIMIT", 64 << 10, create=True), patch.object(SHARD.subprocess, "Popen") as popen, contextlib.redirect_stdout(Sink()):
                    process = popen.return_value.__enter__.return_value
                    process.stdout = lines()
                    process.wait.return_value = 7
                    tracemalloc.start()
                    try:
                        result = SHARD.run_native_tests(["go", "test"], root / "client", dict(os.environ))
                        _, peak = tracemalloc.get_traced_memory()
                    finally:
                        tracemalloc.stop()
                self.assertEqual(result, (7, []))
                self.assertLess(peak, 1 << 20, "pending diagnostics grew beyond the output budget")

    def test_overflow_keeps_diagnostics_once_and_successful_timings(self):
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
            yield (json.dumps({"Action": "pass", "Package": "example/b", "Test": "TestB", "Elapsed": 3}) + "\n").encode("utf-8")
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {}, clear=True), patch.object(SHARD, "OUTPUT_LIMIT", 20, create=True), patch.object(SHARD.subprocess, "Popen") as popen, contextlib.redirect_stdout(output):
            process = popen.return_value.__enter__.return_value
            process.stdout = lines()
            process.wait.return_value = 7
            self.assertEqual(SHARD.run_native_tests(["go", "test"], Path(directory), dict(os.environ)), (7, [(3, "example/b", "TestB")]))
        self.assertEqual(output.getvalue(), "first diagnostic\nsecond diagnostic\nthird diagnostic\n")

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
                        self.__class__("test_signals_cancel_and_reap_real_children_at_each_binding_boundary").run(result)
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

    def test_signals_cancel_and_reap_real_children_at_each_binding_boundary(self):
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
                        original_handlers = {number: signal.getsignal(number) for number in (signal.SIGINT, signal.SIGTERM)}
                        def unhandled(number, frame):
                            for child in children:
                                if child.poll() is None:
                                    child.kill()
                            raise AssertionError("native runner did not handle cancellation")
                        for number, handler in original_handlers.items():
                            cleanup.callback(signal.signal, number, handler)
                            signal.signal(number, unhandled)
                        child = root / "quiet.py"
                        action = "signal.SIG_DFL" if code is None else "lambda *args: sys.exit(" + str(code) + ")"
                        child.write_text("import os,signal,sys,time\nsignal.signal(" + str(signum) + "," + action + ")\nos.write(" + str(writer) + ",b'1')\nos.close(" + str(writer) + ")\ntime.sleep(10)\n")

                        class ReadBoundary:
                            def __init__(self, stream):
                                self.stream = stream
                            def __iter__(self):
                                os.kill(os.getpid(), signum)
                                return iter(self.stream)
                            def close(self):
                                self.stream.close()

                        class LaunchBoundary(original_popen):
                            def __init__(self, *args, **kwargs):
                                super().__init__(*args, pass_fds=(writer,), **kwargs)
                                children.append(self)
                                if not select.select([reader], [], [], 5)[0] or os.read(reader, 1) != b"1":
                                    raise AssertionError("child did not become ready")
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
                        child_exit = -signum if code is None else code
                        self.assertEqual(result, (128 + signum, []), "cancellation must not become job success")
                        self.assertEqual(forwarded, [signum])
                        self.assertEqual(children[0].poll(), child_exit, "runner left a live child")
                        status = json.loads((root / "capture/client.status.json").read_text())
                        self.assertEqual((status["state"], status["test_exit"]), ("incomplete", child_exit))
                        self.assertIn("signal " + str(signum), status["error"])
                        self.assertTrue(all(signal.getsignal(number) is unhandled for number in original_handlers))

    def test_signal_handlers_restore_after_normal_read_and_launch_failures(self):
        handlers = {number: signal.getsignal(number) for number in (signal.SIGINT, signal.SIGTERM)}
        for failure in ("none", "read", "launch"):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {}, clear=True), patch.object(SHARD.subprocess, "Popen") as popen:
                process = popen.return_value.__enter__.return_value
                process.stdout = iter(())
                process.wait.return_value = 7
                if failure == "launch":
                    popen.side_effect = OSError("cannot launch test")
                if failure == "read":
                    def broken_output():
                        raise OSError("cannot read test output")
                        yield
                    process.stdout = broken_output()
                if failure == "none":
                    self.assertEqual(SHARD.run_native_tests(["go", "test"], Path(directory), {}), (7, []))
                else:
                    with self.assertRaises(OSError):
                        SHARD.run_native_tests(["go", "test"], Path(directory), {})
                self.assertEqual({number: signal.getsignal(number) for number in handlers}, handlers)

    def test_cancelled_shard_keeps_timings_but_never_runs_the_next_module(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name in ("client", "tools", "fake-bin"):
                (root / name).mkdir()
            executable = root / "fake-bin/go"
            executable.write_text("#!" + sys.executable + "\n" + '''import json,os,pathlib,signal,sys,time
signal.signal(signal.SIGINT,lambda *args:sys.exit(0))
module=pathlib.Path.cwd().name
pathlib.Path('../'+module+'.ran').write_text(str(os.getpid()))
package='github.com/tikv/pd/'+module+'/a'
for event in [{'Action':'pass','Package':package,'Test':'TestPass','Elapsed':2}, {'Action':'pass','Package':package}]: print(json.dumps(event),flush=True)
os.kill(os.getppid(),signal.SIGINT)
time.sleep(10)
''')
            executable.chmod(0o700)
            environment = {"PD_NATIVE_JSON_DIR": str(root / "capture"), "PATH": str(root / "fake-bin") + os.pathsep + os.environ["PATH"]}
            original = signal.getsignal(signal.SIGINT)
            def unhandled(number, frame):
                os.kill(int((root / "client.ran").read_text()), signal.SIGKILL)
                raise AssertionError("native cancellation was not handled")
            signal.signal(signal.SIGINT, unhandled)
            output = io.StringIO()
            try:
                with patch.dict(os.environ, environment), contextlib.redirect_stdout(output):
                    code = SHARD.run_shard(root, [SHARD.Package("client", "a", 4, 4), SHARD.Package("tools", "a", 1, 1)], None, 1)
                self.assertEqual(code, 130)
                self.assertFalse((root / "tools.ran").exists(), "cancelled runner continued with another module")
                status = json.loads((root / "capture/client.status.json").read_text())
                self.assertEqual((status["state"], status["test_exit"]), ("incomplete", 0))
                self.assertEqual(list(SHARD.successful_test_timings(root / "junitfile")), [(2, "github.com/tikv/pd/client/a", "TestPass")])
                self.assertIn("2.000s", output.getvalue())
                self.assertIs(signal.getsignal(signal.SIGINT), unhandled)
            finally:
                signal.signal(signal.SIGINT, original)

    def test_pending_signal_and_launch_failure_stay_incomplete(self):
        original = signal.getsignal(signal.SIGTERM)
        def unhandled(number, frame):
            raise AssertionError("launch-time cancellation was not recorded")
        def launch_error(*args, **kwargs):
            os.kill(os.getpid(), signal.SIGTERM)
            raise OSError("cannot launch child")
        signal.signal(signal.SIGTERM, unhandled)
        try:
            with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {"PD_NATIVE_JSON_DIR": directory}), patch.object(SHARD.subprocess, "Popen", side_effect=launch_error):
                with self.assertRaises(OSError):
                    SHARD.run_native_tests(["go", "test"], Path(directory), dict(os.environ))
                status = json.loads((Path(directory) / (Path(directory).name + ".status.json")).read_text())
                self.assertEqual((status["state"], status["test_exit"]), ("incomplete", None))
                self.assertIn("signal 15", status["error"])
                self.assertIs(signal.getsignal(signal.SIGTERM), unhandled)
        finally:
            signal.signal(signal.SIGTERM, original)

    def test_cached_skipped_passed_results_keep_original_timings(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "tools").mkdir()
            replay = root / "replay.py"
            events = [{"Action": "pass", "Package": "github.com/tikv/pd/tools/a", "Test": "TestA", "Elapsed": 1}, {"Action": "skip", "Package": "github.com/tikv/pd/tools/a", "Test": "TestSkip"}, {"Action": "output", "Package": "github.com/tikv/pd/tools/a", "Output": "ok github.com/tikv/pd/tools/a (cached)\n"}]
            replay.write_text("import sys\nfor line in " + repr([json.dumps(event) + "\n" for event in events]) + ": sys.stdout.write(line)\n")
            with patch.dict(os.environ, {"PD_NATIVE_JSON_DIR": str(root / "artifacts")}), contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(SHARD.run_native_tests([sys.executable, str(replay)], root / "tools", dict(os.environ)), (0, []))


if __name__ == "__main__":
    unittest.main()
