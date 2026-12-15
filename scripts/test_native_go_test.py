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
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import tracemalloc
import unittest
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location("ci_shard", Path(__file__).with_name("native-go-test.py"))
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
            self.assertEqual(result, 7)
            self.assertEqual(output.getvalue(), "--- FAIL: TestA/leaf (1s)\nFAIL github.com/tikv/pd/client/a\n")
            self.assertEqual((root / "artifacts/client.jsonl").read_bytes(), raw)
            status = json.loads((root / "artifacts/client.status.json").read_text())
            self.assertEqual((status["state"], status["test_exit"], status["bytes"]), ("complete", 7, len(raw)))

    def test_default_is_noop_and_does_not_create_results(self):
        with patch.dict(os.environ, {}, clear=True), SHARD.NativeJSONCapture("client") as capture:
            capture.write("raw\n")
            capture.test_exit = 0
            self.assertIsNone(capture.stream)

    def test_cap_is_visible_and_incomplete(self):
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {"PD_NATIVE_JSON_DIR": directory}), patch.object(SHARD.os, "write") as warning:
            with SHARD.NativeJSONCapture("tools", limit=1) as capture:
                capture.write("more than cap\n")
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
                capture.write("replacement")
                capture.test_exit = 0
            self.assertEqual(path.read_text(), "old result")
            self.assertEqual(json.loads(path.with_name("client.status.json").read_text())["state"], "incomplete")

    def test_open_failure_never_replaces_test_status(self):
        with tempfile.TemporaryDirectory() as directory, patch.object(SHARD.os, "write") as warning:
            path = Path(directory) / "not-a-directory"
            path.write_text("file")
            with patch.dict(os.environ, {"PD_NATIVE_JSON_DIR": str(path)}), SHARD.NativeJSONCapture("client") as capture:
                capture.write("raw")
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
                capture.write("raw")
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
                capture.write("raw\n")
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
        script = '''import importlib.util, os, pathlib, resource, signal, sys
from unittest.mock import patch
spec = importlib.util.spec_from_file_location("native_go_test", sys.argv[1])
shard = importlib.util.module_from_spec(spec)
spec.loader.exec_module(shard)
stage, stderr_mode, directory, replay = sys.argv[2:]
class ArtifactFile:
    def write(self, raw):
        if stage == "write":
            raise OSError("artifact write failed")
    def close(self):
        if stage == "close":
            raise OSError("artifact close failed")
def artifact_open(*args, **kwargs):
    if stage == "open":
        raise OSError("artifact open failed")
    return ArtifactFile()
if stderr_mode == "full":
    signal.signal(signal.SIGXFSZ, signal.SIG_IGN)
    resource.setrlimit(resource.RLIMIT_FSIZE, (1, 1))
with patch.object(shard, "open", side_effect=artifact_open, create=True):
    result = shard.run_native_tests([sys.executable, replay], pathlib.Path(directory), dict(os.environ))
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
                        with stderr:
                            result = subprocess.run([sys.executable, "-c", script, str(Path(SHARD.__file__)), stage, stderr_mode, str(root / "client"), str(replay)], env=environment, stdout=subprocess.PIPE, stderr=stderr, timeout=10)
                        self.assertTrue(marker.exists(), "artifact warning prevented test startup")
                        self.assertEqual(result.returncode, code, "artifact warning replaced the test result")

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
                        yield json.dumps({"Action": "output", "Package": "example/client", "Test": "Test" + str(index % 8), "Output": "x" * 1024 + "\n"}) + "\n"
                    for index in range(8):
                        yield json.dumps({"Action": "fail", "Package": "example/client", "Test": "Test" + str(index)}) + "\n"
                with patch.dict(os.environ, {"PD_NATIVE_JSON_DIR": str(capture_dir)}), patch.object(SHARD, "NativeJSONCapture", side_effect=capture), patch.object(SHARD, "OUTPUT_LIMIT", 64 << 10, create=True), patch.object(SHARD.subprocess, "Popen") as popen, contextlib.redirect_stdout(Sink()), contextlib.redirect_stderr(io.StringIO()):
                    process = popen.return_value.__enter__.return_value
                    process.stdout = lines()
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
                yield json.dumps(event) + "\n"
            self.assertEqual(output.getvalue(), "first diagnostic\nsecond diagnostic\nthird diagnostic\n")
            yield json.dumps({"Action": "fail", "Package": "example/a", "Test": "TestA"}) + "\n"
            yield json.dumps({"Action": "pass", "Package": "example/b", "Test": "TestB"}) + "\n"
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {}, clear=True), patch.object(SHARD, "OUTPUT_LIMIT", 20, create=True), patch.object(SHARD.subprocess, "Popen") as popen, contextlib.redirect_stdout(output):
            process = popen.return_value.__enter__.return_value
            process.stdout = lines()
            process.wait.return_value = 7
            SHARD.run_native_tests(["go", "test"], Path(directory), dict(os.environ))
        self.assertEqual(output.getvalue(), "first diagnostic\nsecond diagnostic\nthird diagnostic\n")

    def test_signal_handlers_are_restored_on_normal_and_exceptional_exit(self):
        handlers = {number: signal.getsignal(number) for number in (signal.SIGINT, signal.SIGTERM)}
        for launch_error in (False, True):
            with self.subTest(launch_error=launch_error), tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {}, clear=True), patch.object(SHARD.subprocess, "Popen") as popen:
                if launch_error:
                    popen.side_effect = OSError("cannot launch test")
                    with self.assertRaises(OSError):
                        SHARD.run_native_tests(["go", "test"], Path(directory), {})
                else:
                    process = popen.return_value.__enter__.return_value
                    process.stdout = iter(())
                    process.wait.return_value = 0
                    self.assertEqual(SHARD.run_native_tests(["go", "test"], Path(directory), {}), 0)
                self.assertEqual({number: signal.getsignal(number) for number in handlers}, handlers)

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
    def test_launch_time_signals_reach_the_real_child_before_binding(self):
        original_popen = subprocess.Popen
        for phase in ("constructor", "context-entry"):
            for signum in (signal.SIGINT, signal.SIGTERM):
                for code in (None, 0, 1, 7):
                    with self.subTest(phase=phase, signal=signum, child_exit=code), tempfile.TemporaryDirectory() as directory:
                        root = Path(directory)
                        (root / "client").mkdir()
                        reader, writer = os.pipe()
                        children, forwarded = [], []
                        handlers = {number: signal.getsignal(number) for number in (signal.SIGINT, signal.SIGTERM)}
                        child = root / "quiet.py"
                        action = "signal.SIG_DFL" if code is None else "lambda *args: sys.exit(" + str(code) + ")"
                        child.write_text("import os,signal,sys,time\nsignal.signal(" + str(signum) + "," + action + ")\nos.write(" + str(writer) + ",b'1')\nos.close(" + str(writer) + ")\ntime.sleep(10)\n")

                        class LaunchBoundary(original_popen):
                            def __init__(self, *args, **kwargs):
                                super().__init__(*args, pass_fds=(writer,), **kwargs)
                                children.append(self)
                                if not select.select([reader], [], [], 5)[0]:
                                    raise AssertionError("real child did not become ready")
                                if os.read(reader, 1) != b"1":
                                    raise AssertionError("invalid child readiness marker")
                                if phase == "constructor":
                                    os.kill(os.getpid(), signum)

                            def __enter__(self):
                                if phase == "context-entry":
                                    os.kill(os.getpid(), signum)
                                return super().__enter__()

                            def send_signal(self, number):
                                forwarded.append(number)
                                return super().send_signal(number)

                        try:
                            with patch.dict(os.environ, {"PD_NATIVE_JSON_DIR": str(root / "capture")}), patch.object(SHARD.subprocess, "Popen", LaunchBoundary):
                                result = SHARD.run_native_tests([sys.executable, str(child)], root / "client", dict(os.environ))
                            expected = -signum if code is None else code
                            self.assertEqual(result, expected)
                            self.assertEqual(forwarded, [signum], "launch signal was lost or forwarded twice")
                            self.assertEqual(len(children), 1)
                            self.assertEqual(children[0].poll(), expected, "helper returned with a live child")
                            status = json.loads((root / "capture/client.status.json").read_text())
                            self.assertEqual((status["state"], status["test_exit"]), ("incomplete", expected))
                            self.assertIn("signal " + str(signum), status["error"])
                            self.assertEqual({number: signal.getsignal(number) for number in handlers}, handlers)
                        finally:
                            os.close(reader)
                            os.close(writer)
                            for process in children:
                                if process.poll() is None:
                                    process.kill()
                                process.wait(timeout=5)
                                process.stdout.close()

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
                child.write_text("import time\ntime.sleep(5)\n")
                environment = dict(os.environ, PD_NATIVE_JSON_DIR=str(root / "capture"))
                process = subprocess.Popen([sys.executable, str(Path(__file__).with_name("native-go-test.py")), "client", "--", sys.executable, str(child)], cwd=root / "client", env=environment, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
                timer = threading.Timer(0.3, lambda: process.send_signal(signum))
                timer.start()
                process.communicate(timeout=3)
                timer.join()
                self.assertEqual(process.returncode, 128 + signum)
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
