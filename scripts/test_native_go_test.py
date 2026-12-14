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
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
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
            self.assertEqual(result, (7, []))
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
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {"PD_NATIVE_JSON_DIR": directory}), contextlib.redirect_stderr(io.StringIO()) as warning:
            with SHARD.NativeJSONCapture("tools", limit=1) as capture:
                capture.write("more than cap\n")
                capture.test_exit = 0
            status = json.loads((Path(directory) / "tools.status.json").read_text())
            self.assertEqual(status["state"], "incomplete")
            self.assertEqual(status["test_exit"], 0)
            self.assertIn("WARNING", warning.getvalue())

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
        with tempfile.TemporaryDirectory() as directory, contextlib.redirect_stderr(io.StringIO()) as warning:
            path = Path(directory) / "not-a-directory"
            path.write_text("file")
            with patch.dict(os.environ, {"PD_NATIVE_JSON_DIR": str(path)}), SHARD.NativeJSONCapture("client") as capture:
                capture.write("raw")
                capture.test_exit = 7
            self.assertEqual(capture.test_exit, 7)
            self.assertIn("incomplete", warning.getvalue())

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

    def test_cached_skipped_passed_results_keep_original_timings(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "tools").mkdir()
            replay = root / "replay.py"
            events = [{"Action": "pass", "Package": "github.com/tikv/pd/tools/a", "Test": "TestA", "Elapsed": 1}, {"Action": "skip", "Package": "github.com/tikv/pd/tools/a", "Test": "TestSkip"}, {"Action": "output", "Package": "github.com/tikv/pd/tools/a", "Output": "ok github.com/tikv/pd/tools/a (cached)\n"}]
            replay.write_text("import sys\nfor line in " + repr([json.dumps(event) + "\n" for event in events]) + ": sys.stdout.write(line)\n")
            with patch.dict(os.environ, {"PD_NATIVE_JSON_DIR": str(root / "artifacts")}), contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(SHARD.run_native_tests([sys.executable, str(replay)], root / "tools", dict(os.environ)), (0, []))


class ReleaseMakefileTests(unittest.TestCase):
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
