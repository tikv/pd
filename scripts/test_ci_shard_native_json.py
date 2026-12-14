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
import subprocess
import sys
import tempfile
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

    @unittest.skipUnless(os.name == "posix", "requires POSIX pipes and file-size limits")
    def test_broken_stderr_never_prevents_native_tests_or_changes_exit(self):
        # A subprocess also checks CPython's final flush, not just exception handling.
        script = '''import importlib.util, os, pathlib, resource, signal, sys
from unittest.mock import patch
spec = importlib.util.spec_from_file_location("ci_shard", sys.argv[1])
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
    result, _ = shard.run_native_tests([sys.executable, replay], pathlib.Path(directory), dict(os.environ))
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
                        with stderr:
                            result = subprocess.run(
                                [sys.executable, "-c", script, str(Path(SHARD.__file__)), stage, stderr_mode, str(root / "client"), str(replay)],
                                env=environment, stdout=subprocess.PIPE, stderr=stderr, timeout=10,
                            )
                        self.assertTrue(marker.exists(), "artifact warning prevented the native test from starting")
                        self.assertEqual(result.returncode, code, "artifact warning replaced the native test result")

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
