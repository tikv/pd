#!/usr/bin/env python3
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

"""Opt-in CI native Go JSON; PD_NATIVE_JSON_DIR is fresh per invocation.

Default Makefile commands do not use this helper. JSON mode preserves their
arguments and exit status and prints failed test/package output as the shard
runner does. Captures are capped at 128 MiB per module, with explicit status.
"""
import collections
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile


class NativeJSONCapture:
    """Optional per-module raw results, independent of the test command's status.

    PD_NATIVE_JSON_DIR must be a fresh per-invocation directory. A started but
    unfinished capture stays incomplete, including after a killed runner.
    """

    def __init__(self, module, limit=128 << 20):
        self.directory = os.getenv("PD_NATIVE_JSON_DIR")
        self.module = module
        self.limit = limit
        self.stream = None
        self.size = 0
        self.error = None
        self.test_exit = None

    def fail(self, message):
        if self.error is None:
            self.error = message
            print("WARNING: incomplete native Go JSON: " + message, file=sys.stderr, flush=True)

    def status(self):
        if not self.directory:
            return
        status = {
            "version": 1, "module": self.module,
            "state": "complete" if self.test_exit is not None and self.test_exit >= 0 and not self.error else "incomplete",
            "test_exit": self.test_exit, "bytes": self.size, "error": self.error,
        }
        temporary = None
        try:
            with tempfile.NamedTemporaryFile(mode="w", dir=self.directory, delete=False) as output:
                temporary = output.name
                json.dump(status, output)
                output.write("\n")
            os.replace(temporary, Path(self.directory) / (self.module + ".status.json"))
        except OSError as error:
            self.fail("status write failed: " + str(error))
        finally:
            if temporary:
                try:
                    os.unlink(temporary)
                except FileNotFoundError:
                    pass
                except OSError as error:
                    self.fail("status cleanup failed: " + str(error))

    def __enter__(self):
        if self.directory:
            try:
                Path(self.directory).mkdir(parents=True, exist_ok=True)
                self.stream = open(Path(self.directory) / (self.module + ".jsonl"), "xb")
            except OSError as error:
                self.fail("capture open failed: " + str(error))
            self.status()
        return self

    def write(self, line):
        if self.stream is None or self.error:
            return
        raw = line.encode("utf-8")
        try:
            if self.size + len(raw) > self.limit:
                raise OSError("per-module capture limit exceeded")
            self.stream.write(raw)
            self.size += len(raw)
        except OSError as error:
            self.fail("capture write failed: " + str(error))

    def __exit__(self, *exception):
        if self.stream is not None:
            try:
                self.stream.close()
            except OSError as error:
                self.fail("capture close failed: " + str(error))
        self.status()


def run_native_tests(command, directory, environment):
    global native_process
    timings = []
    cached = set()
    output = collections.defaultdict(list)
    command = [*command[:2], "-json", *command[2:]]
    with NativeJSONCapture(directory.name) as capture, subprocess.Popen(command, cwd=directory, env=environment, stdout=subprocess.PIPE, universal_newlines=True) as process:
        native_process = process
        for line in process.stdout:
            capture.write(line)
            try:
                event = json.loads(line)
            except ValueError:
                print(line, end="", flush=True)
                continue
            package, test = event.get("Package", ""), event.get("Test", "")
            key = (package, test.split("/", 1)[0])
            message = event.get("Output", "")
            if message:
                if test:
                    output[key].append(message)
                else:
                    if "(cached)" in message:
                        cached.add(package)
                    print(message, end="", flush=True)
            if test and "/" not in test and event.get("Action") in ("pass", "fail", "skip"):
                if event["Action"] == "fail":
                    print("".join(output[key]), end="", flush=True)
                output.pop(key, None)
                if event["Action"] == "pass":
                    timings.append((event.get("Elapsed", 0), package, test))
        returncode = process.wait()
        capture.test_exit = returncode
    if returncode:
        for messages in output.values():
            print("".join(messages), end="", flush=True)
    return returncode, [timing for timing in timings if timing[1] not in cached]

native_process = None


def forward_signal(signum, _frame):
    if native_process is None:
        raise SystemExit(128 + signum)
    try:
        native_process.send_signal(signum)
    except ProcessLookupError:
        pass


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, forward_signal)
    signal.signal(signal.SIGINT, forward_signal)
    if len(sys.argv) < 5 or sys.argv[1] not in ("client", "tools") or sys.argv[2] != "--":
        raise SystemExit("usage: native-go-test.py {client|tools} -- go test [args...]")
    if Path.cwd().name != sys.argv[1]:
        raise SystemExit("native Go test module does not match working directory")
    code, _ = run_native_tests(sys.argv[3:], Path.cwd(), os.environ.copy())
    raise SystemExit(code if code >= 0 else 128 - code)
