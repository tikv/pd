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
arguments and exit status and normally prints only failed test/package output.
After 1 MiB of pending test output, flush and stream all output to keep memory
bounded without discarding diagnostics. Captures are capped at 128 MiB per
module, with explicit status.
"""
import collections
import io
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile


OUTPUT_LIMIT = 1 << 20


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
        self.interrupted = None

    def fail(self, message):
        if self.error is None:
            self.error = message
            try:
                # Failed buffered warnings can replace the test exit during shutdown.
                os.write(2, ("WARNING: incomplete native Go JSON: " + message + "\n").encode("utf-8", "backslashreplace"))
            except OSError:
                pass

    def status(self):
        if not self.directory:
            return
        status = {
            "version": 1, "module": self.module,
            "state": "complete" if self.test_exit is not None and self.test_exit >= 0 and not self.error and not self.interrupted else "incomplete",
            "test_exit": self.test_exit, "bytes": self.size,
            "error": self.error or ("interrupted by signal " + str(self.interrupted) if self.interrupted else None),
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
    output = collections.defaultdict(list)
    buffered = 0
    streaming = False
    command = [*command[:2], "-json", *command[2:]]
    with NativeJSONCapture(directory.name) as capture:
        process = None
        pending_signal = None

        def forward_signal(signum, _frame):
            nonlocal pending_signal
            capture.interrupted = signum
            if process is None:
                pending_signal = signum
                return
            try:
                process.send_signal(signum)
            except ProcessLookupError:
                pass

        handlers = {signum: signal.getsignal(signum) for signum in (signal.SIGTERM, signal.SIGINT)}
        try:
            for signum in handlers:
                signal.signal(signum, forward_signal)
            with subprocess.Popen(command, cwd=directory, env=environment, stdout=subprocess.PIPE, encoding="utf-8") as process:
                if pending_signal is not None:
                    forward_signal(pending_signal, None)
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
                        if test and not streaming:
                            if buffered + len(message.encode("utf-8")) > OUTPUT_LIMIT:
                                for messages in output.values():
                                    print("".join(messages), end="", flush=True)
                                output.clear()
                                buffered = 0
                                streaming = True
                            else:
                                output[key].append(message)
                                buffered += len(message.encode("utf-8"))
                        if not test or streaming:
                            print(message, end="", flush=True)
                    if test and "/" not in test and event.get("Action") in ("pass", "fail", "skip"):
                        messages = output.pop(key, [])
                        buffered -= sum(len(message.encode("utf-8")) for message in messages)
                        if event["Action"] == "fail":
                            print("".join(messages), end="", flush=True)
                returncode = process.wait()
                capture.test_exit = returncode
        finally:
            for signum, handler in handlers.items():
                signal.signal(signum, handler)
    if returncode or capture.interrupted:
        for messages in output.values():
            print("".join(messages), end="", flush=True)
    return returncode


if __name__ == "__main__":
    # Go emits UTF-8 even when the host locale would make Python stdout ASCII.
    sys.stdout = io.TextIOWrapper(sys.stdout.detach(), encoding="utf-8")
    if len(sys.argv) < 5 or sys.argv[1] not in ("client", "tools") or sys.argv[2] != "--":
        raise SystemExit("usage: native-go-test.py {client|tools} -- go test [args...]")
    if Path.cwd().name != sys.argv[1]:
        raise SystemExit("native Go test module does not match working directory")
    code = run_native_tests(sys.argv[3:], Path.cwd(), os.environ.copy())
    raise SystemExit(code if code >= 0 else 128 - code)
