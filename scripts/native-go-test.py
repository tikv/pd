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

Set PD_NATIVE_JSON_DIR to a fresh directory per invocation. Only modules run
produce client.jsonl/client.status.json or tools.jsonl/tools.status.json;
existing JSONL files are never overwritten. Sidecars expose state, test_exit,
bytes (actual final size, or null when unknown), and error. Capture failures
and SIGINT/SIGTERM before the status commit leave state incomplete without
changing the child's result (including handled signals returning 0/1/7;
negative exits map to 128 + signal at the CLI). The commit checks cancellation
after staging, with both signals briefly blocked through atomic publication.
Signals pending at that check cancel completion; later signals do not roll back
a committed capture. Both handlers remain active through cleanup and output,
then the caller's handlers and signal mask are restored. Final pending diagnostics
use unbuffered writes; a failed sink or cancellation stops only that output, not
the saved result or committed capture. Signals reach only the direct child, not
its process group.
"""
import collections
import contextlib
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
        # Buffered-write cap accounting is not the final on-disk artifact size.
        self.file_size = None
        self.error = None
        self.test_exit = None
        self.interrupted = None
        self.committed = False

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
            "test_exit": self.test_exit, "bytes": self.file_size,
            "error": self.error or ("interrupted by signal " + str(int(self.interrupted)) if self.interrupted else None),
        }
        destination = Path(self.directory) / (self.module + ".status.json")
        temporary = None
        try:
            with tempfile.NamedTemporaryFile(mode="w", dir=self.directory, delete=False) as output:
                temporary = output.name
                json.dump(status, output)
                output.write("\n")
            cancelled = False
            if status["state"] == "complete":
                numbers = {signal.SIGINT, signal.SIGTERM}
                previous_mask = signal.pthread_sigmask(signal.SIG_BLOCK, numbers)
                try:
                    pending = signal.sigpending() & numbers
                    if pending and not self.interrupted:
                        self.interrupted = min(pending)
                    # Commit boundary: cancellation before this check must never
                    # publish complete, even if all subsequent writes/deletes fail.
                    cancelled = bool(self.interrupted)
                    if not cancelled:
                        os.replace(temporary, destination)
                        self.committed = True
                finally:
                    signal.pthread_sigmask(signal.SIG_SETMASK, previous_mask)
            else:
                os.replace(temporary, destination)
            if cancelled:
                # Restage current exit/size as incomplete, outside the signal mask.
                # If this fails, the initial incomplete snapshot is still safe.
                self.status()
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
                self.file_size = 0
            except OSError as error:
                self.fail("capture open failed: " + str(error))
            self.status()
        return self

    def write(self, raw):
        if self.stream is None or self.error:
            return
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
            try:
                self.file_size = (Path(self.directory) / (self.module + ".jsonl")).stat().st_size
                if self.file_size != self.size:
                    self.fail(f"capture size mismatch: expected {self.size} bytes, got {self.file_size}")
            except OSError as error:
                self.file_size = None
                self.fail("capture size unavailable: " + str(error))
        self.status()


class NativeOutputReader(io.RawIOBase):
    """Capture bounded pipe chunks before stdlib UTF-8/newline decoding.

    The subprocess context, not this wrapper, owns the underlying pipe.
    """

    def __init__(self, pipe, capture):
        super().__init__()
        self.pipe = pipe
        self.capture = capture

    def readable(self):
        return True

    def readinto(self, buffer):
        raw = self.pipe.read1(min(len(buffer), io.DEFAULT_BUFFER_SIZE))
        if raw:
            self.capture.write(raw)
            buffer[:len(raw)] = raw
        return len(raw)


def run_native_tests(command, directory, environment):
    output = collections.defaultdict(list)
    buffered = 0
    streaming = False
    command = [*command[:2], "-json", *command[2:]]
    with contextlib.ExitStack() as cleanup:
        capture = NativeJSONCapture(directory.name)
        process = None
        pending_signal = None
        final_output = False

        def forward_signal(signum, _frame):
            nonlocal pending_signal, final_output
            if not capture.committed and not capture.interrupted:
                capture.interrupted = signum
            if final_output:
                # A returning handler would restart a stalled write to a dead sink.
                final_output = False
                raise InterruptedError("final diagnostic output cancelled")
            if process is None:
                pending_signal = signum
                return
            try:
                process.send_signal(signum)
            except ProcessLookupError:
                pass

        handlers = {signum: signal.getsignal(signum) for signum in (signal.SIGTERM, signal.SIGINT)}
        for signum, handler in handlers.items():
            cleanup.callback(signal.signal, signum, handler)
            signal.signal(signum, forward_signal)
        with capture:
            with subprocess.Popen(command, cwd=directory, env=environment, stdout=subprocess.PIPE) as process:
                if pending_signal is not None:
                    forward_signal(pending_signal, None)
                    pending_signal = None
                with io.TextIOWrapper(io.BufferedReader(NativeOutputReader(process.stdout, capture)), encoding="utf-8", errors="replace") as decoded:
                    for line in decoded:
                        try:
                            event = json.loads(line)
                            if not isinstance(event, dict) or event.get("Action") not in ("start", "run", "pause", "cont", "pass", "bench", "fail", "output", "skip", "build-output", "build-fail"):
                                raise ValueError("not a Go event")
                            for field in ("Package", "Test", "Output"):
                                value = event.get(field, "")
                                if not isinstance(value, str):
                                    raise ValueError("not a Go event string")
                                # Escaped lone surrogates are JSON, but not Go UTF-8.
                                value.encode("utf-8")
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
        if returncode or capture.interrupted:
            with contextlib.suppress(OSError):
                try:
                    final_output = True
                    try:
                        descriptor = sys.stdout.fileno()
                    except (AttributeError, io.UnsupportedOperation):
                        descriptor = None
                    for messages in output.values():
                        message = "".join(messages)
                        if descriptor is None:
                            print(message, end="", flush=True)
                        else:
                            # No buffered retry at shutdown, nor shared-fd mode changes.
                            pending = memoryview(message.encode("utf-8"))
                            while pending:
                                pending = pending[os.write(descriptor, pending):]
                finally:
                    final_output = False
        # No artifact or diagnostic I/O after restoring the caller's handlers.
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
