#!/usr/bin/env bash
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

ROOT="$(cd "$(dirname "$0")/.." && pwd -P)" || exit
export PATH="$ROOT/.tools/bin:$PATH" GOTEST_CALLER_PWD="$PWD"

BINDIR="$ROOT/.tools/bin"
BIN="$BINDIR/pd-gotest"
if ! mkdir -p "$BINDIR" 2>/dev/null || [[ ! -d "$BINDIR" || ! -w "$BINDIR" ]]; then
    BINDIR="${TMPDIR:-/tmp}"
    read -r ROOT_SUM ROOT_LEN _ < <(printf '%s' "$ROOT" | cksum)
    BIN="$BINDIR/pd-gotest-$UID-$ROOT_SUM-$ROOT_LEN"
fi
cd "$ROOT" || exit
TMPBIN="$(mktemp "$BINDIR/.pd-gotest.XXXXXX")" || exit
trap 'rm -f "$TMPBIN"' EXIT
GOENV=off GOOS= GOARCH= GOFLAGS= GOWORK=off go build -o "$TMPBIN" ./scripts/gotest || exit
mv -f "$TMPBIN" "$BIN" || exit
exec "$BIN" "$@"
