//go:build linux

// Copyright 2026 TiKV Project Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package tso

import (
	"os"
	"runtime"

	"golang.org/x/sys/unix"
)

func readPHC(device *os.File) (int64, error) {
	// Linux FD_TO_CLOCKID converts the PTP character device to a dynamic clock.
	const clockFD = 3
	id := (^int32(device.Fd()) << 3) | clockFD
	var ts unix.Timespec
	err := unix.ClockGettime(id, &ts)
	runtime.KeepAlive(device)
	return ts.Nano(), err
}
