// Copyright 2026 Dolthub, Inc.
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

package nbs

import (
	"fmt"
	"math"
	"math/bits"
	"runtime"
)

// maxAllocSize is an upper bound on the size of a single allocation. Asking
// |make| for more than the runtime can address is a panic rather than an error,
// so sizes which come from a file have to be checked against this first.
var maxAllocSize = maxAllocSizeFor(runtime.GOOS, runtime.GOARCH)

// maxAllocSizeFor follows heapAddrBits in the runtime's malloc.go.
func maxAllocSizeFor(goos, goarch string) uint64 {
	switch {
	case goarch == "wasm":
		// An int has 64 bits here, but the address space only has 32.
		return math.MaxUint32
	case goos == "ios" && goarch == "arm64":
		// The runtime uses fewer address bits here than on other arm64 platforms.
		return min(uint64(math.MaxInt), 1<<40)
	default:
		// The most address bits the runtime uses on any other 64-bit platform is 48.
		return min(uint64(math.MaxInt), 1<<48)
	}
}

// allocSize returns the number of bytes taken up by |count| elements of
// |elemSize| bytes, or an error if they cannot be allocated together.
func allocSize(count uint64, elemSize int) (int, error) {
	hi, sz := bits.Mul64(count, uint64(elemSize))
	if hi != 0 || sz > min(maxAllocSize, math.MaxInt) {
		return 0, fmt.Errorf("cannot allocate %d elements of %d bytes", count, elemSize)
	}
	return int(sz), nil
}

// growBuffer returns a buffer of at least |length| bytes. That is |buf| if it is
// large enough, and its contents are lost otherwise. If there cannot be such a
// buffer, |buf| is returned along with the error.
func growBuffer(buf []byte, length uint64) ([]byte, error) {
	sz, err := allocSize(length, 1)
	if err != nil {
		return buf, err
	}
	if sz > len(buf) {
		buf = make([]byte, sz)
	}
	return buf, nil
}
