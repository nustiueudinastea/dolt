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
var maxAllocSize = maxAllocSizeFor(runtime.GOARCH)

func maxAllocSizeFor(goarch string) uint64 {
	if goarch == "wasm" {
		// An int has 64 bits here, but the address space only has 32.
		return math.MaxUint32
	}
	// The most address bits the runtime uses on any other 64-bit platform is 48.
	return min(uint64(math.MaxInt), 1<<48)
}

// allocSize returns the number of bytes taken up by |count| elements of
// |elemSize| bytes, or an error if they cannot be allocated together.
func allocSize(count uint64, elemSize int) (int, error) {
	hi, sz := bits.Mul64(count, uint64(elemSize))
	if hi != 0 || sz > maxAllocSize {
		return 0, fmt.Errorf("cannot allocate %d elements of %d bytes", count, elemSize)
	}
	return int(sz), nil
}
