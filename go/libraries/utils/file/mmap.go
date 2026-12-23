// Copyright 2025 Dolthub, Inc.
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

package file

import (
	"github.com/edsrzf/mmap-go"

	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"runtime"
)

const (
	uint64Size = 8
	uint32Size = 4
)

// MmapData holds both the page-aligned mapped region, and the actual requested data range
type MmapData struct {
	data         []byte
	originalData mmap.MMap
}

// Windows maps views at its 64KB allocation granularity, not at page boundaries.
var mmapAlignment = func() int64 {
	if runtime.GOOS == "windows" {
		return 64 << 10
	}
	return int64(os.Getpagesize())
}()

func (m MmapData) GetUint64(offset uint64) uint64 {
	return binary.BigEndian.Uint64(m.data[offset : offset+uint64Size])
}

func (m MmapData) GetUint32(offset uint64) uint32 {
	return binary.BigEndian.Uint32(m.data[offset : offset+uint32Size])
}

func (m *MmapData) ReadAt(p []byte, off int64) (int, error) {
	if m.data == nil {
		return 0, errors.New("mmap: closed")
	}
	if off < 0 || int64(len(m.data)) < off {
		return 0, fmt.Errorf("mmap: invalid ReadAt offset %d", off)
	}
	n := copy(p, m.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

// alignRegion returns the region to map in order to have |length| bytes at
// |offset|. It starts at a multiple of |alignment|, which must be a power of two,
// |adjustment| bytes before |offset|. |maxInt| is the largest int there is.
func alignRegion(offset int64, length int, alignment int64, maxInt uint64) (alignedOffset int64, adjustment, adjustedLength int, err error) {
	if offset < 0 || length < 0 || int64(length) > math.MaxInt64-offset {
		return 0, 0, 0, fmt.Errorf("mmap: invalid region of %d bytes at offset %d", length, offset)
	}
	alignedOffset = offset & ^(alignment - 1)
	// Neither of these is more than math.MaxInt64, so this does not wrap.
	adjusted := uint64(offset-alignedOffset) + uint64(length)
	if adjusted > maxInt {
		return 0, 0, 0, fmt.Errorf("mmap: region of %d bytes at offset %d is too large to map", length, offset)
	}
	return alignedOffset, int(offset - alignedOffset), int(adjusted), nil
}

func Mmap(file *os.File, offset int64, length int) (reader *MmapData, err error) {
	// Align offset to page boundary
	alignedOffset, adjustment, adjustedLength, err := alignRegion(offset, length, mmapAlignment, math.MaxInt)
	if err != nil {
		return &MmapData{}, err
	}

	// Map the region
	mappedData, err := mmap.MapRegion(file, adjustedLength, mmap.RDONLY, 0, alignedOffset)
	if err != nil {
		return &MmapData{}, err
	}

	// Return the adjusted slice starting at the actual offset
	reader = &MmapData{
		data:         mappedData[adjustment:adjustedLength],
		originalData: mappedData,
	}

	runtime.SetFinalizer(reader, (*MmapData).Close)
	return reader, err
}

func (m *MmapData) Close() error {
	if m.data == nil {
		return nil
	}
	m.data = nil
	originalData := m.originalData
	m.originalData = nil
	return originalData.Unmap()
}
