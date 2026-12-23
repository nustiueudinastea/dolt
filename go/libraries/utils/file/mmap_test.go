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

package file

import (
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMmapOffsets(t *testing.T) {
	data := make([]byte, 256<<10)
	rand.New(rand.NewSource(0)).Read(data)
	path := filepath.Join(t.TempDir(), "data")
	require.NoError(t, os.WriteFile(path, data, 0644))
	f, err := os.Open(path)
	require.NoError(t, err)
	defer f.Close()

	const length = 1024
	// Page aligned and unaligned offsets which are not multiples of Windows' 64KB allocation granularity.
	for _, off := range []int64{0, 13, 4096, 4096 + 13, 64<<10 + 4096, 200<<10 + 7} {
		m, err := Mmap(f, off, length)
		require.NoError(t, err, "offset %d", off)
		got := make([]byte, length)
		_, err = m.ReadAt(got, 0)
		require.NoError(t, err)
		require.Equal(t, data[off:off+length], got, "offset %d", off)
		require.NoError(t, m.Close())
	}
}

func TestMmapAlignRegion(t *testing.T) {
	const page, granularity = 4 << 10, 64 << 10
	// This is the largest int on 32-bit platforms, whatever it is on this one.
	const maxInt32 = math.MaxInt32
	for _, c := range []struct {
		offset     int64
		length     int
		alignment  int64
		aligned    int64
		adjustment int
	}{
		{0, 0, page, 0, 0},
		{0, maxInt32, page, 0, 0},
		{page, maxInt32, page, page, 0},
		{page + 1, maxInt32 - 1, page, page, 1},
		{2*page - 1, maxInt32 - (page - 1), page, page, page - 1},
		{granularity + page, maxInt32 - page, granularity, granularity, page},
		// Files can be larger than an int.
		{1<<40 + 5, 100, page, 1 << 40, 5},
		{math.MaxInt64 - 100, 100, page, math.MaxInt64 - (page - 1), page - 1 - 100},
	} {
		aligned, adjustment, length, err := alignRegion(c.offset, c.length, c.alignment, maxInt32)
		require.NoError(t, err, "%+v", c)
		require.Equal(t, c.aligned, aligned, "%+v", c)
		require.Equal(t, c.adjustment, adjustment, "%+v", c)
		require.Equal(t, c.adjustment+c.length, length, "%+v", c)
	}
	for _, c := range []struct {
		offset    int64
		length    int
		alignment int64
	}{
		// The length would do if it did not have to be adjusted.
		{page + 1, maxInt32, page},
		{2*page - 1, maxInt32 - (page - 1) + 1, page},
		{granularity + page, maxInt32 - page + 1, granularity},
		{math.MaxInt64 - 100, 101, page},
		{math.MaxInt64, math.MaxInt, page},
		{-1, 1, page},
		{0, -1, page},
		{0, math.MinInt, page},
	} {
		_, _, _, err := alignRegion(c.offset, c.length, c.alignment, maxInt32)
		require.Error(t, err, "%+v", c)
	}
	// With the adjustment this does not fit in any int.
	_, _, _, err := alignRegion(1, math.MaxInt, page, math.MaxInt)
	require.Error(t, err)
}

func TestMmapInvalidRegion(t *testing.T) {
	f, err := os.Create(filepath.Join(t.TempDir(), "data"))
	require.NoError(t, err)
	defer f.Close()
	// A negative length would otherwise map the whole file.
	for _, length := range []int{-1, math.MinInt} {
		_, err = Mmap(f, 0, length)
		require.ErrorContains(t, err, "invalid region")
	}
	_, err = Mmap(f, -1, 1)
	require.ErrorContains(t, err, "invalid region")
}
