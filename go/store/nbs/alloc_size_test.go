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
	"context"
	"errors"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/store/chunks"
	"github.com/dolthub/dolt/go/store/hash"
)

func TestTableReaderAllocSize(t *testing.T) {
	require.Equal(t, uint64(math.MaxUint32), maxAllocSizeFor("wasm"))
	require.LessOrEqual(t, maxAllocSizeFor("arm64"), uint64(math.MaxInt))

	sz, err := allocSize(3, 5)
	require.NoError(t, err)
	require.Equal(t, 15, sz)
	sz, err = allocSize(maxAllocSize, 1)
	require.NoError(t, err)
	require.Equal(t, maxAllocSize, uint64(sz))
	for _, c := range []struct {
		count    uint64
		elemSize int
	}{
		{maxAllocSize + 1, 1},
		{maxAllocSize/8 + 1, 8},
		{math.MaxUint64, 1},
		// These wrap around to something small.
		{1 << 63, 2},
		{math.MaxUint64/8 + 2, 8},
	} {
		_, err = allocSize(c.count, c.elemSize)
		require.Error(t, err, "%d * %d", c.count, c.elemSize)
	}
}

var errLargeAlloc = errors.New("not allocating that")

// refusingQuota refuses to allocate more than 1 GiB, and remembers how much it
// was asked for. With it tests can go up to the limits of a file format without
// having the memory for that.
type refusingQuota struct {
	*UnlimitedQuotaProvider
	refused []int
}

func newRefusingQuota() *refusingQuota {
	return &refusingQuota{UnlimitedQuotaProvider: NewUnlimitedMemQuotaProvider()}
}

func (q *refusingQuota) check(sz int) error {
	if sz < 0 || sz > 1<<30 {
		q.refused = append(q.refused, sz)
		return errLargeAlloc
	}
	return nil
}

func (q *refusingQuota) AcquireQuotaByteSlice(ctx context.Context, sz int) ([]byte, error) {
	if err := q.check(sz); err != nil {
		return nil, err
	}
	return q.UnlimitedQuotaProvider.AcquireQuotaByteSlice(ctx, sz)
}

func (q *refusingQuota) AcquireQuotaBytes(ctx context.Context, sz int) error {
	if err := q.check(sz); err != nil {
		return err
	}
	return q.UnlimitedQuotaProvider.AcquireQuotaBytes(ctx, sz)
}

func TestTableReaderIndexAllocationDoesNotWrap(t *testing.T) {
	if math.MaxInt == math.MaxInt32 || maxAllocSize == math.MaxUint32 {
		t.Skip("these indexes do not fit in memory at all")
	}
	ctx := context.Background()
	for _, count := range []uint32{
		1<<30 - 2, // the last one for which a uint32 holds the size of the offsets
		1 << 30,
		math.MaxUint32,
	} {
		offsets := int(uint64(count-count/2) * 8)
		sz, err := offsets1Size(count)
		require.NoError(t, err)
		require.Equal(t, offsets, sz)

		footer := make([]byte, footerSize)
		writeFooter(footer, count, 1)
		q := newRefusingQuota()
		_, err = parseTableIndex(ctx, footer, q)
		require.ErrorIs(t, err, errLargeAlloc)
		require.Equal(t, []int{offsets}, q.refused)
		require.Zero(t, q.Usage())

		q = newRefusingQuota()
		_, err = loadTableIndex(ctx, &Stats{}, hash.Hash{}, count, q, openOpts{}, func([]byte) (uint64, error) {
			t.Fatal("read an index there is no memory for")
			return 0, nil
		})
		require.ErrorIs(t, err, errLargeAlloc)
		require.Equal(t, []int{int(indexSize(count)+footerSize) + offsets}, q.refused)
	}
}

// countedSource is a table file which only knows how many chunks it has.
type countedSource struct {
	chunkSource
	chunks uint32
}

type countedIndex struct {
	tableIndex
	chunks uint32
}

func (s countedSource) index() (tableIndex, error)       { return countedIndex{chunks: s.chunks}, nil }
func (s countedSource) uncompressedLen() (uint64, error) { return 0, nil }
func (s countedSource) hash() hash.Hash                  { return hash.Hash{} }
func (i countedIndex) chunkCount() uint32                { return i.chunks }

func countedTable(chunks uint32) sourceWithSize {
	return sourceWithSize{countedSource{chunks: chunks}, uint64(chunks)}
}

func countedArchive(chunks, byteSpans uint32) sourceWithSize {
	src := &archiveChunkSource{}
	src.aRdr.footer.chunkCount = chunks
	src.aRdr.footer.byteSpanCount = byteSpans
	return sourceWithSize{src, uint64(chunks) + uint64(byteSpans)}
}

// Neither format can count further than a uint32. Conjoins which stay within
// that must ask for all of the memory they are going to write to, and ones which
// do not must be refused.
func TestConjoinPlanCountLimits(t *testing.T) {
	if math.MaxInt == math.MaxInt32 || maxAllocSize == math.MaxUint32 {
		t.Skip("these indexes do not fit in memory at all")
	}
	const most = math.MaxUint32
	const fifth = most / 5
	require.EqualValues(t, uint32(most), uint32(5*fifth))
	type sources = []sourceWithSize

	for _, c := range []struct {
		name    string
		plan    func(context.Context, []sourceWithSize, MemoryQuotaProvider, *Stats) (compactionPlan, error)
		sources sources
		// The size of the first big allocation, or 0 if there must not be one.
		alloc uint64
	}{
		{"TableMost", planTableConjoin, sources{countedTable(most - 1), countedTable(1)}, indexSize(most) + footerSize},
		{"TableMostInFive", planTableConjoin, sources{countedTable(fifth), countedTable(fifth + 1), countedTable(fifth - 1), countedTable(fifth + 2), countedTable(fifth - 2)}, indexSize(most) + footerSize},
		{"TableTooMany", planTableConjoin, sources{countedTable(most), countedTable(1)}, 0},
		// The total is 4 in a uint32.
		{"TableWraps", planTableConjoin, sources{countedTable(fifth + 1), countedTable(fifth + 1), countedTable(fifth + 1), countedTable(fifth + 1), countedTable(fifth + 1)}, 0},
		{"ArchiveMost", planArchiveConjoin, sources{countedArchive(most-1, most-2), countedArchive(1, 2)}, most*uint64(byteSpanSize) + most*uint64(stagedChunkRefSize)},
		{"ArchiveMostWithTable", planArchiveConjoin, sources{countedArchive(most-1, most-1), countedTable(1)}, most*uint64(byteSpanSize) + most*uint64(stagedChunkRefSize)},
		{"ArchiveTooManyChunks", planArchiveConjoin, sources{countedArchive(most, 5), countedArchive(1, 1)}, 0},
		// Dictionaries take up spans which no chunk accounts for.
		{"ArchiveTooManySpans", planArchiveConjoin, sources{countedArchive(5, most), countedArchive(1, 1)}, 0},
		{"ArchiveTooManyWithTable", planArchiveConjoin, sources{countedArchive(most, most), countedTable(1)}, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			q := newRefusingQuota()
			_, err := c.plan(context.Background(), c.sources, q, &Stats{})
			if c.alloc == 0 {
				require.ErrorIs(t, err, errConjoinTooLarge)
				require.Empty(t, q.refused)
			} else {
				require.ErrorIs(t, err, errLargeAlloc)
				require.Equal(t, []int{int(c.alloc)}, q.refused)
			}
			require.Zero(t, q.Usage())
		})
	}
}

// tooLargeConjoiner always wants to conjoin, and never can.
type tooLargeConjoiner struct{}

func (tooLargeConjoiner) conjoinRequired(*tableSet) bool { return true }
func (tooLargeConjoiner) chooseConjoinees([]tableSpec) ([]tableSpec, error) {
	return inlineConjoiner{maxTables: 2}.chooseConjoinees(specsWithCounts(math.MaxUint32, math.MaxUint32))
}

// Having tables which are too large to conjoin must not make a store read-only.
func TestConjoinTooLargeDoesNotFailCommit(t *testing.T) {
	ctx := context.Background()
	st, _, _ := makeTestLocalStore(t, 64)
	defer st.Close()
	st.conjoiner = tooLargeConjoiner{}

	last := hash.Hash{}
	for _, data := range []string{"one", "two", "three"} {
		c := chunks.NewChunk([]byte(data))
		require.NoError(t, st.Put(ctx, c, noopGetAddrs))
		ok, err := st.Commit(ctx, c.Hash(), last)
		require.NoError(t, err)
		require.True(t, ok)
		last = c.Hash()
	}
	require.Positive(t, st.conjoinFailed.Load())
	require.Contains(t, st.lastConjoinErr, errConjoinTooLarge.Error())
}
