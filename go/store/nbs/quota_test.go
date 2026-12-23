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
	"os"
	"path/filepath"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/require"
)

var errQuotaTest = errors.New("no more quota")

// recordingQuota remembers the size of everything acquired from and released to
// it. Unless |failAt| is negative, it refuses that acquisition, counting from 0.
type recordingQuota struct {
	*UnlimitedQuotaProvider
	failAt             int
	acquired, released []int
}

func newRecordingQuota() *recordingQuota {
	return &recordingQuota{UnlimitedQuotaProvider: NewUnlimitedMemQuotaProvider(), failAt: -1}
}

func (q *recordingQuota) record(sz int) error {
	if len(q.acquired) == q.failAt {
		return errQuotaTest
	}
	q.acquired = append(q.acquired, sz)
	return nil
}

func (q *recordingQuota) AcquireQuotaByteSlice(ctx context.Context, sz int) ([]byte, error) {
	if err := q.record(sz); err != nil {
		return nil, err
	}
	return q.UnlimitedQuotaProvider.AcquireQuotaByteSlice(ctx, sz)
}

func (q *recordingQuota) AcquireQuotaUint64Slice(ctx context.Context, sz int) ([]uint64, error) {
	if err := q.record(sz * uint64Size); err != nil {
		return nil, err
	}
	return q.UnlimitedQuotaProvider.AcquireQuotaUint64Slice(ctx, sz)
}

func (q *recordingQuota) AcquireQuotaUint32Slice(ctx context.Context, sz int) ([]uint32, error) {
	if err := q.record(sz * uint32Size); err != nil {
		return nil, err
	}
	return q.UnlimitedQuotaProvider.AcquireQuotaUint32Slice(ctx, sz)
}

func (q *recordingQuota) AcquireQuotaBytes(ctx context.Context, sz int) error {
	if err := q.record(sz); err != nil {
		return err
	}
	return q.UnlimitedQuotaProvider.AcquireQuotaBytes(ctx, sz)
}

func (q *recordingQuota) ReleaseQuotaBytes(sz int) {
	q.released = append(q.released, sz)
	q.UnlimitedQuotaProvider.ReleaseQuotaBytes(sz)
}

// requireReleasedAsAcquired checks that nothing was added up before it was
// released. Every size acquired fits in an int, and so do these.
func (q *recordingQuota) requireReleasedAsAcquired(t *testing.T) {
	t.Helper()
	require.ElementsMatch(t, q.acquired, q.released)
	require.Zero(t, q.Usage())
}

// hugeBytes is hugeByteSpans for bytes.
//
//go:nocheckptr
func hugeBytes(n uint64) []byte {
	return unsafe.Slice(new(byte), n)
}

func TestAllocSizeOfQuotaReleases(t *testing.T) {
	ctx := context.Background()

	// The index of a table file with this many chunks can be loaded if an int has
	// 32 bits, but one cannot hold the size of everything that takes.
	const count = 67_108_864
	const indexBytes, offsetBytes = 1_879_048_212, 268_435_456
	require.EqualValues(t, indexBytes, indexSize(count)+footerSize)
	offsetSz, err := offsets1Size(count)
	require.NoError(t, err)
	require.Equal(t, offsetBytes, offsetSz)
	total := uint64(indexBytes) + offsetBytes
	require.Greater(t, total, uint64(math.MaxInt32))
	require.EqualValues(t, -2_147_483_628, int32(uint32(total)))

	t.Run("HeldQuota", func(t *testing.T) {
		q := newRecordingQuota()
		held := heldQuota{q: q}
		for _, sz := range []int{indexBytes, offsetBytes, 0} {
			require.NoError(t, q.AcquireQuotaBytes(ctx, sz))
			held.add(sz)
		}
		require.Equal(t, total, q.Usage())
		held.release()
		q.requireReleasedAsAcquired(t)
		held.release()
		q.requireReleasedAsAcquired(t)
	})

	t.Run("HugeTableIndex", func(t *testing.T) {
		if math.MaxInt == math.MaxInt32 || maxAllocSize == math.MaxUint32 {
			t.Skip("there cannot be slices like this")
		}
		q := newRecordingQuota()
		require.NoError(t, q.AcquireQuotaBytes(ctx, indexBytes))
		require.NoError(t, q.AcquireQuotaBytes(ctx, offsetBytes))
		refCnt := int32(1)
		idx := onHeapTableIndex{
			q:            q,
			refCnt:       &refCnt,
			prefixTuples: hugeBytes(count * prefixTupleSize),
			offsets1:     hugeBytes(offsetBytes),
			offsets2:     hugeBytes(count * lengthSize),
			suffixes:     hugeBytes(count * 12),
			footer:       hugeBytes(footerSize),
			count:        count,
		}
		require.NoError(t, idx.Close())
		q.requireReleasedAsAcquired(t)
	})

	t.Run("TableIndex", func(t *testing.T) {
		table, name, err := buildTable(testChunks)
		require.NoError(t, err)
		path := filepath.Join(t.TempDir(), name.String())
		require.NoError(t, os.WriteFile(path, table, 0o600))
		q := newRecordingQuota()
		cs, err := nomsFileTableReader(ctx, path, name, uint32(len(testChunks)), noopRefCounter{}, q, openOpts{})
		require.NoError(t, err)
		require.NoError(t, cs.close())
		require.Len(t, q.acquired, 2)
		q.requireReleasedAsAcquired(t)
	})

	// failEverywhere calls |f| with a quota that refuses the first acquisition, then
	// the second, and so on, until |f| succeeds.
	failEverywhere := func(t *testing.T, f func(q *recordingQuota) error) {
		for failAt := 0; ; failAt++ {
			q := newRecordingQuota()
			q.failAt = failAt
			err := f(q)
			q.requireReleasedAsAcquired(t)
			if err == nil {
				require.Greater(t, failAt, 1)
				return
			}
			require.ErrorIs(t, err, errQuotaTest)
			require.Len(t, q.acquired, failAt)
		}
	}

	t.Run("ArchiveIndex", func(t *testing.T) {
		ta := buildValidateTestArchive(t, 5)
		failEverywhere(t, func(q *recordingQuota) error {
			rd := newCountingReaderAt(ta.data)
			ar, err := newArchiveReader(ctx, rd, ta.name, uint64(len(ta.data)), q, openOpts{}, &Stats{})
			if err != nil {
				return err
			}
			return ar.close()
		})
	})

	// openAll opens |files| with |q|, and then forgets that it was used.
	openAll := func(t *testing.T, q *recordingQuota, files ...testArchive) (srcs chunkSources) {
		dir := t.TempDir()
		p := newFSTablePersister(dir, q, false)
		failAt := q.failAt
		q.failAt = -1
		for _, ta := range files {
			require.NoError(t, os.WriteFile(filepath.Join(dir, ta.fileName()), ta.data, 0o600))
			cs, err := p.Open(ctx, ta.name, ta.chunkCount, openOpts{}, &Stats{})
			require.NoError(t, err)
			srcs = append(srcs, cs)
		}
		q.acquired, q.released, q.failAt = nil, nil, failAt
		return srcs
	}
	archive := buildSpanTestArchive(t, 30, 30, 30)
	records := rawRecords(50, 30)
	table := buildRawTestTable(t, records, 0, 1)
	otherTable := buildRawTestTable(t, rawRecords(40, 40, 20), 0, 1, 2)
	for _, c := range []struct {
		name  string
		files []testArchive
	}{
		{"TableConjoin", []testArchive{table, otherTable}},
		{"ArchiveConjoin", []testArchive{archive, buildSpanTestArchive(t, 60, 40)}},
		{"MixedConjoin", []testArchive{table, archive, otherTable}},
	} {
		t.Run(c.name, func(t *testing.T) {
			failEverywhere(t, func(q *recordingQuota) error {
				srcs := openAll(t, q, c.files...)
				plan, err := planRangeCopyConjoin(ctx, srcs, q, &Stats{})
				if err == nil {
					plan.closer()
				}
				require.ElementsMatch(t, q.acquired, q.released)
				acquired, released := q.acquired, q.released
				for _, src := range srcs {
					require.NoError(t, src.close())
				}
				q.acquired, q.released = acquired, released
				return err
			})
		})
	}
	t.Run("CorruptMixedConjoin", func(t *testing.T) {
		q := newRecordingQuota()
		srcs := openAll(t, q, buildRawTestTable(t, records, 1, 1), archive)
		_, err := planRangeCopyConjoin(ctx, srcs, q, &Stats{})
		require.ErrorIs(t, err, ErrCorruptTableIndex)
		require.NotEmpty(t, q.acquired)
		require.ElementsMatch(t, q.acquired, q.released)
		for _, src := range srcs {
			require.NoError(t, src.close())
		}
		require.Zero(t, q.Usage())
	})
}
