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
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	mathrand "math/rand"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/dolthub/dolt/go/store/blobstore"
	"github.com/dolthub/dolt/go/store/chunks"
	"github.com/dolthub/dolt/go/store/hash"
)

func TestTableReaderAllocSize(t *testing.T) {
	const maxInt = uint64(math.MaxInt)
	require.Equal(t, uint64(math.MaxUint32), maxAllocSizeFor("js", "wasm"))
	require.Equal(t, uint64(math.MaxUint32), maxAllocSizeFor("wasip1", "wasm"))
	require.Equal(t, min(maxInt, 1<<40), maxAllocSizeFor("ios", "arm64"))
	require.Equal(t, min(maxInt, 1<<48), maxAllocSizeFor("ios", "amd64"))
	require.Equal(t, min(maxInt, 1<<48), maxAllocSizeFor("darwin", "arm64"))
	require.Equal(t, min(maxInt, 1<<48), maxAllocSizeFor("linux", "amd64"))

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
	mu       sync.Mutex
	requests int
	refused  []int
}

func newRefusingQuota() *refusingQuota {
	return &refusingQuota{UnlimitedQuotaProvider: NewUnlimitedMemQuotaProvider()}
}

func (q *refusingQuota) check(sz int) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.requests++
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

func (q *refusingQuota) AcquireQuotaUint64Slice(ctx context.Context, sz int) ([]uint64, error) {
	if err := q.check(sz * uint64Size); err != nil {
		return nil, err
	}
	return q.UnlimitedQuotaProvider.AcquireQuotaUint64Slice(ctx, sz)
}

func (q *refusingQuota) AcquireQuotaUint32Slice(ctx context.Context, sz int) ([]uint32, error) {
	if err := q.check(sz * uint32Size); err != nil {
		return nil, err
	}
	return q.UnlimitedQuotaProvider.AcquireQuotaUint32Slice(ctx, sz)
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

		q := newRefusingQuota()
		_, err = loadTableIndex(ctx, &Stats{}, hash.Hash{}, count, q, openOpts{}, func([]byte) (uint64, error) {
			t.Fatal("read an index there is no memory for")
			return 0, nil
		})
		require.ErrorIs(t, err, errLargeAlloc)
		require.Equal(t, []int{int(indexSize(count)+footerSize) + offsets}, q.refused)
	}
}

// A footer can claim any number of chunks. That must not be enough to allocate
// memory for them.
func TestParseTableIndexChecksSizeBeforeAllocating(t *testing.T) {
	ctx := context.Background()
	for _, count := range []uint32{1, 2, 1 << 29, 1 << 30, math.MaxUint32} {
		for _, extra := range []int{0, 1, 1000} {
			buff := make([]byte, extra+footerSize)
			writeFooter(buff[extra:], count, 1)

			q := newRefusingQuota()
			_, err := parseTableIndex(ctx, buff, q)
			require.ErrorIs(t, err, ErrWrongBufferSize)
			require.Zero(t, q.requests)
			require.Zero(t, q.Usage())

			// The same thing on disk, where the count comes from the manifest.
			path := filepath.Join(t.TempDir(), "table")
			require.NoError(t, os.WriteFile(path, buff, 0o600))
			q = newRefusingQuota()
			_, err = nomsFileTableReader(ctx, path, hash.Hash{}, count, noopRefCounter{}, q, openOpts{})
			if uint64(len(buff)) >= indexSize(count)+footerSize {
				require.Error(t, err)
			} else {
				require.ErrorIs(t, err, ErrCorruptTableIndex)
				require.Zero(t, q.requests)
			}
			require.Zero(t, q.Usage())
		}
	}
}

// limitAllocSize makes this platform one which can allocate at most |limit| bytes
// at once, for the duration of the test.
func limitAllocSize(t *testing.T, limit uint64) {
	t.Helper()
	old := maxAllocSize
	maxAllocSize = limit
	t.Cleanup(func() { maxAllocSize = old })
}

// hugeTableFile is a table file of which only the footer exists.
type hugeTableFile struct {
	t      *testing.T
	size   int64
	footer []byte
}

func (f hugeTableFile) ReadAt(p []byte, off int64) (int, error) {
	start := f.size - int64(len(f.footer))
	if off < start {
		f.t.Errorf("read %d bytes of the index", len(p))
		return 0, io.ErrUnexpectedEOF
	}
	return copy(p, f.footer[off-start:]), nil
}

func TestAllocSizeOfTableIndex(t *testing.T) {
	ctx := context.Background()

	t.Run("ReadByCopy", func(t *testing.T) {
		if math.MaxInt == math.MaxInt32 {
			t.Skip("an int cannot hold these sizes")
		}
		limitAllocSize(t, maxAllocSizeFor("js", "wasm"))
		const perChunk = prefixTupleSize + lengthSize + hash.SuffixLen
		const most = (math.MaxUint32 - footerSize) / perChunk
		for _, count := range []uint32{most, most + 1, 153_391_690, math.MaxUint32} {
			footer := make([]byte, footerSize)
			writeFooter(footer, count, 1)
			size := int64(indexSize(count) + footerSize)
			q := newRefusingQuota()
			_, err := readTableIndexByCopy(ctx, io.NewSectionReader(hugeTableFile{t, size, footer}, 0, size), q)
			require.Error(t, err)
			if count == most {
				require.ErrorIs(t, err, errLargeAlloc)
				require.Equal(t, []int{int(size)}, q.refused)
			} else {
				require.NotErrorIs(t, err, errLargeAlloc)
				require.Zero(t, q.requests)
			}
			require.Zero(t, q.Usage())
		}
	})

	t.Run("File", func(t *testing.T) {
		var data [][]byte
		for i := range 50 {
			data = append(data, []byte{byte(i), 1, 2, 3})
		}
		table, name, err := buildTable(data)
		require.NoError(t, err)
		path := filepath.Join(t.TempDir(), name.String())
		require.NoError(t, os.WriteFile(path, table, 0o600))
		count := uint32(len(data))
		idxSz := indexSize(count) + footerSize

		limitAllocSize(t, idxSz)
		q := newRefusingQuota()
		cs, err := nomsFileTableReader(ctx, path, name, count, noopRefCounter{}, q, openOpts{deepValidate: true})
		require.NoError(t, err)
		require.NoError(t, cs.close())
		require.Zero(t, q.Usage())

		limitAllocSize(t, idxSz-1)
		q = newRefusingQuota()
		_, err = nomsFileTableReader(ctx, path, name, count, noopRefCounter{}, q, openOpts{})
		require.ErrorContains(t, err, "too large to read")
		require.Zero(t, q.requests)
	})
}

func TestAllocSizeOfArchiveIndex(t *testing.T) {
	ctx := context.Background()
	ta := buildValidateTestArchive(t, 20)
	idxSz := archiveIndexSize(ta.byteSpanCount, ta.chunkCount)
	open := func(ta testArchive, q MemoryQuotaProvider) (*countingReaderAt, archiveReader, error) {
		rd := newCountingReaderAt(ta.data)
		ar, err := newArchiveReader(ctx, rd, ta.name, uint64(len(ta.data)), q, openOpts{}, &Stats{})
		return rd, ar, err
	}

	limitAllocSize(t, idxSz)
	q := newRefusingQuota()
	_, ar, err := open(ta, q)
	require.NoError(t, err)
	require.NoError(t, ar.close())
	require.Zero(t, q.Usage())

	limitAllocSize(t, idxSz-1)
	q = newRefusingQuota()
	rd, _, err := open(ta, q)
	require.ErrorContains(t, err, "too large to read")
	require.Zero(t, q.requests)
	require.Equal(t, 1, rd.readCount(), "only the footer may be read")

	// Without chunks, the decoded byte spans are larger than the whole index.
	footer := archiveFooter{byteSpanCount: 10, indexSize: 10 * uint64Size, fileSize: 1 << 20, formatVersion: archiveFormatVersionMax}
	require.NoError(t, footer.validate())
	limitAllocSize(t, footer.indexSize)
	q = newRefusingQuota()
	_, err = decodeArchiveIndex(ctx, footer, make([]byte, footer.indexSize), q)
	require.ErrorContains(t, err, "too large to read")
	require.Zero(t, q.requests)
	limitAllocSize(t, footer.indexSize+uint64Size)
	idx, err := decodeArchiveIndex(ctx, footer, make([]byte, footer.indexSize), q)
	require.NoError(t, err)
	require.NoError(t, idx.Close())
	require.Zero(t, q.Usage())
}

func TestAllocSizeOfMmapArchiveIndex(t *testing.T) {
	ctx := context.Background()
	ta := buildValidateTestArchive(t, 20)
	idxSz := archiveIndexSize(ta.byteSpanCount, ta.chunkCount)
	path := filepath.Join(t.TempDir(), ta.fileName())
	require.NoError(t, os.WriteFile(path, ta.data, 0o600))
	rd, err := newFileReaderAt(path, true)
	require.NoError(t, err)
	defer rd.Close()

	limitAllocSize(t, idxSz-1)
	_, err = newArchiveReader(ctx, rd, ta.name, uint64(len(ta.data)), NewUnlimitedMemQuotaProvider(), openOpts{}, &Stats{})
	require.ErrorContains(t, err, "too large to map")

	limitAllocSize(t, idxSz)
	ar, err := newArchiveReader(ctx, rd, ta.name, uint64(len(ta.data)), NewUnlimitedMemQuotaProvider(), openOpts{deepValidate: true}, &Stats{})
	require.NoError(t, err)
	require.IsType(t, &mmapIndexReader{}, ar.indexReader)
	require.NoError(t, ar.indexReader.Close())

	// The counts of this archive are fine, but in 32 bits its index has only
	// 25,032,704 bytes, which do not even reach the first prefix.
	const count = 120_000_000
	footer := archiveFooter{
		byteSpanCount: count,
		chunkCount:    count,
		indexSize:     archiveIndexSize(count, count),
		fileSize:      1 << 40,
		formatVersion: archiveFormatVersionMax,
	}
	require.NoError(t, footer.validate())
	span := footer.totalIndexSpan()
	require.Equal(t, uint32(25_032_704), uint32(span.length))
	_, _, err = checkReadRangeWithin(span.offset, spanEnd(span.offset, span.length), math.MaxInt32)
	require.Error(t, err)
	limitAllocSize(t, math.MaxInt32)
	_, err = newMmapIndexReader(rd.f, footer)
	require.ErrorContains(t, err, "too large to map")
}

func TestAllocSizeOfArchiveByteSpan(t *testing.T) {
	ctx := context.Background()
	ta := buildValidateTestArchive(t, 3)
	rd := newCountingReaderAt(ta.data)
	ar, err := newArchiveReader(ctx, rd, ta.name, uint64(len(ta.data)), NewUnlimitedMemQuotaProvider(), openOpts{}, &Stats{})
	require.NoError(t, err)
	defer ar.close()
	rd.reset()

	for _, bs := range []byteSpan{
		{0, maxAllocSize + 1},
		{0, math.MaxUint64},
		{math.MaxUint64 - 5, 10},
		{math.MaxInt64 + 1, 1},
	} {
		_, err = ar.readByteSpan(ctx, bs, &Stats{})
		require.Error(t, err, "%d + %d", bs.offset, bs.length)
	}

	// Dictionaries are read ahead of the chunks, and not in a batch with them.
	dict := ar.getByteSpanByID(1)
	h := reconstructHashFromPrefixAndSuffix(ar.indexReader.getPrefix(0), ar.indexReader.getSuffix(0))
	acs := &archiveChunkSource{aRdr: ar, refs: noopRefCounter{}, blockSize: s3BlockSize}
	getMany := func() error {
		_, _, err := runGetMany(t, 4, func(ctx context.Context, eg *errgroup.Group) (bool, gcBehavior, error) {
			return acs.getMany(ctx, eg, []getRecord{{a: &h, prefix: h.Prefix()}}, func(context.Context, *chunks.Chunk) {}, nil, &Stats{})
		})
		return err
	}
	limitAllocSize(t, dict.length-1)
	require.ErrorContains(t, getMany(), "invalid read")
	_, err = ar.get(ctx, h, &Stats{})
	require.ErrorContains(t, err, "invalid read")
	require.Zero(t, rd.readCount())

	limitAllocSize(t, dict.length)
	require.NoError(t, getMany())
	require.Equal(t, 2, rd.readCount())
}

// closeCountingBlobstore counts the bytes read from the readers it returned, and
// how many of those are still open.
type closeCountingBlobstore struct {
	*blobstore.InMemoryBlobstore
	gets, open, read int
}

type closeCountingReader struct {
	io.ReadCloser
	bs *closeCountingBlobstore
}

func (b *closeCountingBlobstore) Get(ctx context.Context, key string, br blobstore.BlobRange) (io.ReadCloser, uint64, string, error) {
	rc, sz, ver, err := b.InMemoryBlobstore.Get(ctx, key, br)
	if err != nil {
		return nil, 0, "", err
	}
	b.gets++
	b.open++
	return closeCountingReader{rc, b}, sz, ver, nil
}

func (r closeCountingReader) Read(p []byte) (int, error) {
	n, err := r.ReadCloser.Read(p)
	r.bs.read += n
	return n, err
}

func (r closeCountingReader) Close() error {
	r.bs.open--
	return r.ReadCloser.Close()
}

func TestAllocSizeOfBlobstoreArchive(t *testing.T) {
	ctx := context.Background()
	const count = 64
	archive, name, _ := buildArchiveBytes(t, count, 1024, nil)
	idxSz := archiveIndexSize(count, count)

	for _, c := range []struct {
		name  string
		count uint32
		limit uint64
		// What it takes to find out that the archive is too large.
		gets, requests, read int
	}{
		{"Tail", count, archiveTailEstimate(count) - 1, 1, 0, 0},
		// With too low a count the index has to be read separately.
		{"Index", 0, idxSz - 1, 1, 1, int(archiveTailEstimate(0))},
	} {
		t.Run(c.name, func(t *testing.T) {
			require.Less(t, archiveTailEstimate(0), idxSz)
			bs := &closeCountingBlobstore{InMemoryBlobstore: blobstore.NewInMemoryBlobstore("")}
			_, err := bs.Put(ctx, name.String()+ArchiveFileSuffix, int64(len(archive)), bytes.NewReader(archive))
			require.NoError(t, err)

			limitAllocSize(t, c.limit)
			q := newRefusingQuota()
			_, err = newBSArchiveChunkSource(ctx, bs, name, c.count, q, openOpts{}, &Stats{})
			require.ErrorContains(t, err, "too large to read")
			require.Equal(t, c.gets, bs.gets)
			require.Equal(t, c.read, bs.read)
			require.Zero(t, bs.open, "leaked a reader")
			require.Equal(t, c.requests, q.requests)
			require.Zero(t, q.Usage())

			limitAllocSize(t, max(archiveTailEstimate(c.count), idxSz+uint64Size))
			cs, err := newBSArchiveChunkSource(ctx, bs, name, c.count, q, openOpts{deepValidate: true}, &Stats{})
			require.NoError(t, err)
			require.NoError(t, cs.close())
			require.Zero(t, bs.open, "leaked a reader")
			require.Zero(t, q.Usage())
		})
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

// Table files cannot have more chunks than fit in a uint32, and archives are more
// limited than that. Conjoins which stay within the limits must ask for all of the
// memory they are going to write to, and ones which do not must be refused.
func TestConjoinPlanCountLimits(t *testing.T) {
	if math.MaxInt == math.MaxInt32 || maxAllocSize == math.MaxUint32 {
		t.Skip("these indexes do not fit in memory at all")
	}
	const most = math.MaxUint32
	const fifth = most / 5
	require.EqualValues(t, uint32(most), uint32(5*fifth))
	const mostChunks, mostSpans = math.MaxInt32, math.MaxUint32 - 1
	archiveAlloc := func(chunks, byteSpans uint64) uint64 {
		return chunks*uint64(stagedChunkRefSize) + byteSpans*uint64(byteSpanSize)
	}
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
		{"ArchiveMost", planArchiveConjoin, sources{countedArchive(mostChunks-1, mostSpans-2), countedArchive(1, 2)}, archiveAlloc(mostChunks, mostSpans)},
		{"ArchiveMostChunks", planArchiveConjoin, sources{countedArchive(1<<30, 5), countedArchive(1<<30-1, 5)}, archiveAlloc(mostChunks, 10)},
		{"ArchiveMostSpans", planArchiveConjoin, sources{countedArchive(5, 1<<31), countedArchive(5, 1<<31-2)}, archiveAlloc(10, mostSpans)},
		{"ArchiveMostChunksWithTable", planArchiveConjoin, sources{countedArchive(mostChunks-7, 1), countedTable(7)}, archiveAlloc(mostChunks, 8)},
		// Every chunk of a table file gets a span of its own.
		{"ArchiveMostSpansWithTable", planArchiveConjoin, sources{countedArchive(5, mostSpans-7), countedTable(7)}, archiveAlloc(12, mostSpans)},
		{"ArchiveTooManyChunks", planArchiveConjoin, sources{countedArchive(1<<30, 5), countedArchive(1<<30, 5)}, 0},
		{"ArchiveTooManyChunksInOne", planArchiveConjoin, sources{countedArchive(mostChunks, 5), countedArchive(1, 1)}, 0},
		// Dictionaries take up spans which no chunk accounts for.
		{"ArchiveTooManySpans", planArchiveConjoin, sources{countedArchive(5, mostSpans), countedArchive(1, 1)}, 0},
		{"ArchiveTooManyChunksWithTable", planArchiveConjoin, sources{countedArchive(mostChunks-7, 1), countedTable(8)}, 0},
		{"ArchiveTooManySpansWithTable", planArchiveConjoin, sources{countedArchive(5, mostSpans-7), countedTable(8)}, 0},
		{"ArchiveWraps", planArchiveConjoin, sources{countedArchive(most, most), countedArchive(1, 1)}, 0},
		// This many are fine for a table file.
		{"ArchiveTooManyInTable", planArchiveConjoin, sources{countedTable(mostChunks), countedArchive(1, 1)}, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			q := newRefusingQuota()
			_, err := c.plan(context.Background(), c.sources, q, &Stats{})
			if c.alloc == 0 {
				require.ErrorIs(t, err, errConjoinTooLarge)
				require.Zero(t, q.requests, "asked for memory before checking the counts")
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
func (tooLargeConjoiner) chooseConjoinees([]tableSpec, *tableSet) ([]tableSpec, error) {
	return inlineConjoiner{maxTables: 2}.chooseConjoinees(specsWithCounts(math.MaxUint32, math.MaxUint32), nil)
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

func TestAllocSizeOfTableRecord(t *testing.T) {
	ctx := context.Background()
	small, large := []byte("small"), bytes.Repeat([]byte("0123456789abcdef"), 4)
	for i := range large {
		large[i] ^= byte(i * 7)
	}
	data, name, err := buildTable([][]byte{small, large})
	require.NoError(t, err)
	idx, err := parseTableIndexByCopy(ctx, data, NewUnlimitedMemQuotaProvider())
	require.NoError(t, err)
	rd := newCountingReaderAt(data)
	tr, err := newTableReader(ctx, idx, rd, s3BlockSize)
	require.NoError(t, err)
	src := chunkSourceAdapter{tr, name}
	defer src.close()

	h := computeAddr(large)
	entry, ok, err := idx.lookup(&h)
	require.NoError(t, err)
	require.True(t, ok)

	limitAllocSize(t, uint64(entry.Length())-1)
	_, _, err = tr.get(ctx, h, nil, &Stats{})
	require.ErrorContains(t, err, "invalid read")
	require.Zero(t, rd.readCount())
	got, _, err := tr.get(ctx, computeAddr(small), nil, &Stats{})
	require.NoError(t, err)
	require.Equal(t, small, got)

	limitAllocSize(t, uint64(entry.Length()))
	got, _, err = tr.get(ctx, h, nil, &Stats{})
	require.NoError(t, err)
	require.Equal(t, large, got)

	// All it takes to claim a record of 2 GiB is an index of 48 bytes.
	hugeHash := rawTableHash(0)
	index := make([]byte, indexSize(1)+footerSize)
	require.Len(t, index, 48)
	binary.BigEndian.PutUint64(index, hugeHash.Prefix())
	binary.BigEndian.PutUint32(index[lengthsOffset(1):], 1<<31)
	writeFooter(index[indexSize(1):], 1, 1<<31)
	hugeIdx, err := parseTableIndexByCopy(ctx, index, NewUnlimitedMemQuotaProvider())
	require.NoError(t, err)
	rd = newCountingReaderAt(index)
	huge, err := newTableReader(ctx, hugeIdx, rd, s3BlockSize)
	require.NoError(t, err)
	defer huge.close()
	limitAllocSize(t, math.MaxInt32)
	_, _, err = huge.get(ctx, hugeHash, nil, &Stats{})
	require.ErrorContains(t, err, "invalid read")
	require.Zero(t, rd.readCount())
}

func TestAllocSizeOfArchiveIteration(t *testing.T) {
	ctx := context.Background()
	iterate := func(ar archiveReader, tolerant bool) (got [][]byte, errs []error) {
		cb := func(c chunks.Chunk) { got = append(got, c.Data()) }
		acs := &archiveChunkSource{aRdr: ar, refs: noopRefCounter{}}
		if tolerant {
			acs.tolerantIterateAllChunks(ctx, cb, func(err error) { errs = append(errs, err) }, &Stats{})
		} else if err := acs.iterateAllChunks(ctx, cb, &Stats{}); err != nil {
			errs = append(errs, err)
		}
		return got, errs
	}

	t.Run("Data", func(t *testing.T) {
		rng := mathrand.New(mathrand.NewSource(1))
		data := [][]byte{[]byte("first"), make([]byte, len(defaultDict)+100), []byte("last")}
		rng.Read(data[1])
		ar, _ := createMixedCompressionArchive(t, data, map[int]bool{0: true, 1: true}, 1, "")
		defer ar.close()
		span := ar.getByteSpanByID(3)
		require.Greater(t, span.length, uint64(len(data[1])))

		limitAllocSize(t, span.length-1)
		got, errs := iterate(ar, false)
		require.Len(t, errs, 1)
		require.Equal(t, data[:1], got, "%v", errs)
		require.ErrorContains(t, errs[0], "cannot read byte span 3")
		got, errs = iterate(ar, true)
		require.Equal(t, [][]byte{data[0], data[2]}, got, "the chunks around it are fine")
		require.Len(t, errs, 1)
		require.ErrorContains(t, errs[0], "cannot read byte span 3")

		limitAllocSize(t, span.length)
		for _, tolerant := range []bool{false, true} {
			got, errs = iterate(ar, tolerant)
			require.Empty(t, errs)
			require.Equal(t, data, got)
		}
	})

	t.Run("Dictionary", func(t *testing.T) {
		ta := buildValidateTestArchive(t, 3)
		ar, err := ta.open(t, openOpts{})
		require.NoError(t, err)
		defer ar.close()
		limitAllocSize(t, ar.getByteSpanByID(1).length-1)
		got, errs := iterate(ar, false)
		require.Empty(t, got)
		require.Len(t, errs, 1)
		require.ErrorContains(t, errs[0], "cannot read byte span 1")
		got, errs = iterate(ar, true)
		require.Empty(t, got)
		require.Len(t, errs, 4)
		require.ErrorContains(t, errs[0], "cannot read byte span 1")
		for _, err := range errs[1:] {
			require.ErrorContains(t, err, "failed dictionary")
		}
	})

	t.Run("GrowBuffer", func(t *testing.T) {
		limitAllocSize(t, math.MaxInt32)
		buf := make([]byte, 10)
		same, err := growBuffer(buf, 10)
		require.NoError(t, err)
		require.Equal(t, &buf[0], &same[0])
		grown, err := growBuffer(buf, 11)
		require.NoError(t, err)
		require.Len(t, grown, 11)
		for _, length := range []uint64{1 << 31, 1 << 32, math.MaxUint64} {
			same, err = growBuffer(buf, length)
			require.Error(t, err)
			require.Equal(t, &buf[0], &same[0])
		}
	})
}
