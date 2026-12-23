// Copyright 2019 Dolthub, Inc.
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
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"math"
	mathrand "math/rand"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/dolthub/dolt/go/store/chunks"
	"github.com/dolthub/dolt/go/store/hash"
)

func TestCompressedChunkIsEmpty(t *testing.T) {
	if !EmptyCompressedChunk.IsEmpty() {
		t.Fatal("EmptyCompressedChunkIsEmpty() should equal true.")
	}
	if !(CompressedChunk{}).IsEmpty() {
		t.Fatal("CompressedChunk{}.IsEmpty() should equal true.")
	}
}

func TestCanReadAhead(t *testing.T) {
	type expected struct {
		end uint64
		can bool
	}
	type testCase struct {
		rec       offsetRec
		start     uint64
		end       uint64
		blockSize uint64
		ex        expected
	}
	for _, c := range []testCase{
		testCase{offsetRec{offset: 8191, length: 2048}, 0, 4096, 4096, expected{end: 10239, can: true}},
		testCase{offsetRec{offset: 8191, length: 2048}, 0, 4096, 2048, expected{end: 4096, can: false}},
		testCase{offsetRec{offset: 2048, length: 2048}, 0, 4096, 2048, expected{end: 4096, can: true}},
		testCase{offsetRec{offset: (1 << 27), length: 2048}, 0, 128 * 1024 * 1024, 4096, expected{end: 134217728, can: false}},
	} {
		end, can := canReadAhead(c.rec, c.start, c.end, c.blockSize)
		assert.Equal(t, c.ex.end, end)
		assert.Equal(t, c.ex.can, can)
	}
}

func TestTableReaderIndexQuota(t *testing.T) {
	// Write a simple archive file which has non-sense chunks which claim to be snappy encoded.
	dir := t.TempDir()
	writer, err := NewCmpChunkTableWriter(dir)
	require.NoError(t, err)
	t.Cleanup(func() {
		writer.Remove()
	})

	var h hash.Hash
	_, err = io.ReadFull(rand.Reader, h[:])
	tableFilePath := filepath.Join(dir, h.String())
	var bytes [1024]byte
	count := 1024
	for i := 0; i < count; i++ {
		_, err := io.ReadFull(rand.Reader, bytes[:])
		require.NoError(t, err)
		chunk := chunks.NewChunk(bytes[:])
		cmpChunk := ChunkToCompressedChunk(chunk)
		_, err = writer.AddChunk(cmpChunk)
		require.NoError(t, err)
	}
	_, _, err = writer.Finish()
	require.NoError(t, err)
	err = writer.FlushToFile(tableFilePath)
	require.NoError(t, err)

	t.Run("Success", func(t *testing.T) {
		ctx := t.Context()
		q := NewUnlimitedMemQuotaProvider()
		assert.Equal(t, uint64(0), q.Usage())
		// stats := &Stats{}
		reader, err := nomsFileTableReader(ctx, tableFilePath, h, uint32(count), noopRefCounter{}, q, openOpts{})
		require.NoError(t, err)
		// Immediately after opening the quota acocunts for in memory index.
		expectedQuotaUsage :=
			indexSize(uint32(count)) + // The bytes for the index
				footerSize + // The footer
				uint64(offsetSize*(count/2)) // The offset bytes, for half the chunks. The other half reuses buff.
		assert.Equal(t, expectedQuotaUsage, q.Usage())
		// Cloning doesn't change quota usage.
		cloned, err := reader.clone()
		require.NoError(t, err)
		assert.Equal(t, expectedQuotaUsage, q.Usage())
		// Closing the original keeps the quota while cloned is around.
		require.NoError(t, reader.close())
		assert.Equal(t, expectedQuotaUsage, q.Usage())
		// Closing the clone does release the quota.
		require.NoError(t, cloned.close())
		assert.Equal(t, uint64(0), q.Usage())
	})
}

func TestTableReaderGroupSpansWithLimit(t *testing.T) {
	const blockSize, limit = 10, 100
	const huge = math.MaxUint64
	type spans = []byteSpan
	for _, c := range []struct {
		name  string
		spans spans
		runs  []spanRun
	}{
		{"Empty", nil, nil},
		{"Single", spans{{5, 5}}, []spanRun{{5, 10, 0, 1}}},
		{"ExactlyCap", spans{{0, 60}, {60, 40}}, []spanRun{{0, 100, 0, 2}}},
		{"ExactlyCapAwayFromZero", spans{{7, 60}, {67, 40}}, []spanRun{{7, 107, 0, 2}}},
		{"CapPlusOne", spans{{0, 60}, {60, 41}}, []spanRun{{0, 60, 0, 1}, {60, 101, 1, 1}}},
		{"GapCountsTowardCap", spans{{0, 60}, {65, 36}}, []spanRun{{0, 60, 0, 1}, {65, 101, 1, 1}}},
		{"GapAtBlockSize", spans{{0, 10}, {20, 10}}, []spanRun{{0, 30, 0, 2}}},
		{"GapPastBlockSize", spans{{0, 10}, {21, 10}}, []spanRun{{0, 10, 0, 1}, {21, 31, 1, 1}}},
		{"OversizedAlone", spans{{0, 500}}, []spanRun{{0, 500, 0, 1}}},
		{"OversizedThenAdjacent", spans{{0, 500}, {500, 1}}, []spanRun{{0, 500, 0, 1}, {500, 501, 1, 1}}},
		{"AdjacentThenOversized", spans{{0, 1}, {1, 500}}, []spanRun{{0, 1, 0, 1}, {1, 501, 1, 1}}},
		{"RepeatedOversized", spans{{50, 500}, {50, 500}, {50, 500}}, []spanRun{{50, 550, 0, 3}}},
		{"ContainedInOversized", spans{{50, 500}, {60, 5}, {540, 10}, {551, 5}}, []spanRun{{50, 550, 0, 3}, {551, 556, 3, 1}}},
		{"ContainedDoesNotShrinkEnd", spans{{0, 50}, {10, 5}, {50, 10}}, []spanRun{{0, 60, 0, 3}}},
		{"OverlapWithinCap", spans{{0, 50}, {40, 60}}, []spanRun{{0, 100, 0, 2}}},
		{"OverlapPastCap", spans{{0, 50}, {40, 61}}, []spanRun{{0, 50, 0, 1}, {40, 101, 1, 1}}},
		{"EndsAtMaxOffset", spans{{huge - 20, 10}, {huge - 10, 10}}, []spanRun{{huge - 20, huge, 0, 2}}},
		{"WrappingSpanIsNotMerged", spans{{0, 10}, {10, huge}}, []spanRun{{0, 10, 0, 1}, {10, huge, 1, 1}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			runs := groupSpansWithLimit(len(c.spans), func(i int) byteSpan { return c.spans[i] }, blockSize, limit)
			require.Equal(t, c.runs, runs)
		})
	}

	// Whatever the input, every span must be covered by the run it is counted
	// in, and only a lone oversized span may exceed the cap.
	t.Run("Random", func(t *testing.T) {
		rng := mathrand.New(mathrand.NewSource(1))
		for iter := 0; iter < 2000; iter++ {
			in := make(spans, rng.Intn(40))
			for i := range in {
				in[i] = byteSpan{uint64(rng.Intn(1000)), uint64(1 + rng.Intn(150))}
			}
			sort.Slice(in, func(i, j int) bool { return in[i].offset < in[j].offset })
			spanAt := func(i int) byteSpan { return in[i] }

			next := 0
			for _, run := range groupSpansWithLimit(len(in), spanAt, blockSize, limit) {
				require.Equal(t, next, run.first)
				require.Positive(t, run.count)
				var longest uint64
				for _, sp := range in[run.first : run.first+run.count] {
					require.GreaterOrEqual(t, sp.offset, run.start)
					require.LessOrEqual(t, sp.offset+sp.length, run.end)
					longest = max(longest, sp.length)
				}
				if run.end-run.start > limit {
					require.Equal(t, longest, run.end-run.start)
				}
				next += run.count
			}
			require.Equal(t, len(in), next)

			// Remote readers must keep asking for exactly the ranges they did.
			for _, unlimited := range []uint64{0, maxReadSize, maxReadSize + 1} {
				require.Equal(t, groupSpans(len(in), spanAt, blockSize), groupSpansWithLimit(len(in), spanAt, blockSize, unlimited))
			}
		}
	})

	t.Run("DefaultMayOvershoot", func(t *testing.T) {
		in := spans{{0, maxReadSize - 1}, {maxReadSize - 1, 1000}}
		spanAt := func(i int) byteSpan { return in[i] }
		require.Len(t, groupSpansWithLimit(2, spanAt, blockSize, 0), 1)
		require.Len(t, groupSpansWithLimit(2, spanAt, blockSize, maxReadSize-1), 2)
	})
}

// The runs a remote reader gets were always right for spans which make sense.
// This is how they were computed when nothing checked for ones which do not.
func TestTableReaderGroupSpansRemote(t *testing.T) {
	const blockSize = 10
	reference := func(spans []byteSpan) (runs []spanRun) {
		for i, span := range spans {
			if n := len(runs); n > 0 {
				cur := &runs[n-1]
				if newEnd, canRead := canReadAhead(offsetRec{offset: span.offset, length: uint32(span.length)}, cur.start, cur.end, blockSize); canRead {
					cur.end = max(newEnd, span.offset+span.length)
					cur.count++
					continue
				}
			}
			runs = append(runs, spanRun{span.offset, span.offset + span.length, i, 1})
		}
		return runs
	}
	rng := mathrand.New(mathrand.NewSource(1))
	for iter := 0; iter < 2000; iter++ {
		in := make([]byteSpan, rng.Intn(40))
		for i := range in {
			in[i] = byteSpan{uint64(rng.Intn(1000)), uint64(1 + rng.Intn(50))}
			if iter%2 == 0 {
				// Enough to reach maxReadSize, too.
				in[i].length *= maxReadSize / 100
				in[i].offset *= maxReadSize / 100
			}
		}
		sort.Slice(in, func(i, j int) bool { return in[i].offset < in[j].offset })
		require.Equal(t, reference(in), groupSpans(len(in), func(i int) byteSpan { return in[i] }, blockSize))
	}

	const huge = math.MaxUint64
	for _, c := range []struct {
		name  string
		spans []byteSpan
		runs  []spanRun
	}{
		{"EndsAtMaxOffset", []byteSpan{{huge - 20, 10}, {huge - 10, 10}}, []spanRun{{huge - 20, huge, 0, 2}}},
		{"FirstWraps", []byteSpan{{huge - 5, 10}}, []spanRun{{huge - 5, huge, 0, 1}}},
		{"NextWraps", []byteSpan{{huge - 20, 10}, {huge - 10, 20}}, []spanRun{{huge - 20, huge, 0, 2}}},
		{"LongSpanWraps", []byteSpan{{0, 10}, {10, huge}}, []spanRun{{0, huge, 0, 2}}},
		{"ContainedWraps", []byteSpan{{0, 10}, {5, huge}}, []spanRun{{0, huge, 0, 2}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			runs := groupSpans(len(c.spans), func(i int) byteSpan { return c.spans[i] }, blockSize)
			require.Equal(t, c.runs, runs)
			_, _, err := checkReadRange(runs[0].start, runs[0].end)
			require.Error(t, err)
		})
	}

	// A big request for neighbouring chunks is one read, and only costs as much.
	t.Run("DenseAllocation", func(t *testing.T) {
		const count = 100_000
		spanAt := func(i int) byteSpan { return byteSpan{uint64(i) * 100, 100} }
		var runs []spanRun
		require.LessOrEqual(t, testing.AllocsPerRun(10, func() {
			runs = groupSpansWithLimit(count, spanAt, blockSize, 0)
		}), 1.0)
		require.Equal(t, []spanRun{{0, count * 100, 0, count}}, runs)
		require.LessOrEqual(t, cap(runs), 8, "space was reserved for every span")
	})
}

func TestTableReaderCheckReadRange(t *testing.T) {
	off, n, err := checkReadRange(10, 15)
	require.NoError(t, err)
	require.Equal(t, int64(10), off)
	require.Equal(t, 5, n)
	for _, r := range [][2]uint64{{5, 4}, {0, math.MaxUint64}, {math.MaxUint64 - 5, math.MaxUint64}, {1, math.MaxInt64 + 1}} {
		_, _, err = checkReadRange(r[0], r[1])
		require.Error(t, err, "[%d, %d)", r[0], r[1])
	}

	// How much can be allocated depends on the platform, and not only on how
	// big an int is there. The offset is not subject to that.
	for _, limit := range []uint64{
		maxAllocSizeFor("js", "wasm"),
		maxAllocSizeFor("ios", "arm64"),
		maxAllocSizeFor("linux", "arm64"),
		// An int still has to hold the length.
		math.MaxUint64,
	} {
		most := min(limit, uint64(math.MaxInt))
		for _, start := range []uint64{0, 1 << 40} {
			if start+most <= math.MaxInt64 {
				off, n, err := checkReadRangeWithin(start, start+most, limit)
				require.NoError(t, err)
				require.Equal(t, start, uint64(off))
				require.Positive(t, n)
				require.Equal(t, most, uint64(n))
			}
			_, _, err = checkReadRangeWithin(start, start+most+1, limit)
			require.Error(t, err)
		}
	}
	_, _, err = checkReadRange(0, maxAllocSize+1)
	require.Error(t, err)
}

func TestTableReaderSpanEnd(t *testing.T) {
	const huge = math.MaxUint64
	for _, c := range [][3]uint64{
		{0, 0, 0}, {3, 4, 7}, {huge, 0, huge}, {huge - 4, 4, huge},
		{huge - 4, 5, huge}, {huge, 1, huge}, {1, huge, huge}, {huge, huge, huge},
	} {
		require.Equal(t, c[2], spanEnd(c[0], c[1]), "%d + %d", c[0], c[1])
	}
}

// recordingReaderAt notes the size of every read made through it.
type recordingReaderAt struct {
	tableReaderAt
	mu    *sync.Mutex
	sizes *[]int
}

func newRecordingReaderAt(r tableReaderAt) recordingReaderAt {
	return recordingReaderAt{r, new(sync.Mutex), new([]int)}
}

func (r recordingReaderAt) ReadAtWithStats(ctx context.Context, p []byte, off int64, stats *Stats) (int, error) {
	r.mu.Lock()
	*r.sizes = append(*r.sizes, len(p))
	r.mu.Unlock()
	return r.tableReaderAt.ReadAtWithStats(ctx, p, off, stats)
}

func (r recordingReaderAt) clone() (tableReaderAt, error) {
	c, err := r.tableReaderAt.clone()
	return recordingReaderAt{c, r.mu, r.sizes}, err
}

func TestTableReaderLocalReadSize(t *testing.T) {
	ctx := t.Context()
	// 10 MiB of incompressible 1 MiB chunks, plus one bigger than the cap.
	data := make(map[hash.Hash][]byte)
	for i := 0; i < 11; i++ {
		buf := make([]byte, 1<<20)
		if i == 5 {
			buf = make([]byte, localMaxReadSize+(1<<20))
		}
		_, err := io.ReadFull(rand.Reader, buf)
		require.NoError(t, err)
		c := chunks.NewChunk(buf)
		data[c.Hash()] = buf
	}
	hashes := make(hash.HashSet)
	for h := range data {
		hashes.Insert(h)
	}

	write := func(t *testing.T, level chunks.GCArchiveLevel) (dir string, name hash.Hash) {
		dir = t.TempDir()
		w, err := newTableWriterFromArchiveLevel(level)
		require.NoError(t, err)
		defer w.Cancel()
		for h, buf := range data {
			_, err = w.AddChunk(ChunkToCompressedChunk(chunks.NewChunkWithHash(h, buf)))
			require.NoError(t, err)
		}
		_, filename, err := w.Finish()
		require.NoError(t, err)
		name, ok := fileNameToAddr(filename)
		require.True(t, ok)
		require.NoError(t, w.FlushToFile(filepath.Join(dir, filename)))
		return dir, name
	}

	readAll := func(t *testing.T, cs chunkSource) {
		got := make(map[hash.Hash][]byte)
		var mu sync.Mutex
		eg, egCtx := errgroup.WithContext(ctx)
		remaining, gcb, dispatchErr := cs.getManyCompressed(egCtx, eg, toGetRecords(hashes), func(_ context.Context, tc ToChunker) {
			c, err := tc.ToChunk()
			if !assert.NoError(t, err) {
				return
			}
			mu.Lock()
			defer mu.Unlock()
			got[c.Hash()] = c.Data()
		}, nil, &Stats{})
		// Whatever happened, the caller closes |cs| once this returns, so there
		// must not be any reads left. Their error is also the interesting one:
		// if one fails, dispatching the rest is merely canceled.
		require.NoError(t, eg.Wait())
		require.NoError(t, dispatchErr)
		require.False(t, remaining)
		require.Equal(t, gcBehavior_Continue, gcb)
		require.Equal(t, data, got)
	}

	checkLocal := func(t *testing.T, sizes []int) {
		oversized := 0
		for _, sz := range sizes {
			if sz > localMaxReadSize {
				oversized++
			}
		}
		require.Equal(t, 1, oversized, "only the oversized chunk may exceed the cap: %v", sizes)
		require.Greater(t, len(sizes), 2)
	}

	for _, level := range []chunks.GCArchiveLevel{chunks.NoArchive, chunks.SimpleArchive} {
		name := "Table"
		if level != chunks.NoArchive {
			name = "Archive"
		}
		t.Run(name, func(t *testing.T) {
			dir, addr := write(t, level)
			q := NewUnlimitedMemQuotaProvider()
			opened, err := newFileTableReader(ctx, dir, addr, uint32(len(data)), q, false, noopRefCounter{}, openOpts{}, &Stats{})
			require.NoError(t, err)

			// Point |cs| at a recorder, and return where its cap lives.
			instrument := func(cs chunkSource) (*[]int, *uint64) {
				switch cs := cs.(type) {
				case *fileTableReader:
					rec := newRecordingReaderAt(cs.r)
					cs.r = rec
					return rec.sizes, &cs.maxReadSize
				case *archiveChunkSource:
					rec := newRecordingReaderAt(cs.aRdr.reader)
					cs.aRdr.reader = rec
					return rec.sizes, &cs.maxReadSize
				default:
					t.Fatalf("unexpected chunk source %T", cs)
					return nil, nil
				}
			}

			sizes, limit := instrument(opened)
			require.EqualValues(t, localMaxReadSize, *limit)
			readAll(t, opened)
			checkLocal(t, *sizes)

			// A clone, which is what most of the store reads through, keeps it.
			cloned, err := opened.clone()
			require.NoError(t, err)
			clonedSizes, clonedLimit := instrument(cloned)
			require.EqualValues(t, localMaxReadSize, *clonedLimit)
			readAll(t, cloned)
			checkLocal(t, *clonedSizes)

			// Left unset, as it is for remote sources, it is one big read.
			*clonedLimit = 0
			*clonedSizes = nil
			readAll(t, cloned)
			require.Len(t, *clonedSizes, 1)
			require.Greater(t, (*clonedSizes)[0], 10<<20)

			require.NoError(t, cloned.close())
			require.NoError(t, opened.close())
			require.Zero(t, q.Usage())
		})
	}

	// Splitting reads must not lose track of errors in any one of them.
	t.Run("CorruptChunk", func(t *testing.T) {
		dir, addr := write(t, chunks.NoArchive)
		path := filepath.Join(dir, addr.String())
		f, err := os.OpenFile(path, os.O_RDWR, 0)
		require.NoError(t, err)
		// Well past the first read, and well inside the chunk data.
		var b [1]byte
		_, err = f.ReadAt(b[:], 9<<20)
		require.NoError(t, err)
		b[0] ^= 0xff
		_, err = f.WriteAt(b[:], 9<<20)
		require.NoError(t, err)
		require.NoError(t, f.Close())

		cs, err := newFileTableReader(ctx, dir, addr, uint32(len(data)), &UnlimitedQuotaProvider{}, false, noopRefCounter{}, openOpts{}, &Stats{})
		require.NoError(t, err)
		defer cs.close()
		eg, egCtx := errgroup.WithContext(ctx)
		_, _, dispatchErr := cs.getManyCompressed(egCtx, eg, toGetRecords(hashes), func(context.Context, ToChunker) {}, nil, &Stats{})
		workerErr := eg.Wait()
		require.ErrorContains(t, workerErr, "checksum error")
		// The failed read may cancel the group before every read was started.
		require.True(t, dispatchErr == nil || errors.Is(dispatchErr, context.Canceled), "%v", dispatchErr)
	})
}

func TestTableReaderDefaultReadSize(t *testing.T) {
	data, name, err := buildTable([][]byte{[]byte("hello"), []byte("goodbye")})
	require.NoError(t, err)
	ti, err := parseTableIndexByCopy(t.Context(), data, &UnlimitedQuotaProvider{})
	require.NoError(t, err)
	tr, err := newTableReader(t.Context(), ti, tableReaderAtFromBytes(data), s3BlockSize)
	require.NoError(t, err)
	src := chunkSourceAdapter{tr, name}
	defer src.close()
	require.Zero(t, tr.maxReadSize)
	cloned, err := src.clone()
	require.NoError(t, err)
	defer cloned.close()
	require.Zero(t, cloned.(*chunkSourceAdapter).maxReadSize)
}

// iterateTable returns the chunks |tr| iterates over, and the errors it gives. If
// |tolerant| is not set, there is at most one.
func iterateTable(tr tableReader, tolerant bool) (got map[hash.Hash][]byte, errs []error) {
	got = make(map[hash.Hash][]byte)
	cb := func(c chunks.Chunk) { got[c.Hash()] = c.Data() }
	if tolerant {
		tr.tolerantIterateAllChunks(context.Background(), cb, func(err error) { errs = append(errs, err) }, &Stats{})
	} else if err := tr.iterateAllChunks(context.Background(), cb, &Stats{}); err != nil {
		errs = append(errs, err)
	}
	return got, errs
}

func TestTableReaderIterate(t *testing.T) {
	ctx := t.Context()
	rng := mathrand.New(mathrand.NewSource(1))
	// randomTable returns a table of incompressible chunks with the given sizes, and
	// what is in it. The address of a chunk is not the hash of its data.
	randomTable := func(t *testing.T, ordinals []uint32, sizes ...int) (testArchive, [][]byte, []hash.Hash) {
		data, records, hashes := make([][]byte, len(sizes)), make([][]byte, len(sizes)), make([]hash.Hash, len(sizes))
		for i, size := range sizes {
			data[i] = make([]byte, size)
			rng.Read(data[i])
			records[i] = ChunkToCompressedChunk(chunks.NewChunk(data[i])).FullCompressedChunk
			hashes[i] = rawTableHash(i)
		}
		if ordinals == nil {
			for i := range sizes {
				ordinals = append(ordinals, uint32(i))
			}
		}
		return buildRawTestTable(t, records, ordinals...), data, hashes
	}
	open := func(t *testing.T, ta testArchive, r tableReaderAt) tableReader {
		idx, err := parseTableIndexByCopy(ctx, ta.data, &UnlimitedQuotaProvider{})
		require.NoError(t, err)
		tr, err := newTableReader(ctx, idx, r, fileBlockSize)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, tr.close()) })
		return tr
	}

	for _, tolerant := range []bool{false, true} {
		t.Run(fmt.Sprintf("Tolerant=%v", tolerant), func(t *testing.T) {
			t.Run("Oversized", func(t *testing.T) {
				ta, data, hashes := randomTable(t, nil, 100, localMaxReadSize+1, 100, localMaxReadSize+(2<<20), localMaxReadSize)
				got, errs := iterateTable(open(t, ta, tableReaderAtFromBytes(ta.data)), tolerant)
				require.Empty(t, errs)
				require.Len(t, got, len(data))
				for i, h := range hashes {
					require.True(t, bytes.Equal(data[i], got[h]), "chunk %d", i)
				}
			})

			t.Run("OversizedAllocation", func(t *testing.T) {
				ta, data, hashes := randomTable(t, nil, 100, localMaxReadSize+1, 100)
				tr := open(t, ta, tableReaderAtFromBytes(ta.data))
				limitAllocSize(t, localMaxReadSize)
				got, errs := iterateTable(tr, tolerant)
				require.Len(t, errs, 1)
				require.ErrorContains(t, errs[0], "cannot allocate")
				expected := map[hash.Hash][]byte{hashes[0]: data[0]}
				if tolerant {
					expected[hashes[2]] = data[2]
				}
				require.Equal(t, expected, got)
			})

			// The buffer still holds the previous record, with a checksum that is right.
			t.Run("Truncated", func(t *testing.T) {
				for _, size := range []int{100, 100_000, localMaxReadSize + 1} {
					ta, data, hashes := randomTable(t, nil, size, size, size)
					record := int(ta.indexStart) / 3
					require.EqualValues(t, 3*record, ta.indexStart)
					for _, left := range []int{0, 1, record - 1} {
						file := tableReaderAtFromBytes(ta.data[:record+left])
						for name, r := range map[string]tableReaderAt{"EOF": file, "NoError": silentReaderAt{file}} {
							got, errs := iterateTable(open(t, ta, r), tolerant)
							require.Len(t, errs, 1, "%s after %d of %d bytes", name, left, record)
							require.True(t, errors.Is(errs[0], io.EOF) || errors.Is(errs[0], io.ErrUnexpectedEOF), "%v", errs[0])
							require.ErrorContains(t, errs[0], hashes[1].String())
							require.Equal(t, map[hash.Hash][]byte{hashes[0]: data[0]}, got)
						}
					}
				}
			})

			// The first two chunks claim the same record, and none has the second.
			t.Run("RepeatedOrdinal", func(t *testing.T) {
				ta, data, _ := randomTable(t, []uint32{0, 0, 2}, 100, 100, 100)
				got, errs := iterateTable(open(t, ta, tableReaderAtFromBytes(ta.data)), tolerant)
				require.Len(t, errs, 1)
				require.ErrorIs(t, errs[0], ErrCorruptTableIndex)
				expected := [][]byte{data[0]}
				if tolerant {
					expected = append(expected, data[2])
				}
				var values [][]byte
				for _, v := range got {
					values = append(values, v)
				}
				require.ElementsMatch(t, expected, values)
			})
		})
	}
}

// silentReaderAt does not return an error when it runs out of data.
type silentReaderAt struct {
	tableReaderAt
}

func (r silentReaderAt) ReadAtWithStats(ctx context.Context, p []byte, off int64, stats *Stats) (int, error) {
	n, err := r.tableReaderAt.ReadAtWithStats(ctx, p, off, stats)
	if errors.Is(err, io.EOF) {
		err = nil
	}
	return n, err
}

func TestTableReaderCalcReads(t *testing.T) {
	ctx := t.Context()
	const size = 2 << 20
	ta := buildRawTestTable(t, rawRecords(size, size, size), 0, 1, 2)
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, ta.fileName()), ta.data, 0o600))
	cs, err := newFileTableReader(ctx, dir, ta.name, ta.chunkCount, &UnlimitedQuotaProvider{}, false, noopRefCounter{}, openOpts{}, &Stats{})
	require.NoError(t, err)
	defer cs.close()
	ftr := cs.(*fileTableReader)
	require.EqualValues(t, localMaxReadSize, ftr.maxReadSize)
	rec := newRecordingReaderAt(ftr.r)
	ftr.r = rec

	for _, c := range []struct {
		name   string
		limit  uint64
		chunks []int
		reads  int
	}{
		{"Local", localMaxReadSize, []int{0, 1, 2}, 2},
		{"LocalTwo", localMaxReadSize, []int{1, 2}, 1},
		{"LocalApart", localMaxReadSize, []int{0, 2}, 2},
		{"Default", 0, []int{0, 1, 2}, 1},
		{"Remote", maxReadSize, []int{0, 1, 2}, 1},
		{"RemoteApart", maxReadSize, []int{0, 2}, 2},
	} {
		t.Run(c.name, func(t *testing.T) {
			ftr.maxReadSize = c.limit
			*rec.sizes = nil
			hashes := make(hash.HashSet)
			for _, i := range c.chunks {
				hashes.Insert(rawTableHash(i))
			}
			eg, egCtx := errgroup.WithContext(ctx)
			remaining, _, err := ftr.getManyCompressed(egCtx, eg, toGetRecords(hashes), func(context.Context, ToChunker) {}, nil, &Stats{})
			require.NoError(t, err)
			require.NoError(t, eg.Wait())
			require.False(t, remaining)
			require.Len(t, *rec.sizes, c.reads)

			// This is what CalcReads does for a store.
			ts := &tableSet{upstream: chunkSourceSet{ta.name: ftr}}
			reads, split, remaining, gcb, err := tableSetCalcReads(ts, toGetRecords(hashes), 0, nil)
			require.NoError(t, err)
			require.Equal(t, gcBehavior_Continue, gcb)
			require.False(t, split)
			require.False(t, remaining)
			require.Equal(t, c.reads, reads)
			require.Len(t, *rec.sizes, c.reads, "calculating reads must not read")
		})
	}
}
