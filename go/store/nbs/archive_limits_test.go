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
	"math"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/require"

	dherrors "github.com/nustiueudinastea/dolt/go/libraries/utils/errors"
	"github.com/nustiueudinastea/dolt/go/store/chunks"
	"github.com/nustiueudinastea/dolt/go/store/hash"
)

// hugeByteSpans returns a slice which claims to have |n| elements, but only has
// memory for the first. It is there to be counted, not to be used. An int must be
// able to hold |n|, which it cannot everywhere.
//
//go:nocheckptr
func hugeByteSpans(n uint64) stagedByteSpanSlice {
	return unsafe.Slice(new(byteSpan), n)
}

// hugeChunkRefs is hugeByteSpans for chunks.
//
//go:nocheckptr
func hugeChunkRefs(n uint64) stagedChunkRefSlice {
	return unsafe.Slice(new(stagedChunkRef), n)
}

func TestArchiveWriterCountLimits(t *testing.T) {
	if math.MaxInt == math.MaxInt32 || maxAllocSize == math.MaxUint32 {
		t.Skip("there cannot be this many")
	}
	h := chunks.NewChunk([]byte("one more")).Hash()
	newWriter := func(numChunks, numByteSpans uint64, st stage) (*archiveWriter, *FixedBufferByteSink) {
		sink := NewFixedBufferByteSink(make([]byte, 4096))
		aw := newArchiveWriterWithSink(sink)
		aw.stagedChunks, aw.stagedBytes = hugeChunkRefs(numChunks), hugeByteSpans(numByteSpans)
		aw.workflowStage = st
		return aw, sink
	}
	requireRefused := func(t *testing.T, aw *archiveWriter, sink *FixedBufferByteSink, err error) {
		t.Helper()
		require.ErrorIs(t, err, errArchiveTooLarge)
		require.Zero(t, sink.pos, "wrote something")
		require.Zero(t, aw.bytesWritten)
		require.Empty(t, aw.seenChunks)
	}

	t.Run("ByteSpan", func(t *testing.T) {
		aw, sink := newWriter(1, maxArchiveByteSpans, stageByteSpan)
		_, err := aw.writeByteSpan([]byte("data"))
		requireRefused(t, aw, sink, err)
		require.Equal(t, uint64(maxArchiveByteSpans), uint64(len(aw.stagedBytes)))
	})
	t.Run("Chunk", func(t *testing.T) {
		aw, sink := newWriter(maxArchiveChunks, 2, stageByteSpan)
		requireRefused(t, aw, sink, aw.stageZStdChunk(h, 1, 2))
		requireRefused(t, aw, sink, aw.stageSnappyChunk(h, 1))
		require.Equal(t, uint64(maxArchiveChunks), uint64(len(aw.stagedChunks)))
	})
	for _, c := range []struct {
		name              string
		chunks, byteSpans uint64
	}{
		{"Chunks", maxArchiveChunks + 1, 1},
		{"ByteSpans", 1, maxArchiveByteSpans + 1},
		// These are 1 in a uint32.
		{"ChunksWrap", math.MaxUint32 + 2, 1},
		{"ByteSpansWrap", 1, math.MaxUint32 + 2},
	} {
		t.Run("Index"+c.name, func(t *testing.T) {
			aw, sink := newWriter(c.chunks, c.byteSpans, stageIndex)
			requireRefused(t, aw, sink, aw.writeIndex())
		})
		t.Run("Footer"+c.name, func(t *testing.T) {
			aw, sink := newWriter(c.chunks, c.byteSpans, stageFooter)
			requireRefused(t, aw, sink, aw.writeFooter())
		})
	}
	t.Run("FooterMost", func(t *testing.T) {
		aw, sink := newWriter(maxArchiveChunks, maxArchiveByteSpans, stageFooter)
		aw.indexLen = archiveIndexSize(maxArchiveByteSpans, maxArchiveChunks)
		require.NoError(t, aw.writeFooter())
		// Whatever can be written can be read.
		footer, err := buildArchiveFooter(hash.Hash{}, aw.indexLen+sink.pos, sink.buff[:sink.pos])
		require.NoError(t, err)
		require.Equal(t, uint32(maxArchiveChunks), footer.chunkCount)
		require.Equal(t, uint32(maxArchiveByteSpans), footer.byteSpanCount)
	})
}

// useDefaultDict makes |asw| compress chunks as they are added, rather than wait
// for enough of them to build a dictionary.
func useDefaultDict(t *testing.T, asw *ArchiveStreamWriter) {
	t.Helper()
	bundle, err := NewDecompBundle(defaultDict)
	require.NoError(t, err)
	id, err := asw.writer.writeByteSpan(defaultDict)
	require.NoError(t, err)
	asw.snappyDict, asw.snappyQueue = bundle, nil
	asw.dictMap[bundle.contentKey] = id
}

// The number of chunks in an ArchiveStreamWriter ends up in the manifest, and must
// neither wrap around nor be more than the archive can have.
func TestArchiveStreamWriterCountLimit(t *testing.T) {
	ctx := context.Background()
	source, hashes := createTestArchive(t, 1, [][]byte{[]byte("first"), []byte("second"), []byte("third")}, "{}")
	var fromArchive, fromTable []ToChunker
	for i, h := range hashes {
		tc, err := source.getAsToChunker(ctx, h, &Stats{})
		require.NoError(t, err)
		fromArchive = append(fromArchive, tc)
		fromTable = append(fromTable, ChunkToCompressedChunk(fakeChunks(3)[i]))
	}
	newWriter := func(t *testing.T, count int32) *ArchiveStreamWriter {
		asw, err := NewArchiveStreamWriter(t.TempDir())
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, asw.Cancel()) })
		asw.chunkCount = count
		return asw
	}

	for name, tcs := range map[string][]ToChunker{"Archive": fromArchive, "Snappy": fromTable} {
		t.Run(name, func(t *testing.T) {
			asw := newWriter(t, maxArchiveChunks-2)
			if name == "Snappy" {
				useDefaultDict(t, asw)
			}
			for _, tc := range tcs[:2] {
				_, err := asw.AddChunk(tc)
				require.NoError(t, err)
			}
			require.Equal(t, maxArchiveChunks, asw.ChunkCount())
			written := asw.writer.bytesWritten
			for range 2 {
				_, err := asw.AddChunk(tcs[2])
				require.ErrorIs(t, err, errArchiveTooLarge)
				require.Equal(t, maxArchiveChunks, asw.ChunkCount())
				require.Equal(t, written, asw.writer.bytesWritten)
				require.False(t, asw.SeenChunk(tcs[2].Hash()))
			}
		})
	}

	// Chunks which are waiting for a dictionary are only counted in the end.
	t.Run("Queued", func(t *testing.T) {
		for _, c := range []struct {
			count int32
			ok    bool
		}{{maxArchiveChunks - 3, true}, {maxArchiveChunks - 2, false}, {maxArchiveChunks, false}} {
			asw := newWriter(t, c.count)
			for _, tc := range fromTable {
				_, err := asw.AddChunk(tc)
				require.NoError(t, err)
			}
			_, _, err := asw.Finish()
			if c.ok {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, errArchiveTooLarge)
			}
			require.Equal(t, maxArchiveChunks, asw.ChunkCount())
		}
	})
}

// A GC which finds too many chunks for its archive must fail, and leave the store
// with the tables it has.
func TestGCArchiveCountLimit(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct {
		name string
		// Whether the writer already has a dictionary. If so it refuses a chunk when
		// that is added, and otherwise when the archive is finished.
		compressing bool
	}{{"Save", true}, {"Finalize", false}} {
		t.Run(c.name, func(t *testing.T) {
			tmp := sinkTempDir(t)
			d := newTestDAG(4)
			st, dir, q := openDAGStore(t, d)
			files, specs := tableFilesIn(t, dir), st.upstream.specs

			ms, err := st.MarkAndSweepChunks(ctx, dagAddrs, keepAll, st, chunks.GCConfig{
				Mode:                chunks.GCMode_Full,
				ArchiveLevel:        chunks.SimpleArchive,
				IncrementalFileSize: chunks.IncrementalGCTablesDisabled,
			}, false)
			require.NoError(t, err)
			sweeper := ms.(*markAndSweeper)
			asw := sweeper.gcc.writer.(*ArchiveStreamWriter)
			// One less than it takes.
			asw.chunkCount = int32(maxArchiveChunks - len(d.live) + 1)

			if c.compressing {
				useDefaultDict(t, asw)
				require.ErrorIs(t, sweeper.SaveHashes(ctx, hash.NewHashSet(d.root)), errArchiveTooLarge)
			} else {
				require.NoError(t, sweeper.SaveHashes(ctx, hash.NewHashSet(d.root)))
			}
			for range 2 {
				fin, err := sweeper.Finalize(ctx)
				require.ErrorIs(t, err, errArchiveTooLarge)
				require.Nil(t, fin)
				require.ErrorIs(t, sweeper.SaveHashes(ctx, hash.NewHashSet(d.root)), errArchiveTooLarge)
			}
			require.Equal(t, maxArchiveChunks, asw.ChunkCount())
			require.NoError(t, sweeper.Close(ctx))
			assertNoSinkFiles(t, tmp)

			require.Equal(t, files, tableFilesIn(t, dir))
			require.Equal(t, specs, st.upstream.specs)
			require.NoError(t, st.PruneTableFiles(ctx))
			require.NoError(t, st.Close())
			require.Zero(t, q.Usage())
			contents := make(map[hash.Hash][]byte)
			for h, c := range d.live {
				contents[h] = c.Data()
			}
			verifyAllChunksReadable(t, ctx, dir, contents)
		})
	}
}

func TestArchiveLimitsStreamWriterFull(t *testing.T) {
	newWriter := func(t *testing.T, count int32) *ArchiveStreamWriter {
		asw, err := NewArchiveStreamWriter(t.TempDir())
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, asw.Cancel()) })
		asw.chunkCount = count
		return asw
	}
	t.Run("Chunks", func(t *testing.T) {
		require.False(t, newWriter(t, 0).Full())
		require.False(t, newWriter(t, maxArchiveChunks-1).Full())
		require.True(t, newWriter(t, maxArchiveChunks).Full())
	})
	// Every chunk which was let in has to fit when the archive is finished.
	t.Run("Queued", func(t *testing.T) {
		asw := newWriter(t, maxArchiveChunks-2)
		for _, c := range fakeChunks(2) {
			require.False(t, asw.Full())
			_, err := asw.AddChunk(ChunkToCompressedChunk(c))
			require.NoError(t, err)
		}
		require.True(t, asw.Full())
		_, _, err := asw.Finish()
		require.NoError(t, err)
	})
	t.Run("ByteSpans", func(t *testing.T) {
		if math.MaxInt == math.MaxInt32 || maxAllocSize == math.MaxUint32 {
			t.Skip("there cannot be this many")
		}
		// The data of a chunk and two dictionaries.
		const next = 3
		asw := newWriter(t, 1)
		asw.writer.stagedBytes = hugeByteSpans(maxArchiveByteSpans - next)
		require.False(t, asw.Full())
		asw.writer.stagedBytes = hugeByteSpans(maxArchiveByteSpans - next + 1)
		require.True(t, asw.Full())
	})
}

func TestArchiveRangeLimits(t *testing.T) {
	const most = math.MaxUint32
	rng, err := archiveRange(byteSpan{1 << 40, most}, byteSpan{1 << 41, most})
	require.NoError(t, err)
	require.Equal(t, Range{Offset: 1 << 40, Length: most, DictOffset: 1 << 41, DictLength: most}, rng)
	rng, err = archiveRange(byteSpan{8, 1}, byteSpan{})
	require.NoError(t, err)
	require.Equal(t, Range{Offset: 8, Length: 1}, rng)
	for _, c := range [][2]uint64{{most + 1, 0}, {1, most + 1}, {most + 8, most + 8}, {math.MaxUint64, 1}} {
		_, err = archiveRange(byteSpan{0, c[0]}, byteSpan{0, c[1]})
		require.ErrorIs(t, err, errRangeTooLarge)
	}
}

// spanIndexReader is an archive index with other byte spans than it was read with.
type spanIndexReader struct {
	archiveIndexReader
	ends []uint64
}

func (r spanIndexReader) getSpanIndex(idx uint32) uint64 { return r.ends[idx] }

func TestArchiveRecordRangesTooLarge(t *testing.T) {
	ta := buildValidateTestArchive(t, 1)
	ar, err := ta.open(t, openOpts{})
	require.NoError(t, err)
	defer ar.close()
	h := reconstructHashFromPrefixAndSuffix(ar.indexReader.getPrefix(0), ar.indexReader.getSuffix(0))

	// The dictionary comes first, and then the only chunk.
	for _, c := range []struct {
		dict, data uint64
		ok         bool
	}{
		{math.MaxUint32, math.MaxUint32, true},
		{math.MaxUint32 + 1, 10, false},
		{10, math.MaxUint32 + 1, false},
	} {
		changed := ar
		changed.indexReader = spanIndexReader{ar.indexReader, []uint64{0, c.dict, c.dict + c.data}}
		// Only the index is used, so there is no need for this data to exist.
		changed.footer.fileSize += c.dict + c.data
		acs := &archiveChunkSource{aRdr: changed, refs: noopRefCounter{}, blockSize: s3BlockSize}
		ranges, _, err := acs.getRecordRanges(context.Background(), dherrors.FatalBehaviorError, toGetRecords(hash.NewHashSet(h)), nil)
		if !c.ok {
			require.ErrorIs(t, err, errRangeTooLarge)
			require.Nil(t, ranges)
			continue
		}
		require.NoError(t, err)
		require.Equal(t, map[hash.Hash]Range{h: {
			Offset:     c.dict,
			Length:     uint32(c.data),
			DictLength: uint32(c.dict),
		}}, ranges)
	}
}
