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
//
// This file incorporates work covered by the following copyright and
// permission notice:
//
// Copyright 2016 Attic Labs, Inc. All rights reserved.
// Licensed under the Apache License, version 2.0:
// http://www.apache.org/licenses/LICENSE-2.0

package nbs

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"io"
	"math"
	"os"
	"testing"
	"unsafe"

	"github.com/golang/snappy"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/dolthub/dolt/go/store/chunks"
	"github.com/dolthub/dolt/go/store/constants"
	"github.com/dolthub/dolt/go/store/hash"
)

var testMDChunks = []chunks.Chunk{
	stringChunk("Call me Ishmael. Some years ago—never mind how long precisely—having little or no money in my purse, "),
	stringChunk("and nothing particular to interest me on shore, I thought I would sail about a little and see the watery "),
	stringChunk("part of the world. It is a way I have of driving off the spleen and regulating the "),
	stringChunk("circulation. Whenever I find myself growing grim about the mouth; whenever it is a damp, drizzly "),
	stringChunk("November in my soul; whenever I find myself involuntarily pausing before coffin warehouses, and bringing "),
	stringChunk("funeral I meet; and especially whenever my hypos get such an upper hand of me, that it requires "),
	stringChunk("a strong moral principle to prevent me from deliberately stepping into the street, and methodically "),
	stringChunk("knocking people’s hats off—then, I account it high time to get to sea as soon as I can."),
}

var testMDChunksSize uint64

func init() {
	for _, chunk := range testMDChunks {
		testMDChunksSize += uint64(len(chunk.Data()))
	}
}

// stringChunk returns a chunk with |s| in it, encoded as a noms String is.
func stringChunk(s string) chunks.Chunk {
	const stringKind = 2
	data := binary.AppendUvarint([]byte{stringKind}, uint64(len(s)))
	return chunks.NewChunk(append(data, s...))
}

func TestWriteChunks(t *testing.T) {
	name, data, splitOffSet, err := WriteChunks(testMDChunks)
	require.NoError(t, err)
	// Size of written data is stable so long as we don't change testMDChunks
	assert.Equal(t, uint64(845), splitOffSet)
	assert.Equal(t, 1089, len(data))

	dir, err := os.MkdirTemp("", "write_chunks_test")
	require.NoError(t, err)

	err = os.WriteFile(dir+name, data, os.ModePerm)
	require.NoError(t, err)
}

func TestMemTableAddHasGetChunk(t *testing.T) {
	assert := assert.New(t)
	mt := newMemTable(1024)

	chunks := [][]byte{
		[]byte("hello2"),
		[]byte("goodbye2"),
		[]byte("badbye2"),
	}

	for _, c := range chunks {
		assert.Equal(mt.addChunk(computeAddr(c), c), chunkAdded)
	}

	assertChunksInReader(chunks, mt, assert)

	for _, c := range chunks {
		data, _, err := mt.get(context.Background(), computeAddr(c), nil, &Stats{})
		require.NoError(t, err)
		assert.Equal(bytes.Compare(c, data), 0)
	}

	notPresent := []byte("nope")
	assert.False(mt.has(computeAddr(notPresent), nil))
	assert.Nil(mt.get(context.Background(), computeAddr(notPresent), nil, &Stats{}))
}

func TestMemTableAddOverflowChunk(t *testing.T) {
	memTableSize := uint64(1024)

	assert := assert.New(t)
	big := make([]byte, memTableSize)
	little := []byte{0x01}
	{
		bigAddr := computeAddr(big)
		mt := newMemTable(memTableSize)
		assert.Equal(mt.addChunk(bigAddr, big), chunkAdded)
		assert.True(mt.has(bigAddr, nil))
		assert.Equal(mt.addChunk(computeAddr(little), little), chunkNotAdded)
		assert.False(mt.has(computeAddr(little), nil))
	}

	{
		big := big[:memTableSize-1]
		bigAddr := computeAddr(big)
		mt := newMemTable(memTableSize)
		assert.Equal(mt.addChunk(bigAddr, big), chunkAdded)
		assert.True(mt.has(bigAddr, nil))
		assert.Equal(mt.addChunk(computeAddr(little), little), chunkAdded)
		assert.True(mt.has(computeAddr(little), nil))
		other := []byte("o")
		assert.Equal(mt.addChunk(computeAddr(other), other), chunkNotAdded)
		assert.False(mt.has(computeAddr(other), nil))
	}
}

func TestMemTableWrite(t *testing.T) {
	ctx := context.Background()
	assert := assert.New(t)
	mt := newMemTable(1024)

	chunks := [][]byte{
		[]byte("hello2"),
		[]byte("goodbye2"),
		[]byte("badbye2"),
	}

	for _, c := range chunks {
		assert.Equal(mt.addChunk(computeAddr(c), c), chunkAdded)
	}

	td1, _, err := buildTable(chunks[1:2])
	require.NoError(t, err)
	ti1, err := parseTableIndexByCopy(ctx, td1, &UnlimitedQuotaProvider{})
	require.NoError(t, err)
	tr1, err := newTableReader(t.Context(), ti1, tableReaderAtFromBytes(td1), fileBlockSize)
	require.NoError(t, err)
	defer tr1.close()
	assert.True(tr1.has(computeAddr(chunks[1]), nil))

	td2, _, err := buildTable(chunks[2:])
	require.NoError(t, err)
	ti2, err := parseTableIndexByCopy(ctx, td2, &UnlimitedQuotaProvider{})
	require.NoError(t, err)
	tr2, err := newTableReader(t.Context(), ti2, tableReaderAtFromBytes(td2), fileBlockSize)
	require.NoError(t, err)
	defer tr2.close()
	assert.True(tr2.has(computeAddr(chunks[2]), nil))

	_, data, _, count, _, err := mt.write(chunkReaderGroup{tr1, tr2}, nil, &Stats{})
	require.NoError(t, err)
	assert.Equal(uint32(1), count)

	ti, err := parseTableIndexByCopy(ctx, data, &UnlimitedQuotaProvider{})
	require.NoError(t, err)
	outReader, err := newTableReader(t.Context(), ti, tableReaderAtFromBytes(data), fileBlockSize)
	require.NoError(t, err)
	defer outReader.close()
	assert.True(outReader.has(computeAddr(chunks[0]), nil))
	assert.False(outReader.has(computeAddr(chunks[1]), nil))
	assert.False(outReader.has(computeAddr(chunks[2]), nil))
}

type tableReaderAtAdapter struct {
	br *bytes.Reader
}

func tableReaderAtFromBytes(b []byte) tableReaderAt {
	return tableReaderAtAdapter{bytes.NewReader(b)}
}

func (adapter tableReaderAtAdapter) Close() error {
	return nil
}

func (adapter tableReaderAtAdapter) clone() (tableReaderAt, error) {
	return adapter, nil
}

func (adapter tableReaderAtAdapter) Reader(ctx context.Context) (io.ReadCloser, error) {
	r := *adapter.br
	return io.NopCloser(&r), nil
}

func (adapter tableReaderAtAdapter) ReadAtWithStats(ctx context.Context, p []byte, off int64, stats *Stats) (n int, err error) {
	return adapter.br.ReadAt(p, off)
}

func TestMemTableSnappyWriteOutOfLine(t *testing.T) {
	assert := assert.New(t)
	mt := newMemTable(1024)

	chunks := [][]byte{
		[]byte("hello2"),
		[]byte("goodbye2"),
		[]byte("badbye2"),
	}

	for _, c := range chunks {
		assert.Equal(mt.addChunk(computeAddr(c), c), chunkAdded)
	}
	mt.snapper = &outOfLineSnappy{[]bool{false, true, false}} // chunks[1] should trigger a panic

	assert.Panics(func() { mt.write(nil, nil, &Stats{}) })
}

type outOfLineSnappy struct {
	policy []bool
}

func (o *outOfLineSnappy) Encode(dst, src []byte) []byte {
	outOfLine := false
	if len(o.policy) > 0 {
		outOfLine = o.policy[0]
		o.policy = o.policy[1:]
	}
	if outOfLine {
		return snappy.Encode(nil, src)
	}
	return snappy.Encode(dst, src)
}

type chunkReaderGroup []chunkReader

func (crg chunkReaderGroup) has(h hash.Hash, keeper keeperF) (bool, gcBehavior, error) {
	for _, haver := range crg {
		ok, gcb, err := haver.has(h, keeper)
		if err != nil {
			return false, gcb, err
		}
		if gcb != gcBehavior_Continue {
			return true, gcb, nil
		}
		if ok {
			return true, gcb, nil
		}
	}
	return false, gcBehavior_Continue, nil
}

func (crg chunkReaderGroup) get(ctx context.Context, h hash.Hash, keeper keeperF, stats *Stats) ([]byte, gcBehavior, error) {
	for _, haver := range crg {
		if data, gcb, err := haver.get(ctx, h, keeper, stats); err != nil {
			return nil, gcb, err
		} else if gcb != gcBehavior_Continue {
			return nil, gcb, nil
		} else if data != nil {
			return data, gcb, nil
		}
	}

	return nil, gcBehavior_Continue, nil
}

func (crg chunkReaderGroup) hasMany(addrs []hasRecord, keeper keeperF) (bool, gcBehavior, error) {
	for _, haver := range crg {
		remaining, gcb, err := haver.hasMany(addrs, keeper)
		if err != nil {
			return false, gcb, err
		}
		if gcb != gcBehavior_Continue {
			return false, gcb, nil
		}
		if !remaining {
			return false, gcb, nil
		}
	}
	return true, gcBehavior_Continue, nil
}

func (crg chunkReaderGroup) getMany(ctx context.Context, eg *errgroup.Group, reqs []getRecord, found func(context.Context, *chunks.Chunk), keeper keeperF, stats *Stats) (bool, gcBehavior, error) {
	for _, haver := range crg {
		remaining, gcb, err := haver.getMany(ctx, eg, reqs, found, keeper, stats)
		if err != nil {
			return true, gcb, err
		}
		if gcb != gcBehavior_Continue {
			return true, gcb, nil
		}
		if !remaining {
			return false, gcb, nil
		}
	}
	return true, gcBehavior_Continue, nil
}

func (crg chunkReaderGroup) getManyCompressed(ctx context.Context, eg *errgroup.Group, reqs []getRecord, found func(context.Context, ToChunker), keeper keeperF, stats *Stats) (bool, gcBehavior, error) {
	for _, haver := range crg {
		remaining, gcb, err := haver.getManyCompressed(ctx, eg, reqs, found, keeper, stats)
		if err != nil {
			return true, gcb, err
		}
		if gcb != gcBehavior_Continue {
			return true, gcb, nil
		}
		if !remaining {
			return false, gcb, nil
		}
	}
	return true, gcBehavior_Continue, nil
}

func (crg chunkReaderGroup) count() (count uint32) {
	for _, haver := range crg {
		count += haver.count()
	}
	return
}

func (crg chunkReaderGroup) uncompressedLen() (data uint64, err error) {
	for _, haver := range crg {
		data += mustUint64(haver.uncompressedLen())
	}
	return
}

func (crg chunkReaderGroup) close() error {
	var firstErr error
	for _, c := range crg {
		err := c.close()
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func TestMemTableWriteArchive(t *testing.T) {
	ctx := context.Background()
	// Incompressible chunks of varied sizes, so each compresses to near
	// snappy.MaxEncodedLen of its own size and the reused scratch buffer is
	// written at many lengths. The sizes are distinct so that no two random
	// chunks can be equal.
	sizes := []int{1, 7, 64, 4096, 2, 65536, 300, 3}
	mt := newMemTable(1 << 20)
	var data [][]byte
	for _, sz := range sizes {
		c := make([]byte, sz)
		_, err := io.ReadFull(rand.Reader, c)
		require.NoError(t, err)
		require.Equal(t, chunkAdded, mt.addChunk(computeAddr(c), c))
		data = append(data, c)
	}
	// A compressible chunk.
	compressible := bytes.Repeat([]byte("dolt"), 1024)
	require.Equal(t, chunkAdded, mt.addChunk(computeAddr(compressible), compressible))
	data = append(data, compressible)

	// The haver already has the first chunk.
	had := newMemTable(testMemTableSize)
	had.addChunk(computeAddr(data[0]), data[0])

	name, archive, chunkCount, gcb, err := mt.writeArchive(had, nil, &Stats{})
	require.NoError(t, err)
	require.Equal(t, gcBehavior_Continue, gcb)
	require.Equal(t, uint32(len(data)-1), chunkCount)

	ar, err := newArchiveReader(ctx, tableReaderAtFromBytes(archive), name, uint64(len(archive)), NewUnlimitedMemQuotaProvider(), openOpts{deepValidate: true}, &Stats{})
	require.NoError(t, err)
	defer ar.close()
	assert.False(t, ar.has(computeAddr(data[0])))
	for _, c := range data[1:] {
		got, err := ar.get(ctx, computeAddr(c), &Stats{})
		require.NoError(t, err)
		assert.Equal(t, c, got)
	}
}

// tooLargeForSnappy is the first length which snappy.Encode panics about.
const tooLargeForSnappy = 3_681_400_512

// hugeChunk returns a chunk of |length| bytes, none of which exist. It faults if
// anything reads them.
func hugeChunk(t *testing.T, length uint64) chunks.Chunk {
	t.Helper()
	if math.MaxInt == math.MaxInt32 {
		t.Skip("there are no slices of this length")
	}
	return chunks.NewChunkWithHash(hash.Of([]byte("huge")), hugeBytes(length))
}

// forceChunk adds |c| to |mt| however large it is.
func forceChunk(mt *memTable, c chunks.Chunk) {
	h := c.Hash()
	mt.chunks[h] = c.Data()
	mt.order = append(mt.order, hasRecord{&h, h.Prefix(), len(mt.order), false})
	mt.totalData += uint64(len(c.Data()))
}

func TestWriteChunksTooLarge(t *testing.T) {
	small := fakeChunks(1)[0]
	// The first of these can be compressed, but leaves no space for the checksum.
	for _, length := range []uint64{tooLargeForSnappy - 3, tooLargeForSnappy, 1 << 32, 1 << 40} {
		huge := hugeChunk(t, length)
		for _, cs := range [][]chunks.Chunk{{huge}, {small, huge}, {huge, small}} {
			name, data, _, err := WriteChunks(cs)
			require.ErrorIs(t, err, errTableRecordTooLarge)
			require.Empty(t, name)
			require.Nil(t, data)
		}
	}
}

func TestMemTableChunkTooLarge(t *testing.T) {
	ctx := context.Background()
	huge := hugeChunk(t, tooLargeForSnappy)
	mt := newMemTable(math.MaxUint64)
	require.Equal(t, chunkTooLarge, mt.addChunk(huge.Hash(), huge.Data()))
	// It is not a matter of space.
	require.Equal(t, chunkTooLarge, newMemTable(1).addChunk(huge.Hash(), huge.Data()))
	require.Zero(t, mt.count())
	require.Zero(t, mt.totalData)
	most := hugeChunk(t, tooLargeForSnappy-4)
	require.Equal(t, chunkAdded, mt.addChunk(most.Hash(), most.Data()))

	require.ErrorIs(t, newTableWriter(nil, nil).addChunk(huge.Hash(), huge.Data()), errTableRecordTooLarge)

	// Nothing panics even if there is such a chunk in the memtable.
	mt = newMemTable(math.MaxUint64)
	forceChunk(mt, huge)
	_, data, _, _, _, err := mt.write(nil, nil, &Stats{})
	require.ErrorIs(t, err, errTableRecordTooLarge)
	require.Nil(t, data)
	forceChunk(mt, fakeChunks(1)[0])
	_, data, _, _, err = mt.writeArchive(nil, nil, &Stats{})
	require.ErrorIs(t, err, errTableRecordTooLarge)
	require.Nil(t, data)
	reqs := toGetRecords(hash.NewHashSet(huge.Hash()))
	_, _, err = mt.getManyCompressed(ctx, nil, reqs, func(context.Context, ToChunker) {
		t.Error("found a chunk which cannot be compressed")
	}, nil, &Stats{})
	require.ErrorIs(t, err, errTableRecordTooLarge)
	require.False(t, reqs[0].found)
}

func TestMemTableStoreChunkTooLarge(t *testing.T) {
	ctx := context.Background()
	huge := hugeChunk(t, tooLargeForSnappy)
	st := openTestJournalingStore(t, t.TempDir())
	commitTestChunks(t, st, 1)
	last, err := st.Root(ctx)
	require.NoError(t, err)
	puts := st.putCount.Load()
	st.mu.Lock()
	st.memtableSz = math.MaxUint64
	st.memtable = nil
	st.mu.Unlock()

	small := fakeChunks(1)[0]
	require.NoError(t, st.Put(ctx, small, noopGetAddrs))
	require.ErrorIs(t, st.Put(ctx, huge, noopGetAddrs), errTableRecordTooLarge)
	require.Equal(t, puts+1, st.putCount.Load())
	st.mu.Lock()
	require.EqualValues(t, 1, st.memtable.count())
	forceChunk(st.memtable, huge)
	st.mu.Unlock()

	for _, mode := range []gcDependencyMode{gcDependencyMode_TakeDependency, gcDependencyMode_NoDependency} {
		err := st.getManyCompressed(ctx, hash.NewHashSet(huge.Hash()), func(context.Context, ToChunker) {
			t.Error("found a chunk which cannot be compressed")
		}, mode)
		require.ErrorIs(t, err, errTableRecordTooLarge)
		st.mu.RLock()
		require.Zero(t, st.outstandingReads)
		st.mu.RUnlock()
	}

	// Neither of the chunks is left in the journal.
	_, err = st.Commit(ctx, small.Hash(), last)
	require.ErrorIs(t, err, errTableRecordTooLarge)
	require.False(t, st.chunkJournal().hasUncommitted())
	root, err := st.Root(ctx)
	require.NoError(t, err)
	require.Equal(t, last, root)

	st.mu.Lock()
	st.memtable = nil
	st.mu.Unlock()
	require.NoError(t, st.Close())
}

func TestMemTableWriteAllocSize(t *testing.T) {
	sz, err := maxTableSize(3, 32)
	require.NoError(t, err)
	require.EqualValues(t, indexSize(3)+footerSize+3*(checksumSize+32+10+10/6), sz)
	for _, c := range []struct{ numChunks, totalData uint64 }{
		{1, tooLargeForSnappy},
		{1, math.MaxUint64},
		{2, math.MaxUint64},
	} {
		_, err = maxTableSize(c.numChunks, c.totalData)
		require.ErrorIs(t, err, errTableRecordTooLarge)
	}
	for _, c := range []struct{ numChunks, totalData uint64 }{
		{maxAllocSize / 32, 0},
		{maxAllocSize / 64, maxAllocSize},
		// These would wrap.
		{1 << 59, 0},
		{math.MaxUint64, math.MaxUint64},
	} {
		_, err = maxTableSize(c.numChunks, c.totalData)
		require.ErrorContains(t, err, "cannot allocate")
	}

	mt := newMemTable(testMemTableSize)
	for _, c := range fakeChunks(8) {
		require.Equal(t, chunkAdded, mt.addChunk(c.Hash(), c.Data()))
	}
	sz, err = maxTableSize(uint64(mt.count()), mt.totalData)
	require.NoError(t, err)
	limitAllocSize(t, uint64(sz)-1)
	_, _, _, _, _, err = mt.write(nil, nil, &Stats{})
	require.ErrorContains(t, err, "cannot allocate")
	limitAllocSize(t, uint64(sz))
	_, _, _, _, _, err = mt.write(nil, nil, &Stats{})
	require.NoError(t, err)

	limitAllocSize(t, archiveIndexSize(8, 8)+archiveMetadataAllowance+archiveFooterSize)
	_, _, _, _, err = mt.writeArchive(nil, nil, &Stats{})
	require.ErrorContains(t, err, "cannot allocate")
}

// hugeRecords is hugeByteSpans for the chunks of a memtable.
//
//go:nocheckptr
func hugeRecords(t *testing.T, n uint64) []hasRecord {
	t.Helper()
	skipUnlessHugeSlices(t)
	return unsafe.Slice(new(hasRecord), n)
}

// hugeChunks is hugeByteSpans for chunks.
//
//go:nocheckptr
func hugeChunks(t *testing.T, n uint64) []chunks.Chunk {
	t.Helper()
	skipUnlessHugeSlices(t)
	return unsafe.Slice(new(chunks.Chunk), n)
}

func skipUnlessHugeSlices(t *testing.T) {
	t.Helper()
	if math.MaxInt == math.MaxInt32 || maxAllocSize == math.MaxUint32 {
		t.Skip("there cannot be this many")
	}
}

func TestMemTableChunkCeiling(t *testing.T) {
	cs := fakeChunks(3)
	mt := newMemTable(testMemTableSize)
	require.EqualValues(t, maxArchiveChunks, mt.maxChunks)
	mt.maxChunks = 2
	require.Equal(t, chunkAdded, mt.addChunk(cs[0].Hash(), cs[0].Data()))
	require.Equal(t, chunkAdded, mt.addChunk(cs[1].Hash(), cs[1].Data()))
	require.Equal(t, chunkNotAdded, mt.addChunk(cs[2].Hash(), cs[2].Data()))
	// This does not take up any more space.
	require.Equal(t, chunkExists, mt.addChunk(cs[0].Hash(), cs[0].Data()))
	require.EqualValues(t, 2, mt.count64())
	require.EqualValues(t, 2, mt.count())
	require.EqualValues(t, len(cs[0].Data())+len(cs[1].Data()), mt.totalData)
	require.NotContains(t, mt.chunks, cs[2].Hash())
}

func TestMemTableHugeCounts(t *testing.T) {
	c := fakeChunks(1)[0]
	const wraps = uint64(math.MaxUint32) + 1
	t.Run("Count", func(t *testing.T) {
		mt := newMemTable(testMemTableSize)
		for _, n := range []uint64{maxArchiveChunks, math.MaxUint32, wraps, wraps + 1} {
			mt.order = hugeRecords(t, n)
			require.Equal(t, n, mt.count64())
			require.EqualValues(t, min(n, math.MaxUint32), mt.count())
			require.Equal(t, chunkNotAdded, mt.addChunk(c.Hash(), c.Data()))
		}
	})
	t.Run("Table", func(t *testing.T) {
		for _, n := range []uint64{wraps, wraps + 1} {
			mt := newMemTable(testMemTableSize)
			mt.order = hugeRecords(t, n)
			_, data, _, count, _, err := mt.write(nil, nil, &Stats{})
			require.ErrorIs(t, err, errTooManyTableChunks)
			require.Nil(t, data)
			require.Zero(t, count)
		}
	})
	t.Run("Archive", func(t *testing.T) {
		for _, n := range []uint64{maxArchiveChunks + 1, wraps, wraps + 1} {
			mt := newMemTable(testMemTableSize)
			mt.order = hugeRecords(t, n)
			_, data, count, _, err := mt.writeArchive(nil, nil, &Stats{})
			require.ErrorIs(t, err, errArchiveTooLarge)
			require.Nil(t, data)
			require.Zero(t, count)
		}
	})
	t.Run("Commit", func(t *testing.T) {
		ctx := context.Background()
		st, _, _ := makeTestLocalStore(t, defaultMaxTables)
		require.NoError(t, st.Put(ctx, c, noopGetAddrs))
		st.mu.Lock()
		order := st.memtable.order
		st.memtable.order = hugeRecords(t, wraps)
		st.mu.Unlock()
		_, err := st.Count(ctx)
		require.ErrorIs(t, err, errTooManyChunksToCount)
		// The memtable has the root, which must not make it to the manifest alone.
		_, err = st.Commit(ctx, c.Hash(), hash.Hash{})
		require.ErrorIs(t, err, errTooManyTableChunks)
		root, err := st.Root(ctx)
		require.NoError(t, err)
		require.True(t, root.IsEmpty())

		st.mu.Lock()
		st.memtable.order = order
		st.mu.Unlock()
		ok, err := st.Commit(ctx, c.Hash(), hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)
		require.NoError(t, st.Close())
	})
}

// A memtable with as many chunks as it can have is written like one which has no
// more space for their data.
func TestMemTableStoreSpillsAtChunkCeiling(t *testing.T) {
	ctx := context.Background()
	for name, open := range map[string]func(t *testing.T, dir string) *NomsBlockStore{
		"Journal": openTestJournalingStore,
		"Tables": func(t *testing.T, dir string) *NomsBlockStore {
			st, err := NewLocalStore(ctx, constants.FormatDoltString, dir, defaultMemTableSize, NewUnlimitedMemQuotaProvider(), false)
			require.NoError(t, err)
			return st
		},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			st := open(t, dir)
			cs := fakeChunks(3)
			want := make(map[hash.Hash][]byte)
			for i, c := range cs {
				want[c.Hash()] = c.Data()
				require.NoError(t, st.Put(ctx, c, noopGetAddrs))
				st.mu.Lock()
				require.EqualValues(t, 1, st.memtable.count64())
				require.EqualValues(t, i, st.tables.count64())
				st.memtable.maxChunks = 1
				st.mu.Unlock()
			}
			count, err := st.Count(ctx)
			require.NoError(t, err)
			require.EqualValues(t, len(cs), count)
			ok, err := st.Commit(ctx, cs[2].Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)
			require.NoError(t, st.Close())

			st = open(t, dir)
			for h, data := range want {
				c, err := st.Get(ctx, h)
				require.NoError(t, err)
				require.Equal(t, data, c.Data())
			}
			require.NoError(t, st.Close())
		})
	}
}

func TestWriteChunksTooMany(t *testing.T) {
	cs := fakeChunks(3)
	mt := newMemTable(testMemTableSize)
	mt.maxChunks = 2
	_, data, _, err := writeChunksToMT(mt, cs)
	require.ErrorIs(t, err, errTooManyTableChunks)
	require.Nil(t, data)
	mt.maxChunks = 3
	_, data, _, err = writeChunksToMT(mt, cs)
	require.NoError(t, err)
	require.NotNil(t, data)

	require.NoError(t, checkTableChunkCount(0))
	require.NoError(t, checkTableChunkCount(math.MaxUint32))
	require.ErrorIs(t, checkTableChunkCount(math.MaxUint32+1), errTooManyTableChunks)
	require.ErrorIs(t, checkTableChunkCount(math.MaxUint64), errTooManyTableChunks)

	for _, n := range []uint64{1 << 32, 1<<32 + 1} {
		_, data, _, err := WriteChunks(hugeChunks(t, n))
		require.ErrorIs(t, err, errTooManyTableChunks)
		require.Nil(t, data)
	}
}

func TestMemTableWriterTooManyChunks(t *testing.T) {
	tw := newTableWriter(make([]byte, 4096), nil)
	require.Equal(t, uint64(maxTableChunks), tw.maxChunks)
	tw.maxChunks = 2
	cs := fakeChunks(3)
	require.NoError(t, tw.addChunk(cs[0].Hash(), cs[0].Data()))
	require.NoError(t, tw.addChunk(cs[1].Hash(), cs[1].Data()))
	pos := tw.pos
	require.ErrorIs(t, tw.addChunk(cs[2].Hash(), cs[2].Data()), errTooManyTableChunks)
	require.Equal(t, pos, tw.pos)
	require.Len(t, tw.prefixes, 2)
}
