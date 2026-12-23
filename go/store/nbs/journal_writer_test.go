// Copyright 2022 Dolthub, Inc.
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
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	dherrors "github.com/nustiueudinastea/dolt/go/libraries/utils/errors"
	"github.com/nustiueudinastea/dolt/go/store/chunks"
	"github.com/nustiueudinastea/dolt/go/store/hash"
)

func TestJournalWriterReadWrite(t *testing.T) {
	type opKind byte

	type operation struct {
		buf    []byte
		readAt int64
		kind   opKind
	}

	const (
		readOp opKind = iota
		writeOp
		flushOp
	)

	tests := []struct {
		name string
		ops  []operation
		size int
	}{
		{
			name: "smoke test",
			size: 16,
		},
		{
			name: "write to empty file",
			size: 16,
			ops: []operation{
				{kind: writeOp, buf: []byte("lorem")},
				{kind: writeOp, buf: []byte("ipsum")},
			},
		},
		{
			name: "read from non-empty file",
			size: 16,
			ops: []operation{
				{kind: writeOp, buf: []byte("loremipsum")},
				{kind: flushOp},
				{kind: readOp, buf: []byte("lorem"), readAt: 0},
				{kind: readOp, buf: []byte("ipsum"), readAt: 5},
				{kind: readOp, buf: []byte("loremipsum"), readAt: 0},
			},
		},
		{
			name: "read new writes",
			size: 16,
			ops: []operation{
				{kind: writeOp, buf: []byte("lorem")},
				{kind: readOp, buf: []byte("lorem"), readAt: 0},
				{kind: writeOp, buf: []byte("ipsum")},
				{kind: readOp, buf: []byte("lorem"), readAt: 0},
				{kind: readOp, buf: []byte("ipsum"), readAt: 5},
			},
		},
		{
			name: "read flushed writes",
			size: 16,
			ops: []operation{
				{kind: writeOp, buf: []byte("lorem")},
				{kind: flushOp},
				{kind: readOp, buf: []byte("lorem"), readAt: 0},
				{kind: writeOp, buf: []byte("ipsum")},
				{kind: readOp, buf: []byte("ipsum"), readAt: 5},
				{kind: readOp, buf: []byte("lorem"), readAt: 0},
				{kind: flushOp},
			},
		},
		{
			name: "read partially flushed writes",
			size: 16,
			ops: []operation{
				{kind: writeOp, buf: []byte("lorem")},
				{kind: flushOp},
				{kind: writeOp, buf: []byte("ipsum")},
				{kind: readOp, buf: []byte("loremipsum"), readAt: 0},
			},
		},
		{
			name: "successive writes trigger buffer flush ",
			size: 16,
			ops: []operation{
				{kind: writeOp, buf: []byte("lorem")},
				{kind: readOp, buf: []byte("lorem"), readAt: 0},
				{kind: writeOp, buf: []byte("ipsum")},
				{kind: readOp, buf: []byte("ipsum"), readAt: 5},
				{kind: writeOp, buf: []byte("dolor")},
				{kind: readOp, buf: []byte("dolor"), readAt: 10},
				{kind: writeOp, buf: []byte("sit")}, // triggers a flush
				{kind: readOp, buf: []byte("sit"), readAt: 15},
				{kind: readOp, buf: []byte("loremipsumdolorsit"), readAt: 0},
				{kind: writeOp, buf: []byte("amet")},
				{kind: readOp, buf: []byte("amet"), readAt: 18},
				{kind: readOp, buf: []byte("loremipsumdolorsitamet"), readAt: 0},
			},
		},
		{
			name: "flush empty buffer",
			size: 16,
			ops: []operation{
				{kind: writeOp, buf: []byte("loremipsum")},
				{kind: flushOp},
			},
		},
		{
			name: "double flush write",
			size: 16,
			ops: []operation{
				{kind: writeOp, buf: []byte("loremipsum")},
				{kind: flushOp},
				{kind: writeOp, buf: []byte("dolor")},
				{kind: flushOp},
				{kind: flushOp},
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			path := newTestFilePath(t)
			j := newTestJournalWriter(t, path)
			// set specific buffer size
			j.buf = make([]byte, 0, test.size)

			var off int64
			var err error
			for i, op := range test.ops {
				switch op.kind {
				case readOp:
					act := make([]byte, len(op.buf))
					n, err := j.readAt(act, op.readAt)
					assert.NoError(t, err, "operation %d errored", i)
					assert.Equal(t, len(op.buf), n, "operation %d failed", i)
					assert.Equal(t, op.buf, act, "operation %d failed", i)
				case writeOp:
					var p []byte
					p, err = j.getBytes(context.Background(), dherrors.FatalBehaviorError, len(op.buf))
					require.NoError(t, err, "operation %d errored", i)
					n := copy(p, op.buf)
					assert.Equal(t, len(op.buf), n, "operation %d failed", i)
					off += int64(n)
				case flushOp:
					err = j.flush(context.Background(), dherrors.FatalBehaviorError)
					assert.NoError(t, err, "operation %d errored", i)
				default:
					t.Fatal("unknown opKind")
				}
				assert.Equal(t, off, j.offset())
			}
		})
	}
}

func newTestJournalWriter(t *testing.T, path string) *journalWriter {
	ctx := context.Background()
	j, err := createJournalWriter(ctx, path)
	require.NoError(t, err)
	require.NotNil(t, j)
	_, err = j.bootstrapJournal(ctx, true, nil, nil)
	require.NoError(t, err)
	return j
}

func TestJournalWriterWriteCompressedChunk(t *testing.T) {
	path := newTestFilePath(t)
	j := newTestJournalWriter(t, path)
	data := randomCompressedChunks(1024)
	for a, cc := range data {
		err := j.writeCompressedChunk(context.Background(), dherrors.FatalBehaviorError, cc)
		require.NoError(t, err)
		r, _ := j.ranges.get(a)
		validateLookup(t, j, r, cc)
	}
	validateAllLookups(t, j, data)
}

func TestJournalWriterBootstrap(t *testing.T) {
	ctx := context.Background()
	path := newTestFilePath(t)
	j := newTestJournalWriter(t, path)
	data := randomCompressedChunks(1024)
	var last hash.Hash
	for _, cc := range data {
		err := j.writeCompressedChunk(context.Background(), dherrors.FatalBehaviorError, cc)
		require.NoError(t, err)
		last = cc.Hash()
	}
	require.NoError(t, j.commitRootHash(context.Background(), dherrors.FatalBehaviorError, last))
	require.NoError(t, j.Close())

	j, _, err := openJournalWriter(ctx, path)
	require.NoError(t, err)
	reflogBuffer := newReflogRingBuffer(10)
	last, err = j.bootstrapJournal(ctx, true, reflogBuffer, nil)
	require.NoError(t, err)
	assertExpectedIterationOrder(t, reflogBuffer, []string{last.String()})

	validateAllLookups(t, j, data)

	source := journalChunkSource{journal: j}
	for a, cc := range data {
		buf, _, err := source.get(ctx, a, nil, nil)
		require.NoError(t, err)
		ch, err := cc.ToChunk()
		require.NoError(t, err)
		assert.Equal(t, ch.Data(), buf)
	}
}

func validateAllLookups(t *testing.T, j *journalWriter, data map[hash.Hash]CompressedChunk) {
	// move |data| to addr16-keyed map
	prefixMap := make(map[addr16]CompressedChunk, len(data))
	var prefix addr16
	for a, cc := range data {
		copy(prefix[:], a[:])
		prefixMap[prefix] = cc
	}
	iterRangeIndex(j.ranges, func(a addr16, r Range) (stop bool) {
		validateLookup(t, j, r, prefixMap[a])
		return
	})
}

func iterRangeIndex(idx rangeIndex, cb func(addr16, Range) (stop bool)) {
	for h, r := range idx.novel {
		cb(toAddr16(h), r)
	}
	for a16, r := range idx.cached {
		cb(a16, r)
	}
}

func validateLookup(t *testing.T, j *journalWriter, r Range, cc CompressedChunk) {
	buf := make([]byte, r.Length)
	_, err := j.readAt(buf, int64(r.Offset))
	require.NoError(t, err)
	act, err := NewCompressedChunk(cc.H, buf)
	assert.NoError(t, err)
	assert.Equal(t, cc.FullCompressedChunk, act.FullCompressedChunk)
}

func TestJournalWriterSyncClose(t *testing.T) {
	path := newTestFilePath(t)
	j := newTestJournalWriter(t, path)
	p := []byte("sit")
	buf, err := j.getBytes(context.Background(), dherrors.FatalBehaviorError, len(p))
	require.NoError(t, err)
	copy(buf, p)
	j.flush(context.Background(), dherrors.FatalBehaviorError)
	assert.Equal(t, 0, len(j.buf))
	assert.Equal(t, 3, int(j.off))
}

func newTestFilePath(t *testing.T) string {
	path, err := os.MkdirTemp("", "")
	require.NoError(t, err)
	return filepath.Join(path, "journal.log")
}

func TestJournalIndexBootstrap(t *testing.T) {
	// potentially indexed region of a journal
	type epoch struct {
		records map[hash.Hash]CompressedChunk
		last    hash.Hash
	}

	makeEpoch := func() (e epoch) {
		e.records = randomCompressedChunks(8)
		for h := range e.records {
			e.last = hash.Hash(h)
			break
		}
		return
	}

	tests := []struct {
		name   string
		epochs []epoch
		novel  epoch
	}{
		{
			name:   "smoke test",
			epochs: []epoch{makeEpoch()},
		},
		{
			name:   "non-indexed journal",
			epochs: nil,
			novel:  makeEpoch(),
		},
		{
			name:   "partially indexed journal",
			epochs: []epoch{makeEpoch()},
			novel:  makeEpoch(),
		},
		{
			name: "multiple index records",
			epochs: []epoch{
				makeEpoch(),
				makeEpoch(),
				makeEpoch(),
			},
			novel: makeEpoch(),
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			path := newTestFilePath(t)
			j := newTestJournalWriter(t, path)
			// setup
			var recordCnt int
			epochs := append(test.epochs, test.novel)
			for i, e := range epochs {
				for _, cc := range e.records {
					recordCnt++
					assert.NoError(t, j.writeCompressedChunk(context.Background(), dherrors.FatalBehaviorError, cc))
					if rand.Int()%10 == 0 { // periodic commits
						assert.NoError(t, j.commitRootHash(context.Background(), dherrors.FatalBehaviorError, cc.H))
					}
				}
				o := j.offset()                                                                                // precommit offset
				assert.NoError(t, j.commitRootHash(context.Background(), dherrors.FatalBehaviorError, e.last)) // commit |e.last|
				if i == len(epochs) {
					break // don't index |test.novel|
				}
				assert.NoError(t, j.flushIndexRecord(ctx, e.last, o)) // write index record
			}
			err := j.Close()
			require.NoError(t, err)

			validateJournal := func(p string, expected []epoch) {
				journal, ok, err := openJournalWriter(ctx, p)
				require.NoError(t, err)
				require.True(t, ok)
				// bootstrap journal and validate chunk records
				last, err := journal.bootstrapJournal(ctx, true, nil, nil)
				assert.NoError(t, err)
				for _, e := range expected {
					var act CompressedChunk
					for a, exp := range e.records {
						act, err = journal.getCompressedChunk(a)
						assert.NoError(t, err)
						assert.Equal(t, exp, act)
					}
				}
				assert.Equal(t, expected[len(expected)-1].last, last)
				assert.NoError(t, journal.Close())
			}

			idxPath := filepath.Join(filepath.Dir(path), journalIndexFileName)

			before, err := os.Stat(idxPath)
			require.NoError(t, err)

			lookupSize := int64(recordCnt * (1 + lookupSz))
			metaSize := int64(len(epochs)) * (1 + lookupMetaSz)
			assert.Equal(t, lookupSize+metaSize, before.Size())

			// bootstrap journal using index
			validateJournal(path, epochs)
			// assert journal index unchanged
			info, err := os.Stat(idxPath)
			require.NoError(t, err)
			assert.Equal(t, before.Size(), info.Size())

			// a corrupted index must not prevent the journal from opening;
			// the journal writer rebuilds its state from the journal file itself.
			corruptJournalIndex(t, idxPath)
			validateJournal(path, epochs)
		})
	}
}

// The index batch checksum covers only addresses, so reads must reject a corrupt range rather than panic.
func TestJournalWriterReadCorruptRange(t *testing.T) {
	j := newTestJournalWriter(t, newTestFilePath(t))
	for _, cc := range randomCompressedChunks(1) {
		require.NoError(t, j.writeCompressedChunk(context.Background(), dherrors.FatalBehaviorError, cc))
		r, _ := j.ranges.get(cc.H)
		_, err := j.getCompressedChunkAtRange(Range{Offset: r.Offset, Length: 2}, cc.H)
		require.Error(t, err)
		_, err = j.getCompressedChunkAtRange(Range{Offset: 1 << 40, Length: r.Length}, cc.H)
		require.Error(t, err)
		_, err = j.getCompressedChunkAtRange(Range{Offset: 1 << 63, Length: r.Length}, cc.H)
		require.Error(t, err)
	}
}

// TestJournalIndexCorruptionRecovery verifies that a corrupt journal index does
// not prevent the database from opening. The journal index (journal.idx) is an
// optimization that is written without the same atomicity guarantees as the
// journal itself, so a process or OS crash can leave it truncated, with trailing
// garbage, or with garbage spliced into the middle. In all of those cases the
// journal must still bootstrap successfully by rebuilding its state from the
// journal file directly, which has its own per-record checksums.
func TestJournalIndexCorruptionRecovery(t *testing.T) {
	// writeIndexedJournal writes a journal with |indexed| flushed index records
	// followed by a final un-indexed ("novel") epoch, then closes it. It returns
	// the path to the journal, the chunks written, and the final root hash.
	writeIndexedJournal := func(t *testing.T, indexed int) (path string, data map[hash.Hash]CompressedChunk, last hash.Hash) {
		ctx := context.Background()
		path = newTestFilePath(t)
		j := newTestJournalWriter(t, path)
		data = make(map[hash.Hash]CompressedChunk)

		writeEpoch := func() hash.Hash {
			var epochLast hash.Hash
			for h, cc := range randomCompressedChunks(8) {
				require.NoError(t, j.writeCompressedChunk(ctx, dherrors.FatalBehaviorError, cc))
				data[h] = cc
				epochLast = h
			}
			return epochLast
		}

		for i := 0; i < indexed; i++ {
			epochLast := writeEpoch()
			o := j.offset() // offset of the root hash record written below
			require.NoError(t, j.commitRootHash(ctx, dherrors.FatalBehaviorError, epochLast))
			require.NoError(t, j.flushIndexRecord(ctx, epochLast, o))
			last = epochLast
		}

		// a final novel epoch that is committed but not written to the index
		last = writeEpoch()
		require.NoError(t, j.commitRootHash(ctx, dherrors.FatalBehaviorError, last))
		require.NoError(t, j.Close())
		return path, data, last
	}

	// validateOpen reopens the journal at |path|, bootstraps it (which must
	// succeed despite a corrupt index), and verifies every chunk is readable
	// and the final root hash is recovered.
	validateOpen := func(t *testing.T, path string, data map[hash.Hash]CompressedChunk, last hash.Hash) {
		ctx := context.Background()
		j, ok, err := openJournalWriter(ctx, path)
		require.NoError(t, err)
		require.True(t, ok)

		got, err := j.bootstrapJournal(ctx, true, nil, nil)
		require.NoError(t, err, "corrupt journal index should not prevent the journal from opening")
		require.Equal(t, last, got)

		for h, cc := range data {
			act, err := j.getCompressedChunk(h)
			require.NoError(t, err)
			require.Equal(t, cc, act)
		}
		require.NoError(t, j.Close())
	}

	idxPath := func(path string) string {
		return filepath.Join(filepath.Dir(path), journalIndexFileName)
	}

	t.Run("truncated index", func(t *testing.T) {
		path, data, last := writeIndexedJournal(t, 3)
		// truncate the index in the middle of a batch
		info, err := os.Stat(idxPath(path))
		require.NoError(t, err)
		require.NoError(t, os.Truncate(idxPath(path), info.Size()/2))
		validateOpen(t, path, data, last)
	})

	t.Run("trailing garbage", func(t *testing.T) {
		path, data, last := writeIndexedJournal(t, 3)
		// append junk after the last valid index record. A 0xff lead byte is an
		// unknown index record tag, which today fails the open with
		// ErrMalformedIndex.
		f, err := os.OpenFile(idxPath(path), os.O_WRONLY|os.O_APPEND, 0666)
		require.NoError(t, err)
		_, err = f.Write(bytes.Repeat([]byte{0xff}, 37))
		require.NoError(t, err)
		require.NoError(t, f.Close())
		validateOpen(t, path, data, last)
	})

	t.Run("spliced garbage", func(t *testing.T) {
		path, data, last := writeIndexedJournal(t, 3)
		// overwrite bytes in the middle of the index, corrupting a batch. This
		// fails either a batch checksum or the record tag validation today.
		f, err := os.OpenFile(idxPath(path), os.O_RDWR, 0666)
		require.NoError(t, err)
		info, err := f.Stat()
		require.NoError(t, err)
		_, err = f.WriteAt(bytes.Repeat([]byte{0xff}, 32), info.Size()/2)
		require.NoError(t, err)
		require.NoError(t, f.Close())
		validateOpen(t, path, data, last)
	})

	t.Run("oversized lookup length", func(t *testing.T) {
		path, data, last := writeIndexedJournal(t, 3)
		// The batch checksum covers only lookup addresses, so it does not
		// catch a corrupt length. The length ends the first lookup, which
		// follows its one byte tag.
		f, err := os.OpenFile(idxPath(path), os.O_RDWR, 0666)
		require.NoError(t, err)
		var length [lengthSize]byte
		binary.BigEndian.PutUint32(length[:], journalWriterBuffSize+1)
		_, err = f.WriteAt(length[:], 1+lookupSz-lengthSize)
		require.NoError(t, err)
		require.NoError(t, f.Close())
		validateOpen(t, path, data, last)
	})

	// When opened read-only (canWrite == false, i.e. we do not hold the database
	// lock), bootstrapping a corrupt index must never mutate on-disk state. The
	// journal must still open and serve reads by rebuilding from the journal.
	t.Run("read-only never mutates the index", func(t *testing.T) {
		path, data, last := writeIndexedJournal(t, 3)
		// splice garbage into the middle of the index
		f, err := os.OpenFile(idxPath(path), os.O_RDWR, 0666)
		require.NoError(t, err)
		info, err := f.Stat()
		require.NoError(t, err)
		_, err = f.WriteAt(bytes.Repeat([]byte{0xff}, 32), info.Size()/2)
		require.NoError(t, err)
		require.NoError(t, f.Close())

		// snapshot the (corrupt) index bytes before the read-only open
		before, err := os.ReadFile(idxPath(path))
		require.NoError(t, err)

		ctx := context.Background()
		j, ok, err := openJournalWriter(ctx, path)
		require.NoError(t, err)
		require.True(t, ok)
		// canWrite == false: read-only open
		got, err := j.bootstrapJournal(ctx, false, nil, nil)
		require.NoError(t, err)
		require.Equal(t, last, got)
		for h, cc := range data {
			act, err := j.getCompressedChunk(h)
			require.NoError(t, err)
			require.Equal(t, cc, act)
		}
		require.NoError(t, j.Close())

		// the index file must be byte-for-byte unchanged
		after, err := os.ReadFile(idxPath(path))
		require.NoError(t, err)
		require.Equal(t, before, after, "read-only open must not mutate journal.idx")
	})
}

func randomCompressedChunks(cnt int) (compressed map[hash.Hash]CompressedChunk) {
	compressed = make(map[hash.Hash]CompressedChunk)
	var buf []byte
	for i := 0; i < cnt; i++ {
		k := rand.Intn(51) + 50
		if k >= len(buf) {
			buf = make([]byte, 64*1024)
			rand.Read(buf)
		}
		c := chunks.NewChunk(buf[:k])
		buf = buf[k:]
		compressed[c.Hash()] = ChunkToCompressedChunk(c)
	}
	return
}

func corruptJournalIndex(t *testing.T, path string) {
	f, err := os.OpenFile(path, os.O_RDWR, 0666)
	require.NoError(t, err)
	info, err := f.Stat()
	require.NoError(t, err)
	buf := make([]byte, 64)
	rand.Read(buf)
	_, err = f.WriteAt(buf, info.Size()/2)
	require.NoError(t, err)
}

func TestRangeIndex(t *testing.T) {
	data := randomCompressedChunks(1024)
	idx := newRangeIndex()
	for _, c := range data {
		idx.put(c.Hash(), Range{})
	}
	for _, c := range data {
		_, ok := idx.get(c.Hash())
		assert.True(t, ok)
	}
	assert.Equal(t, len(data), idx.novelCount())
	assert.Equal(t, len(data), int(idx.count64()))
	idx = idx.flatten(context.Background())
	assert.Equal(t, 0, idx.novelCount())
	assert.Equal(t, len(data), int(idx.count64()))
}

func TestJournalWriterZeroFillAhead(t *testing.T) {
	if journalPadBufferSize == 0 {
		t.Skip("journal padding is disabled on this platform")
	}
	ctx := context.Background()
	path := newTestFilePath(t)
	j := newTestJournalWriter(t, path)
	data := randomCompressedChunks(256)
	var last hash.Hash
	for _, cc := range data {
		require.NoError(t, j.writeCompressedChunk(ctx, dherrors.FatalBehaviorError, cc))
		last = cc.Hash()
	}
	require.NoError(t, j.commitRootHash(ctx, dherrors.FatalBehaviorError, last))

	info, err := os.Stat(path)
	require.NoError(t, err)
	assert.GreaterOrEqual(t, info.Size(), j.off+journalPadBufferSize)

	reopened, _, err := openJournalWriter(ctx, path)
	require.NoError(t, err)
	recovered, err := reopened.bootstrapJournal(ctx, true, nil, nil)
	require.NoError(t, err)
	assert.Equal(t, last, recovered)
	assert.Equal(t, j.off, reopened.off)
	validateAllLookups(t, reopened, data)
	info, err = os.Stat(path)
	require.NoError(t, err)
	assert.Equal(t, reopened.off, info.Size())

	more := randomCompressedChunks(16)
	for _, cc := range more {
		require.NoError(t, reopened.writeCompressedChunk(ctx, dherrors.FatalBehaviorError, cc))
		last = cc.Hash()
	}
	require.NoError(t, reopened.commitRootHash(ctx, dherrors.FatalBehaviorError, last))
	end := reopened.off
	require.NoError(t, reopened.Close())
	info, err = os.Stat(path)
	require.NoError(t, err)
	assert.Equal(t, end, info.Size())
	require.NoError(t, j.journal.f.Close())
}

func TestJournalWriterCloseWithoutWritesLeavesTrailingBytes(t *testing.T) {
	ctx := context.Background()
	path := newTestFilePath(t)
	j := newTestJournalWriter(t, path)
	cc := randomCompressedChunks(1)
	for _, c := range cc {
		require.NoError(t, j.writeCompressedChunk(ctx, dherrors.FatalBehaviorError, c))
		require.NoError(t, j.commitRootHash(ctx, dherrors.FatalBehaviorError, c.Hash()))
	}
	require.NoError(t, j.Close())

	reopened, _, err := openJournalWriter(ctx, path)
	require.NoError(t, err)
	_, err = reopened.bootstrapJournal(ctx, true, nil, nil)
	require.NoError(t, err)

	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	require.NoError(t, err)
	_, err = f.Write([]byte{0, 0x50, 0, 1, 'g', 'a', 'r', 'b', 'a', 'g', 'e'})
	require.NoError(t, err)
	require.NoError(t, f.Close())
	info, err := os.Stat(path)
	require.NoError(t, err)
	grown := info.Size()

	require.NoError(t, reopened.Close())
	info, err = os.Stat(path)
	require.NoError(t, err)
	assert.Equal(t, grown, info.Size())
}

// Where an int has 32 bits, it cannot hold how far these reads are from the end of
// what is in the file.
func TestJournalWriterReadFarFromEnd(t *testing.T) {
	f, err := os.Create(newTestFilePath(t))
	require.NoError(t, err)
	defer f.Close()
	data := []byte("the start of a large journal")
	_, err = f.WriteAt(data, 0)
	require.NoError(t, err)

	for _, distance := range []int64{1<<31 - 1, 1 << 31, 1<<31 + 1, 1 << 32, 1<<32 + 1, 1 << 33} {
		// Nothing of the file but |data| exists, or is read.
		const start = 4
		j := &journalWriter{journal: newJournalFile(f), off: distance + start, buf: []byte("buffered")}
		p := make([]byte, 9)
		n, err := j.readAt(p, start)
		require.NoError(t, err)
		require.Equal(t, len(p), n)
		require.Equal(t, data[start:start+len(p)], p)

		// All of these are in the buffer.
		n, err = j.readAt(p[:4], j.off+2)
		require.NoError(t, err)
		require.Equal(t, 4, n)
		require.Equal(t, []byte("ffer"), p[:4])
		_, err = j.readAt(p, j.off)
		require.ErrorContains(t, err, "past the end")
		_, err = j.readAt(p, -1)
		require.ErrorContains(t, err, "negative offset")
	}

	// Reads can end before, at and after the end of the file.
	j := &journalWriter{journal: newJournalFile(f), off: int64(len(data)), buf: []byte(", buffered")}
	all := append(bytes.Clone(data), j.buf...)
	for off := range all {
		for end := off; end <= len(all); end++ {
			p := make([]byte, end-off)
			n, err := j.readAt(p, int64(off))
			require.NoError(t, err)
			require.Equal(t, len(p), n)
			require.Equal(t, all[off:end], p)
		}
	}
	_, err = j.readAt(make([]byte, 2), int64(len(all)-1))
	require.ErrorContains(t, err, "past the end")
}

func TestJournalUncompressedSize(t *testing.T) {
	ctx := context.Background()
	behavior := dherrors.FatalBehaviorError
	requireSize := func(t *testing.T, j *journalWriter, want int) {
		t.Helper()
		// The second time, there is nothing left to read.
		for range 2 {
			size, err := j.uncompressedSize()
			require.NoError(t, err)
			require.EqualValues(t, want, size)
			require.Zero(t, j.unsizedEnd)
		}
		size, err := journalChunkSource{journal: j}.uncompressedLen()
		require.NoError(t, err)
		require.EqualValues(t, want, size)
	}
	reopen := func(t *testing.T, path string, canWrite bool) *journalWriter {
		t.Helper()
		j, ok, err := openJournalWriter(ctx, path)
		require.NoError(t, err)
		require.True(t, ok)
		_, err = j.bootstrapJournal(ctx, canWrite, nil, func(err error) { t.Error(err) })
		require.NoError(t, err)
		return j
	}
	// write returns how many bytes there are in the chunks.
	write := func(t *testing.T, j *journalWriter, datas ...[]byte) (size int) {
		t.Helper()
		var root hash.Hash
		for _, data := range datas {
			c := chunks.NewChunk(data)
			require.NoError(t, j.writeCompressedChunk(ctx, behavior, ChunkToCompressedChunk(c)))
			root = c.Hash()
			size += len(data)
		}
		require.NoError(t, j.commitRootHash(ctx, behavior, root))
		return size
	}
	zeros := make([]byte, 64*1024)
	random := make([]byte, 100*1024)
	rand.Read(random)
	// Some records are larger than what is read at once, some are tiny.
	// The records of {1} and {5} have the same length.
	first := [][]byte{zeros, random, {1}, bytes.Repeat([]byte("ab"), 1000), random[:70*1024], {2, 3}, {5}}
	second := [][]byte{zeros[1:], {4}}

	setup := func(t *testing.T, maxNovel int) (path string, want int) {
		path = newTestFilePath(t)
		j := newTestJournalWriter(t, path)
		j.maxNovel = maxNovel
		want = write(t, j, first...)
		requireSize(t, j, want)
		// Not until it is committed.
		c := chunks.NewChunk([]byte("uncommitted"))
		require.NoError(t, j.writeCompressedChunk(ctx, behavior, ChunkToCompressedChunk(c)))
		requireSize(t, j, want)
		require.NoError(t, j.discardUncommitted())
		want += write(t, j, second...)
		requireSize(t, j, want)
		require.NoError(t, j.Close())
		// There is nothing to read for this.
		requireSize(t, j, want)
		return path, want
	}

	for _, canWrite := range []bool{true, false} {
		name := map[bool]string{true: "Writable", false: "ReadOnly"}[canWrite]
		t.Run("Scan"+name, func(t *testing.T) {
			path, want := setup(t, 1000)
			j := reopen(t, path, canWrite)
			require.Empty(t, j.ranges.cached)
			requireSize(t, j, want)
			require.NoError(t, j.Close())
		})
		t.Run("Index"+name, func(t *testing.T) {
			path, want := setup(t, 1)
			j := reopen(t, path, canWrite)
			require.Len(t, j.ranges.cached, len(first)+len(second))
			require.Empty(t, j.ranges.novel)
			require.NotZero(t, j.unsizedEnd)
			requireSize(t, j, want)
			require.NoError(t, j.Close())
		})
		t.Run("PartialIndex"+name, func(t *testing.T) {
			// The second commit is not enough for another index record.
			path, want := setup(t, len(second))
			j := reopen(t, path, canWrite)
			require.Len(t, j.ranges.cached, len(first))
			require.Len(t, j.ranges.novel, len(second))
			requireSize(t, j, want)
			require.NoError(t, j.Close())
		})
	}
	t.Run("IndexThenCommit", func(t *testing.T) {
		path, want := setup(t, 1)
		j := reopen(t, path, true)
		j.maxNovel = 1
		// These are flattened into the indexed ones before those have been read.
		want += write(t, j, []byte("new"), zeros[2:])
		require.Empty(t, j.ranges.novel)
		require.NotZero(t, j.unsizedEnd)
		requireSize(t, j, want)
		want += write(t, j, []byte("newer"))
		requireSize(t, j, want)
		require.NoError(t, j.Close())
		j = reopen(t, path, true)
		requireSize(t, j, want)
		require.NoError(t, j.Close())
	})
	t.Run("IndexAcrossCommits", func(t *testing.T) {
		// The chunks of one index record can have root hash records between them.
		path := newTestFilePath(t)
		j := newTestJournalWriter(t, path)
		j.maxNovel = 5
		var datas [][]byte
		var want int
		commit := func(new ...[]byte) {
			want += write(t, j, new...)
			datas = append(datas, new...)
		}
		commit([]byte("a"), zeros)
		commit([]byte("b"))
		write(t, j, zeros, []byte("a"))
		require.NoError(t, j.commitRootHash(ctx, behavior, hash.Of([]byte("a"))))
		commit(random, []byte("c"), []byte("d"))
		require.Empty(t, j.ranges.novel)
		commit([]byte("e"))
		commit([]byte("f"), random[1:])
		require.NoError(t, j.Close())

		requireReadable := func(j *journalWriter, cached int) {
			require.Len(t, j.ranges.cached, cached)
			requireSize(t, j, want)
			for _, data := range datas {
				cc, err := j.getCompressedChunk(hash.Of(data))
				require.NoError(t, err)
				c, err := cc.ToChunk()
				require.NoError(t, err)
				require.Equal(t, data, c.Data())
			}
			require.NoError(t, j.Close())
		}
		for _, canWrite := range []bool{false, true} {
			requireReadable(reopen(t, path, canWrite), 6)
		}

		// Opening the journal can write one index record for all of it as well.
		require.NoError(t, os.Remove(filepath.Join(filepath.Dir(path), journalIndexFileName)))
		j, ok, err := openJournalWriter(ctx, path)
		require.NoError(t, err)
		require.True(t, ok)
		j.maxNovel = 1
		_, err = j.bootstrapJournal(ctx, true, nil, func(err error) { t.Error(err) })
		require.NoError(t, err)
		require.NoError(t, j.Close())
		for _, canWrite := range []bool{false, true} {
			requireReadable(reopen(t, path, canWrite), len(datas))
		}
	})
	t.Run("Duplicates", func(t *testing.T) {
		path, want := setup(t, 1)
		j := reopen(t, path, true)
		j.maxNovel = 1000
		write(t, j, zeros, []byte{4})
		want += write(t, j, []byte("new"))
		write(t, j, []byte("new"))
		requireSize(t, j, want)
		require.EqualValues(t, len(first)+len(second)+1, j.committedCount64())
		require.NoError(t, j.Close())
		j = reopen(t, path, true)
		require.Len(t, j.ranges.novel, 1)
		requireSize(t, j, want)
		require.NoError(t, j.Close())
	})
	t.Run("Closed", func(t *testing.T) {
		path, _ := setup(t, 1)
		j := reopen(t, path, true)
		require.NoError(t, j.Close())
		_, err := j.uncompressedSize()
		require.ErrorIs(t, err, errJournalWriterClosed)
	})
	t.Run("CorruptIndexRange", func(t *testing.T) {
		// The checksum of an index record does not cover these.
		path, want := setup(t, 1)
		j := reopen(t, path, true)
		addr := toAddr16(hash.Of(zeros))
		good := j.ranges.cached[addr]
		for _, bad := range []Range{
			{Offset: good.Offset, Length: checksumSize},
			{Offset: math.MaxUint64, Length: good.Length},
			{Offset: 1 << 40, Length: good.Length},
		} {
			_, err := sumDecodedLens(j.journal.f, []Range{bad})
			require.Error(t, err)
		}
		j.ranges.cached[addr] = Range{Offset: good.Offset, Length: checksumSize}
		_, err := j.uncompressedSize()
		require.Error(t, err)
		// It does not count anything twice after that.
		j.ranges.cached[addr] = good
		requireSize(t, j, want)
		require.NoError(t, j.Close())
	})
	t.Run("CorruptIndexLookup", func(t *testing.T) {
		// The checksum of an index record does not cover these either, but they are
		// not in the part of the journal which it is for, or not where they are in it.
		batchLen := func(chunks int) int64 { return int64(chunks*(1+lookupSz) + 1 + lookupMetaSz) }
		offsetAt := func(batchStart int64) int64 { return batchStart + 1 + int64(len(addr16{})) }
		// This is for the chunks of the first batch.
		offsetOf := func(chunk int) int64 { return offsetAt(int64(chunk * (1 + lookupSz))) }
		// The length is after the offset. Changing the last byte of the 8 up to its end
		// is the same as changing the length.
		lengthOf := func(chunk int) int64 { return offsetOf(chunk) + uint32Size }
		const notInBatch, notInOrder = "not within the indexed journal", "not after the previous record"
		const gapBetween, gapAtEnd = "bytes after the previous record, which are not", "bytes at the end of the indexed journal"
		shorter := func(_ []byte, length, _ uint64) uint64 { return length - 1 }
		longer := func(_ []byte, length, _ uint64) uint64 { return length + 1 }
		for _, c := range []struct {
			name string
			// Which offset in the index to change, and what to.
			at      int64
			corrupt func(idx []byte, offset, batchEnd uint64) uint64
			warning string
		}{
			{"PastEndOfJournal", offsetAt(0), func([]byte, uint64, uint64) uint64 { return 1 << 40 }, notInBatch},
			{"Overflow", offsetAt(0), func([]byte, uint64, uint64) uint64 { return math.MaxUint64 }, notInBatch},
			{"StartOfJournal", offsetAt(0), func([]byte, uint64, uint64) uint64 { return 0 }, notInBatch},
			{"NextBatch", offsetAt(0), func(_ []byte, _, end uint64) uint64 { return end }, notInBatch},
			{"AcrossEndOfBatch", offsetAt(0), func(_ []byte, _, end uint64) uint64 { return end - checksumSize - 1 }, notInBatch},
			{"PreviousBatch", offsetAt(batchLen(len(first))), func([]byte, uint64, uint64) uint64 { return chunkRecordPayloadOff }, notInBatch},
			// This would return {1} for {5}.
			{"Duplicate", offsetOf(6), func(idx []byte, _, _ uint64) uint64 {
				require.Equal(t, idx[offsetOf(2)+uint64Size:][:uint32Size], idx[offsetOf(6)+uint64Size:][:uint32Size])
				return binary.BigEndian.Uint64(idx[offsetOf(2):])
			}, notInOrder},
			{"DuplicateOfPrevious", offsetOf(3), func(idx []byte, _, _ uint64) uint64 {
				return binary.BigEndian.Uint64(idx[offsetOf(2):])
			}, notInOrder},
			{"Backwards", offsetOf(5), func(idx []byte, _, _ uint64) uint64 {
				return binary.BigEndian.Uint64(idx[offsetOf(1):]) + 1000
			}, notInOrder},
			{"OverlapsPrevious", offsetOf(4), func(_ []byte, offset, _ uint64) uint64 { return offset - 1 }, notInOrder},
			{"OverlapsNext", offsetOf(4), func(_ []byte, offset, _ uint64) uint64 { return offset + 1 }, gapBetween},
			{"FirstTooLate", offsetOf(0), func(_ []byte, offset, _ uint64) uint64 { return offset + 1 }, gapBetween},
			{"LengthLeavesGap", lengthOf(1), shorter, gapBetween},
			{"LengthLeavesGapAfterTinyChunk", lengthOf(2), shorter, gapBetween},
			{"LengthLeavesGapAtEnd", lengthOf(len(first) - 1), shorter, gapAtEnd},
			{"LengthLeavesGapAtEndOfLastBatch", lengthOf(len(second)-1) + batchLen(len(first)), shorter, gapAtEnd},
			{"LengthOverlapsNext", lengthOf(1), longer, notInOrder},
			{"LengthOverlapsEnd", lengthOf(len(first) - 1), longer, notInBatch},
		} {
			for _, canWrite := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s/canWrite=%t", c.name, canWrite), func(t *testing.T) {
					path, want := setup(t, 1)
					idxPath := filepath.Join(filepath.Dir(path), journalIndexFileName)
					idx, err := os.ReadFile(idxPath)
					require.NoError(t, err)
					require.EqualValues(t, batchLen(len(first))+batchLen(len(second)), len(idx))
					firstEnd := binary.BigEndian.Uint64(idx[batchLen(len(first))-lookupMetaSz+uint64Size:])
					offset := idx[c.at : c.at+uint64Size]
					binary.BigEndian.PutUint64(offset, c.corrupt(idx, binary.BigEndian.Uint64(offset), firstEnd))
					require.NoError(t, os.WriteFile(idxPath, idx, 0o666))

					j, ok, err := openJournalWriter(ctx, path)
					require.NoError(t, err)
					require.True(t, ok)
					var warnings []error
					_, err = j.bootstrapJournal(ctx, canWrite, nil, func(err error) { warnings = append(warnings, err) })
					require.NoError(t, err)
					require.Len(t, warnings, 1)
					require.ErrorContains(t, warnings[0], c.warning)

					requireReadable := func(j *journalWriter) {
						requireSize(t, j, want)
						for _, data := range append(slices.Clone(first), second...) {
							h := hash.Of(data)
							cc, err := j.getCompressedChunk(h)
							require.NoError(t, err)
							require.False(t, cc.IsEmpty())
							got, err := cc.ToChunk()
							require.NoError(t, err)
							require.Equal(t, data, got.Data())
						}
					}
					requireReadable(j)
					require.NoError(t, j.Close())

					after, err := os.ReadFile(idxPath)
					require.NoError(t, err)
					if !canWrite {
						require.Equal(t, idx, after)
						return
					}
					// The corrupt index is gone.
					j = reopen(t, path, true)
					requireReadable(j)
					require.NoError(t, j.Close())
				})
			}
		}
	})
	t.Run("UndecodableChunk", func(t *testing.T) {
		// This does not count, however the journal is opened.
		compressed := bytes.Repeat([]byte{0xff}, 16)
		bad := CompressedChunk{
			H:                   hash.Of(compressed),
			CompressedData:      compressed,
			FullCompressedChunk: binary.BigEndian.AppendUint32(bytes.Clone(compressed), crc(compressed)),
		}
		for _, maxNovel := range []int{1, 1000} {
			path := newTestFilePath(t)
			j := newTestJournalWriter(t, path)
			j.maxNovel = maxNovel
			require.NoError(t, j.writeCompressedChunk(ctx, behavior, bad))
			want := write(t, j, zeros)
			requireSize(t, j, want)
			require.NoError(t, j.Close())
			j = reopen(t, path, true)
			require.Equal(t, maxNovel == 1, j.unsizedEnd > 0)
			requireSize(t, j, want)
			require.NoError(t, j.Close())
		}
	})
}
