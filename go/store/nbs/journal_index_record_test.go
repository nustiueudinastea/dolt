// Copyright 2023 Dolthub, Inc.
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
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/nustiueudinastea/dolt/go/store/chunks"
	"github.com/nustiueudinastea/dolt/go/store/hash"
)

func TestRoundTripIndexLookups(t *testing.T) {
	// write lookups to a writer
	buf := new(bytes.Buffer)
	w := bufio.NewWriter(buf)
	batches := 10
	chunksPerBatch := 1000
	start := uint64(math.MaxInt32)
	var off int
	for i := 0; i <= batches; i++ {
		lookups, meta := newLookups(t, chunksPerBatch, start)
		for _, l := range lookups {
			err := writeIndexLookup(w, l)
			require.NoError(t, err)
		}
		err := writeJournalIndexMeta(w, meta.latestHash, meta.batchStart, meta.batchEnd, meta.checkSum)
		require.NoError(t, err)
		start = uint64(meta.batchEnd)
		off += (1+lookupSz)*chunksPerBatch + (1 + lookupMetaSz)
	}

	// read lookups from the buffer
	lookupCnt := 0
	metaCnt := 0

	_, err := processIndexRecords(bufio.NewReader(buf), int64(off), func(meta lookupMeta, lookups []lookup, checksum uint32) error {
		require.Equal(t, meta.checkSum, checksum)
		lookupCnt += len(lookups)
		metaCnt += 1
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, batches*chunksPerBatch, lookupCnt)
	require.Equal(t, batches, metaCnt)
}

// errAfterReader yields |data| until exhausted, then returns |err| on every
// subsequent Read. It injects a read fault at a known position.
type errAfterReader struct {
	data []byte
	pos  int
	err  error
}

func (r *errAfterReader) Read(p []byte) (int, error) {
	if r.pos >= len(r.data) {
		return 0, r.err
	}
	n := copy(p, r.data[r.pos:])
	r.pos += n
	return n, nil
}

// TestProcessIndexRecordsReadError verifies that processIndexRecords distinguishes
// a crash-truncated index (benign EOF) from a genuine I/O fault. The former stops
// cleanly at the last complete batch; the latter is surfaced so the caller can
// rebuild from the journal rather than silently trusting a partial read.
func TestProcessIndexRecordsReadError(t *testing.T) {
	// build a single valid batch: lookups followed by a meta record
	buf := new(bytes.Buffer)
	w := bufio.NewWriter(buf)
	lookups, meta := newLookups(t, 4, 0)
	for _, l := range lookups {
		require.NoError(t, writeIndexLookup(w, l))
	}
	require.NoError(t, writeJournalIndexMeta(w, meta.latestHash, meta.batchStart, meta.batchEnd, meta.checkSum))
	require.NoError(t, w.Flush())
	valid := buf.Bytes()
	batchEnd := int64(len(valid)) // index offset after the one complete batch

	cb := func(m lookupMeta, ls []lookup, checksum uint32) error {
		require.Equal(t, m.checkSum, checksum)
		return nil
	}

	errBoom := errors.New("simulated I/O error")

	for _, tc := range []struct {
		name    string
		readErr error
		wantErr error
	}{
		{name: "clean EOF after a batch is benign", readErr: io.EOF, wantErr: nil},
		{name: "partial trailing record is benign", readErr: io.ErrUnexpectedEOF, wantErr: nil},
		{name: "genuine I/O error is surfaced", readErr: errBoom, wantErr: errBoom},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rd := bufio.NewReader(&errAfterReader{data: valid, err: tc.readErr})
			// sz is one past the valid batch so the loop attempts another read and
			// hits the injected error
			off, err := processIndexRecords(rd, batchEnd+1, cb)
			require.Equal(t, batchEnd, off, "off must point at the end of the last complete batch")
			if tc.wantErr == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tc.wantErr)
			}
		})
	}
}

func newLookups(t *testing.T, n int, start uint64) ([]lookup, lookupMeta) {
	var lookups []lookup
	var off uint64
	var end uint64
	var checksum uint32
	hashes := genBytes(20, n)
	for _, h := range hashes {
		addr := toAddr16(hash.New(h))
		length := (rand.Uint64() % 1024)
		checksum = crc32.Update(checksum, crcTable, addr[:])
		start = end
		lookups = append(lookups, lookup{
			a: toAddr16(hash.New(h)),
			r: Range{Offset: off, Length: uint32(length)},
		})
		off += length
		end = start + (rand.Uint64() % 1024)
	}
	return lookups, lookupMeta{
		batchStart: int64(start),
		batchEnd:   int64(end),
		checkSum:   checksum,
		latestHash: hash.New(hashes[len(hashes)-1]),
	}
}

func genBytes(size, count int) (keys [][]byte) {
	src := rand.New(rand.NewSource(int64(size * count)))
	letters := []byte("123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ")
	r := make([]byte, size*count)
	for i := range r {
		r[i] = letters[src.Intn(len(letters))]
	}
	keys = make([][]byte, count)
	for i := range keys {
		keys[i] = r[:size]
		r = r[size:]
	}
	return
}

func TestRoundTripIndexLookupMeta(t *testing.T) {
	// write metadata to buffer
	// read from buffer
}

func TestRoundTripIndexLookupsMeta(t *testing.T) {
	// create writer
	// add lookups through ranges.put
	// flush with flushIndexRecord
	// do a bunch of iters
	// use processIndexRecords2 to read back, make sure roots/checksums are consistent, counts, etc
}

func TestCanBeRootHashRecords(t *testing.T) {
	// The second one is without a timestamp, from an older version of Dolt.
	const current, old = 40, 31
	require.Equal(t, current, rootHashRecordSize())
	possible := map[uint64]bool{}
	for i := range uint64(100) {
		for j := range uint64(100) {
			possible[i*current+j*old] = true
		}
	}
	for size := range uint64(100 * old) {
		require.Equal(t, possible[size], canBeRootHashRecords(size), size)
	}
	require.True(t, canBeRootHashRecords(math.MaxUint64))
}

// writeOldRootHashRecord writes a root hash record like versions of Dolt which did not have
// timestamps in them.
func writeOldRootHashRecord(buf []byte, root hash.Hash) uint32 {
	n := uint32(rootHashRecordSize() - journalRecTagSz - journalRecTimestampSz)
	writeUint32(buf, n)
	buf[4], buf[5] = byte(kindJournalRecTag), byte(rootHashJournalRecKind)
	buf[6] = byte(addrJournalRecTag)
	copy(buf[7:], root[:])
	writeUint32(buf[n-journalRecChecksumSz:], crc(buf[:n-journalRecChecksumSz]))
	return n
}

// makeTestJournal returns a journal with a record for each letter of |layout|: 'c' for a
// chunk, 'r' for a root hash record, and 'o' for one from an older version of Dolt. It also
// returns the data of the chunks, and the last root.
func makeTestJournal(layout string) (journal []byte, datas [][]byte, root hash.Hash) {
	for i, kind := range layout {
		buf := make([]byte, 1024)
		var n uint32
		switch kind {
		case 'c':
			data := bytes.Repeat([]byte{byte(i)}, i+1)
			root = hash.Of(data)
			datas = append(datas, data)
			n = writeChunkRecord(buf, ChunkToCompressedChunk(chunks.NewChunk(data)))
		case 'o':
			n = writeOldRootHashRecord(buf, root)
		case 'r':
			n = writeRootHashRecord(buf, root)
		}
		journal = append(journal, buf[:n]...)
	}
	return journal, datas, root
}

// requireJournalChunks checks that |j| has a chunk for each of |datas|.
func requireJournalChunks(t *testing.T, j *journalWriter, datas [][]byte) {
	for _, data := range datas {
		cc, err := j.getCompressedChunk(hash.Of(data))
		require.NoError(t, err)
		c, err := cc.ToChunk()
		require.NoError(t, err)
		require.Equal(t, data, c.Data())
	}
}

// The index of every valid journal is valid, whichever root hash records are in it.
func TestJournalIndexWithOldRootHashRecords(t *testing.T) {
	ctx := context.Background()
	for name, layout := range map[string]string{
		"Old":          "coccoocco",
		"OldAtStart":   "ooccoco",
		"Mixed":        "cocorcooorrcorccr",
		"UpgradeAtEnd": "ccocoorr",
		"ManyRoots":    "cooooooooooorrrrrrrrrrrrrco",
	} {
		t.Run(name, func(t *testing.T) {
			journal, datas, root := makeTestJournal(layout)
			path := newTestFilePath(t)
			require.NoError(t, os.WriteFile(path, journal, 0o666))

			// The first time, there is no index, and this writes one.
			for i, canWrite := range []bool{true, false, true} {
				j, ok, err := openJournalWriter(ctx, path)
				require.NoError(t, err)
				require.True(t, ok)
				j.maxNovel = 1
				last, err := j.bootstrapJournal(ctx, canWrite, nil, func(err error) { t.Error(err) })
				require.NoError(t, err)
				require.Equal(t, root, last)
				if i > 0 {
					require.Len(t, j.ranges.cached, len(datas))
				}
				requireJournalChunks(t, j, datas)
				require.NoError(t, j.Close())
			}
		})
	}
}

// Every batch of the index but the first starts with the root hash record which the previous
// one ends at. A lookup which overlaps that record is not valid, even if it leaves as many
// bytes as the record has somewhere else.
func TestJournalIndexLookupOverPreviousRoot(t *testing.T) {
	const (
		chunksPerBatch = 2
		lookupRecSz    = 1 + lookupSz
		secondBatch    = chunksPerBatch*lookupRecSz + 1 + lookupMetaSz
	)
	oldRootSz := writeOldRootHashRecord(make([]byte, 1024), hash.Hash{})
	for _, tc := range []struct {
		name   string
		layout [2]string
		rootSz uint32
		// how many lookups of the second batch to move
		moved int
	}{
		{"FirstChunk", [2]string{"ccr", "ccr"}, uint32(rootHashRecordSize()), 1},
		{"AllChunks", [2]string{"ccr", "ccr"}, uint32(rootHashRecordSize()), chunksPerBatch},
		{"FirstChunkOldRoot", [2]string{"cco", "cco"}, oldRootSz, 1},
		{"AllChunksOldRoot", [2]string{"cco", "ccr"}, oldRootSz, chunksPerBatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			path := newTestFilePath(t)
			idxPath := filepath.Join(filepath.Dir(path), journalIndexFileName)
			journal, datas, root := makeTestJournal(tc.layout[0] + tc.layout[1])
			first, firstDatas, firstRoot := makeTestJournal(tc.layout[0])

			bootstrap := func(canWrite bool, datas [][]byte, root hash.Hash) (warnings []error) {
				j, ok, err := openJournalWriter(ctx, path)
				require.NoError(t, err)
				require.True(t, ok)
				j.maxNovel = 1
				last, err := j.bootstrapJournal(ctx, canWrite, nil, func(err error) { warnings = append(warnings, err) })
				require.NoError(t, err)
				require.Equal(t, root, last)
				requireJournalChunks(t, j, datas)
				require.NoError(t, j.Close())
				return warnings
			}
			readIndex := func() error {
				j, ok, err := openJournalWriter(ctx, path)
				require.NoError(t, err)
				require.True(t, ok)
				j.ranges = newRangeIndex()
				j.index, err = os.Open(idxPath)
				require.NoError(t, err)
				rerr := j.readJournalIndex(ctx, false)
				require.NoError(t, j.Close())
				return rerr
			}

			// Each of these adds one batch to the index.
			require.NoError(t, os.WriteFile(path, first, 0o666))
			require.Empty(t, bootstrap(true, firstDatas, firstRoot))
			require.NoError(t, os.WriteFile(path, journal, 0o666))
			require.Empty(t, bootstrap(true, datas, root))
			index, err := os.ReadFile(idxPath)
			require.NoError(t, err)
			require.Len(t, index, 2*secondBatch)
			require.NoError(t, readIndex())

			for i := range tc.moved {
				// The offset follows the tag and the address.
				offset := index[secondBatch+i*lookupRecSz+1+len(addr16{}):][:offsetSize]
				moved := binary.BigEndian.Uint64(offset) - uint64(tc.rootSz)
				if i == 0 {
					rootOff := uint64(len(first)) - uint64(tc.rootSz)
					require.Equal(t, rootOff+chunkRecordPayloadOff, moved)
				}
				binary.BigEndian.PutUint64(offset, moved)
			}
			require.NoError(t, os.WriteFile(idxPath, index, 0o666))
			require.ErrorContains(t, readIndex(), "is not after the previous record")

			// All chunks are read from the journal instead, and the index is replaced if
			// that is possible.
			for _, canWrite := range []bool{false, true} {
				warnings := bootstrap(canWrite, datas, root)
				require.Len(t, warnings, 1)
				require.ErrorContains(t, warnings[0], "rebuilding from journal")
			}
			require.NoError(t, readIndex())
			require.Empty(t, bootstrap(true, datas, root))
		})
	}
}

func TestCheckLookupsRecordSize(t *testing.T) {
	const overhead = chunkRecordPayloadOff + journalRecChecksumSz
	recordSz, _ := chunkRecordSize(CompressedChunk{})
	require.EqualValues(t, overhead, recordSz)

	check := func(length uint32) error {
		m := lookupMeta{batchEnd: int64(length) + overhead}
		return m.checkLookups([]lookup{{r: Range{Offset: chunkRecordPayloadOff, Length: length}}}, 0)
	}
	// The largest record which can be written, and one more byte.
	require.NoError(t, check(journalWriterBuffSize-overhead))
	require.ErrorContains(t, check(journalWriterBuffSize-overhead+1), "invalid index lookup length")
	// The chunk fits without the rest of its record.
	require.ErrorContains(t, check(journalWriterBuffSize), "invalid index lookup length")
	require.ErrorContains(t, check(math.MaxUint32), "invalid index lookup length")
}

func TestCheckLookupsStartRoot(t *testing.T) {
	rootSz := uint32(rootHashRecordSize())
	m := lookupMeta{batchStart: 100, batchEnd: 100 + int64(rootSz)}
	require.NoError(t, m.checkLookups(nil, rootSz))
	// The batch ends within the root hash record it starts with.
	m.batchEnd--
	require.ErrorContains(t, m.checkLookups(nil, rootSz), "starts with a root hash record")
}
