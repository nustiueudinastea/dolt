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
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"sort"

	"github.com/golang/snappy"
	"golang.org/x/sync/errgroup"

	dherrors "github.com/dolthub/dolt/go/libraries/utils/errors"
	"github.com/dolthub/dolt/go/store/chunks"
	"github.com/dolthub/dolt/go/store/hash"
)

// Do not read more than 128MB at a time.
const maxReadSize = 128 * 1024 * 1024

// localMaxReadSize caps a single batched read from the local filesystem. Large
// requests save round trips against a remote store, but against a local file
// they only cost memory: every read in flight holds a buffer of this size.
const localMaxReadSize = 4 * 1024 * 1024

type ToChunker interface {
	Hash() hash.Hash
	ToChunk() (chunks.Chunk, error)
	IsEmpty() bool
	CompressedSize() uint32
	IsGhost() bool
}

// CompressedChunk represents a chunk of data in a table file which is still compressed via snappy.
type CompressedChunk struct {
	// FullCompressedChunk is the entirety of the compressed chunk data including the crc
	FullCompressedChunk []byte
	// CompressedData is just the snappy encoded byte buffer that stores the chunk data
	CompressedData []byte
	// H is the hash of the chunk
	H hash.Hash
	// true if the chunk is a ghost chunk.
	ghost bool
}

var _ ToChunker = CompressedChunk{}

// NewCompressedChunk creates a CompressedChunk
func NewCompressedChunk(h hash.Hash, buff []byte) (CompressedChunk, error) {
	if len(buff) < checksumSize {
		return CompressedChunk{}, errors.New("compressed chunk is too short")
	}
	dataLen := uint64(len(buff)) - checksumSize

	chksum := binary.BigEndian.Uint32(buff[dataLen:])
	compressedData := buff[:dataLen]

	if chksum != crc(compressedData) {
		return CompressedChunk{}, errors.New("checksum error")
	}

	return CompressedChunk{H: h, FullCompressedChunk: buff, CompressedData: compressedData}, nil
}

func NewGhostCompressedChunk(h hash.Hash) CompressedChunk {
	return CompressedChunk{H: h, ghost: true}
}

// ToChunk snappy decodes the compressed data and returns a chunks.Chunk
func (cmp CompressedChunk) ToChunk() (chunks.Chunk, error) {
	if cmp.IsGhost() {
		return *chunks.NewGhostChunk(cmp.H), nil
	}

	data, err := snappy.Decode(nil, cmp.CompressedData)
	if err != nil {
		return chunks.Chunk{}, err
	}
	return chunks.NewChunkWithHash(cmp.H, data), nil
}

// checkSnappyRecordLength returns an error unless |length| bytes can be compressed
// to a chunk record of a table file, however little that saves. snappy.Encode
// panics if it cannot tell in advance that the result will be small enough.
func checkSnappyRecordLength(length uint64) error {
	if length <= math.MaxInt {
		// This is negative if there is no such length.
		most := snappy.MaxEncodedLen(int(length))
		if most >= 0 && uint64(most) <= math.MaxUint32-checksumSize {
			return nil
		}
	}
	return fmt.Errorf("%w: %d bytes before compression", errTableRecordTooLarge, length)
}

// ChunkToCompressedChunk compresses |chunk|, which must not be too large for that.
// See chunkToCompressedChunk for chunks which can be of any size.
func ChunkToCompressedChunk(chunk chunks.Chunk) CompressedChunk {
	compressed := snappy.Encode(nil, chunk.Data())
	length := len(compressed)
	// todo: this append allocates a new buffer and copies |compressed|.
	//  This is costly, but maybe better, as it allows us to reclaim the
	//  extra space allocated in snappy.Encode (see snappy.MaxEncodedLen).
	compressed = append(compressed, []byte{0, 0, 0, 0}...)
	binary.BigEndian.PutUint32(compressed[length:], crc(compressed[:length]))
	return CompressedChunk{H: chunk.Hash(), FullCompressedChunk: compressed, CompressedData: compressed[:length]}
}

// chunkToCompressedChunk is ChunkToCompressedChunk, except that it returns an error
// if |chunk| is too large.
func chunkToCompressedChunk(chunk chunks.Chunk) (CompressedChunk, error) {
	if err := checkSnappyRecordLength(uint64(len(chunk.Data()))); err != nil {
		return CompressedChunk{}, err
	}
	return ChunkToCompressedChunk(chunk), nil
}

// Hash returns the hash of the data
func (cmp CompressedChunk) Hash() hash.Hash {
	return cmp.H
}

// IsEmpty returns true if the chunk contains no data.
func (cmp CompressedChunk) IsEmpty() bool {
	return len(cmp.CompressedData) == 0 || (len(cmp.CompressedData) == 1 && cmp.CompressedData[0] == 0)
}

func (cmp CompressedChunk) IsGhost() bool {
	return cmp.ghost
}

// CompressedSize returns on disk size of the compressed chunk. Includes crc. If that
// does not fit in the result, it is the largest number which does.
func (cmp CompressedChunk) CompressedSize() uint32 {
	return uint32(min(uint64(len(cmp.FullCompressedChunk)), math.MaxUint32))
}

var EmptyCompressedChunk CompressedChunk

func init() {
	EmptyCompressedChunk = ChunkToCompressedChunk(chunks.EmptyChunk)
}

// ErrInvalidTableFile is an error returned when a table file is corrupt or invalid.
var ErrInvalidTableFile = errors.New("invalid or corrupt table file")
var ErrUnsupportedTableFileFormat = errors.New("unsupported table file format")

type indexEntry interface {
	Offset() uint64
	Length() uint32
}

type indexResult struct {
	offset uint64
	length uint32
}

func (ir indexResult) Offset() uint64 {
	return ir.offset
}

func (ir indexResult) Length() uint32 {
	return ir.length
}

type ReaderAtWithStats interface {
	ReadAtWithStats(ctx context.Context, p []byte, off int64, stats *Stats) (n int, err error)
}

type tableReaderAt interface {
	ReaderAtWithStats
	Reader(ctx context.Context) (io.ReadCloser, error)
	Close() error
	clone() (tableReaderAt, error)
}

// tableReader implements get & has queries against a single nbs table. goroutine safe.
// |blockSize| refers to the block-size of the underlying storage. We assume that, each
// time we read data, we actually have to read in blocks of this size. So, we're willing
// to tolerate up to |blockSize| overhead each time we read a chunk, if it helps us group
// more chunks together into a single read request to backing storage.
type tableReader struct {
	idx       tableIndex
	r         tableReaderAt
	blockSize uint64
	// maxReadSize caps how much one batched read may cover. 0 means the
	// package default of |maxReadSize|.
	maxReadSize uint64
}

// newTableReader parses a valid nbs table byte stream and returns a reader. buff must end with an NBS index
// and footer, though it may contain an unspecified number of bytes before that data. r should allow
// retrieving any desired range of bytes from the table.
func newTableReader(_ context.Context, index tableIndex, r tableReaderAt, blockSize uint64) (tableReader, error) {
	return tableReader{
		idx:       index,
		r:         r,
		blockSize: blockSize,
	}, nil
}

// hasMany looks |addrs|, which must be sorted by address prefix, up in the index.
func (tr tableReader) hasMany(addrs []hasRecord, keeper keeperF) (bool, gcBehavior, error) {
	return tr.idx.hasMany(addrs, keeper)
}

func (tr tableReader) count() uint32 {
	return tr.idx.chunkCount()
}

func (tr tableReader) uncompressedLen() (uint64, error) {
	return tr.idx.totalUncompressedData(), nil
}

func (tr tableReader) index() (tableIndex, error) {
	return tr.idx, nil
}

// returns true iff |h| can be found in this table.
func (tr tableReader) has(h hash.Hash, keeper keeperF) (bool, gcBehavior, error) {
	_, ok, err := tr.idx.lookup(&h)
	if ok && keeper != nil && keeper(h) {
		return false, gcBehavior_Block, nil
	}
	return ok, gcBehavior_Continue, err
}

// returns the storage associated with |h|, iff present. Returns nil if absent. On success,
// the returned byte slice directly references the underlying storage.
func (tr tableReader) get(ctx context.Context, h hash.Hash, keeper keeperF, stats *Stats) ([]byte, gcBehavior, error) {
	e, found, err := tr.idx.lookup(&h)
	if err != nil {
		return nil, gcBehavior_Continue, err
	}
	if !found {
		return nil, gcBehavior_Continue, nil
	}

	if keeper != nil && keeper(h) {
		return nil, gcBehavior_Block, nil
	}

	buff, err := tr.readRecord(ctx, e.Offset(), e.Length(), stats)
	if err != nil {
		return nil, gcBehavior_Continue, err
	}

	cmp, err := NewCompressedChunk(h, buff)

	if err != nil {
		return nil, gcBehavior_Continue, err
	}

	if len(cmp.CompressedData) == 0 {
		return nil, gcBehavior_Continue, errors.New("failed to get data")
	}

	chnk, err := cmp.ToChunk()

	if err != nil {
		return nil, gcBehavior_Continue, err
	}

	return chnk.Data(), gcBehavior_Continue, nil
}

// readRecord reads a single chunk record.
func (tr tableReader) readRecord(ctx context.Context, offset uint64, length uint32, stats *Stats) ([]byte, error) {
	off, sz, err := checkReadRange(offset, spanEnd(offset, uint64(length)))
	if err != nil {
		return nil, err
	}
	buff := make([]byte, sz) // TODO: Avoid this allocation for every get
	n, err := tr.r.ReadAtWithStats(ctx, buff, off, stats)
	if err != nil {
		return nil, err
	}
	if n != sz {
		return nil, errors.New("failed to read all data")
	}
	return buff, nil
}

type offsetRec struct {
	a      *hash.Hash
	offset uint64
	length uint32
}

type offsetRecSlice []offsetRec

func (hs offsetRecSlice) Len() int           { return len(hs) }
func (hs offsetRecSlice) Less(i, j int) bool { return hs[i].offset < hs[j].offset }
func (hs offsetRecSlice) Swap(i, j int)      { hs[i], hs[j] = hs[j], hs[i] }

var _ chunkReader = tableReader{}

func (tr tableReader) readCompressedAtOffsets(
	ctx context.Context,
	rb readBatch,
	found func(context.Context, ToChunker),
	stats *Stats,
) error {
	return tr.readAtOffsetsWithCB(ctx, rb, stats, func(ctx context.Context, cmp ToChunker) error {
		found(ctx, cmp)
		return nil
	})
}

func (tr tableReader) readAtOffsets(
	ctx context.Context,
	rb readBatch,
	found func(context.Context, *chunks.Chunk),
	stats *Stats,
) error {
	return tr.readAtOffsetsWithCB(ctx, rb, stats, func(ctx context.Context, cmp ToChunker) error {
		chk, err := cmp.ToChunk()

		if err != nil {
			return err
		}

		found(ctx, &chk)
		return nil
	})
}

func (tr tableReader) readAtOffsetsWithCB(
	ctx context.Context,
	rb readBatch,
	stats *Stats,
	cb func(ctx context.Context, cmp ToChunker) error,
) error {
	off, readLength, err := checkReadRange(rb.start, rb.end)
	if err != nil {
		return err
	}
	buff := make([]byte, readLength)

	n, err := tr.r.ReadAtWithStats(ctx, buff, off, stats)
	if err != nil {
		return err
	}

	if n != readLength {
		return errors.New("failed to read all data")
	}

	for i := range rb.recs {
		cmp, err := rb.ExtractChunkFromRead(buff, i)
		if err != nil {
			return err
		}

		err = cb(ctx, cmp)
		if err != nil {
			return err
		}
	}

	return nil
}

// getMany retrieves multiple stored blocks and optimizes by attempting to read in larger physical
// blocks which contain multiple stored blocks. |reqs| must be sorted by address prefix.
func (tr tableReader) getMany(
	ctx context.Context,
	eg *errgroup.Group,
	reqs []getRecord,
	found func(context.Context, *chunks.Chunk),
	keeper keeperF,
	stats *Stats) (bool, gcBehavior, error) {

	// Pass #1: Look |reqs| up in the index (both are sorted by address) and build the set
	// of table locations which must be read in order to satisfy the getMany operation.
	offsetRecords, remaining, gcb, err := tr.findOffsets(reqs, keeper)
	if err != nil {
		return false, gcBehavior_Continue, err
	}
	if gcb != gcBehavior_Continue {
		return remaining, gcb, nil
	}
	err = tr.getManyAtOffsets(ctx, eg, offsetRecords, found, stats)
	return remaining, gcBehavior_Continue, err
}
func (tr tableReader) getManyCompressed(ctx context.Context, eg *errgroup.Group, reqs []getRecord, found func(context.Context, ToChunker), keeper keeperF, stats *Stats) (bool, gcBehavior, error) {
	// Pass #1: Look |reqs| up in the index (both are sorted by address) and build the set
	// of table locations which must be read in order to satisfy the getMany operation.
	offsetRecords, remaining, gcb, err := tr.findOffsets(reqs, keeper)
	if err != nil {
		return false, gcb, err
	}
	if gcb != gcBehavior_Continue {
		return remaining, gcb, nil
	}
	err = tr.getManyCompressedAtOffsets(ctx, eg, offsetRecords, found, stats)
	return remaining, gcBehavior_Continue, err
}

func (tr tableReader) getManyCompressedAtOffsets(ctx context.Context, eg *errgroup.Group, offsetRecords offsetRecSlice, found func(context.Context, ToChunker), stats *Stats) error {
	return tr.getManyAtOffsetsWithReadFunc(ctx, eg, offsetRecords, stats, func(
		ctx context.Context,
		rb readBatch,
		stats *Stats) error {
		return tr.readCompressedAtOffsets(ctx, rb, found, stats)
	})
}

func (tr tableReader) getManyAtOffsets(
	ctx context.Context,
	eg *errgroup.Group,
	offsetRecords offsetRecSlice,
	found func(context.Context, *chunks.Chunk),
	stats *Stats,
) error {
	return tr.getManyAtOffsetsWithReadFunc(ctx, eg, offsetRecords, stats, func(
		ctx context.Context,
		rb readBatch,
		stats *Stats) error {
		return tr.readAtOffsets(ctx, rb, found, stats)
	})
}

// readBatch is a run of chunk records to fetch with a single read of the bytes
// in [start, end). |end| is the furthest any record reaches, which is not
// necessarily where the last one ends: records can overlap.
type readBatch struct {
	recs  offsetRecSlice
	start uint64
	end   uint64
}

func (rb readBatch) ExtractChunkFromRead(buff []byte, idx int) (CompressedChunk, error) {
	rec := rb.recs[idx]
	chunkStart := rec.offset - rb.start
	return NewCompressedChunk(hash.Hash(*rec.a), buff[chunkStart:chunkStart+uint64(rec.length)])
}

// checkReadRange converts the byte range [start, end) to the types needed to
// read it, rejecting one which could not be allocated or addressed. Only a
// corrupt index describes such a range.
func checkReadRange(start, end uint64) (off int64, length int, err error) {
	return checkReadRangeWithin(start, end, maxAllocSize)
}

// checkReadRangeWithin is checkReadRange for a platform which can allocate at
// most |maxAlloc| bytes at once. Whatever that is, the length has to fit in an int.
func checkReadRangeWithin(start, end, maxAlloc uint64) (off int64, length int, err error) {
	if end < start || end > math.MaxInt64 || end-start > min(maxAlloc, math.MaxInt) {
		return 0, 0, fmt.Errorf("invalid read of byte range [%d, %d)", start, end)
	}
	return int64(start), int(end - start), nil
}

// spanEnd returns where a span of |length| bytes at |offset| ends. Only a corrupt
// index has a span which wraps. That saturates, so that checkReadRange rejects a
// read of it instead of reading the wrong bytes.
func spanEnd(offset, length uint64) uint64 {
	end, carry := bits.Add64(offset, length, 0)
	if carry != 0 {
		return math.MaxUint64
	}
	return end
}

// spanRun is a run of byte spans which one read can cover. |first| and |count|
// index the sorted span list the run was built from.
type spanRun struct {
	start uint64
	end   uint64
	first int
	count int
}

// groupSpans partitions |count| byte spans, read through |spanAt| and sorted by
// offset, into the runs a reader should fetch. Spans join a run while
// canReadAhead judges the gap between them worth reading over.
//
// Both table files and archives group their reads with this. They differ in what
// a span belongs to, not in when two of them are worth fetching together.
func groupSpans(count int, spanAt func(int) byteSpan, blockSize uint64) []spanRun {
	// Not sized for |count|, because dense requests end up in only a few runs.
	var runs []spanRun
	for i := 0; i < count; i++ {
		span := spanAt(i)
		end := spanEnd(span.offset, span.length)
		rec := offsetRec{offset: span.offset, length: uint32(span.length)}

		if n := len(runs); n > 0 {
			cur := &runs[n-1]
			if newEnd, canRead := canReadAhead(rec, cur.start, cur.end, blockSize); canRead {
				// canReadAhead leaves the end alone for a span which starts inside
				// the run. Take the furthest end so a span contained in an earlier
				// one cannot shorten the read below what a member needs.
				cur.end = max(newEnd, end)
				cur.count++
				continue
			}
		}

		runs = append(runs, spanRun{start: span.offset, end: end, first: i, count: 1})
	}
	return runs
}

// groupSpansWithLimit is groupSpans with a cap on how many bytes a run may cover.
//
// groupSpans only stops growing a run which has already reached |maxReadSize|,
// so its runs can overshoot by a whole span. Here the cap is checked against the
// size the run would grow to. A run exceeds |maxBatchBytes| only when a single
// span does, since that span has to be read somehow.
//
// A |maxBatchBytes| of 0, or of at least |maxReadSize|, gives exactly the runs
// groupSpans does, so the ranges requested from remote storage do not change.
func groupSpansWithLimit(count int, spanAt func(int) byteSpan, blockSize, maxBatchBytes uint64) []spanRun {
	if maxBatchBytes == 0 || maxBatchBytes >= maxReadSize {
		return groupSpans(count, spanAt, blockSize)
	}

	var runs []spanRun
	for i := 0; i < count; i++ {
		span := spanAt(i)
		end := spanEnd(span.offset, span.length)

		if n := len(runs); n > 0 {
			cur := &runs[n-1]
			if end <= cur.end {
				// Already covered. This comes before the cap because a run made
				// of one oversized span is over it from the start, and a repeat
				// of that span must not read it a second time.
				cur.count++
				continue
			}
			nearby := span.offset <= cur.end || span.offset-cur.end <= blockSize
			if nearby && end-cur.start <= maxBatchBytes {
				cur.end = end
				cur.count++
				continue
			}
		}

		runs = append(runs, spanRun{start: span.offset, end: end, first: i, count: 1})
	}
	return runs
}

func toReadBatches(offsets offsetRecSlice, blockSize, maxBatchBytes uint64) []readBatch {
	runs := groupSpansWithLimit(len(offsets), func(i int) byteSpan {
		return byteSpan{offset: offsets[i].offset, length: uint64(offsets[i].length)}
	}, blockSize, maxBatchBytes)

	res := make([]readBatch, 0, len(runs))
	for _, run := range runs {
		res = append(res, readBatch{
			recs:  offsets[run.first : run.first+run.count],
			start: run.start,
			end:   run.end,
		})
	}
	return res
}

// readBatches returns the reads needed to fetch |offsets|, sorted by offset, from
// this table. There can be duplicates of a particular location.
func (tr tableReader) readBatches(offsets offsetRecSlice) []readBatch {
	return toReadBatches(offsets, tr.blockSize, tr.maxReadSize)
}

func (tr tableReader) getManyAtOffsetsWithReadFunc(
	ctx context.Context,
	eg *errgroup.Group,
	offsetRecords offsetRecSlice,
	stats *Stats,
	readAtOffsets func(
		ctx context.Context,
		rb readBatch,
		stats *Stats) error,
) error {
	batches := tr.readBatches(offsetRecords)
	for i := range batches {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		i := i
		eg.Go(func() error {
			return readAtOffsets(ctx, batches[i], stats)
		})
	}
	return nil
}

// findOffsets finds the table locations which must be read in order to get each
// chunk in |reqs|, which must be sorted by address prefix. If this table contains
// all requested chunks remaining will be set to false upon return. If some are
// not here, then remaining will be true. The result offsetRecSlice is sorted in
// offset order.
func (tr tableReader) findOffsets(reqs []getRecord, keeper keeperF) (ors offsetRecSlice, remaining bool, gcb gcBehavior, err error) {
	ors, remaining, gcb, err = tr.idx.findOffsets(reqs, keeper)
	if len(ors) > 1 {
		sort.Sort(ors)
	}
	return ors, remaining, gcb, err
}

func canReadAhead(fRec offsetRec, curStart, curEnd, blockSize uint64) (newEnd uint64, canRead bool) {
	if fRec.offset < curEnd {
		// |offsetRecords| will contain an offsetRecord for *every* chunkRecord whose address
		// prefix matches the prefix of a requested address. If the set of requests contains
		// addresses which share a common prefix, then it's possible for multiple offsetRecords
		// to reference the same table offset position. In that case, we'll see sequential
		// offsetRecords with the same fRec.offset.
		return curEnd, true
	}

	if curEnd-curStart >= maxReadSize {
		return curEnd, false
	}

	if fRec.offset-curEnd > blockSize {
		return curEnd, false
	}

	return spanEnd(fRec.offset, uint64(fRec.length)), true
}

// calcReads returns how many reads getMany needs for |reqs|.
func (tr tableReader) calcReads(reqs []getRecord, blockSize uint64, keeper keeperF) (int, bool, gcBehavior, error) {
	var offsetRecords offsetRecSlice
	// Pass #1: Build the set of table locations which must be read in order to find all the elements of |reqs| which are present in this table.
	offsetRecords, remaining, gcb, err := tr.findOffsets(reqs, keeper)
	if err != nil {
		return 0, false, gcb, err
	}
	if gcb != gcBehavior_Continue {
		return 0, false, gcb, nil
	}

	return len(tr.readBatches(offsetRecords)), remaining, gcBehavior_Continue, nil
}

func (tr tableReader) extract(ctx context.Context, chunks chan<- extractRecord) error {
	sendChunk := func(or offsetRec) error {
		buff, err := tr.readRecord(ctx, or.offset, or.length, &Stats{})
		if err != nil {
			return err
		}
		cmp, err := NewCompressedChunk(hash.Hash(*or.a), buff)

		if err != nil {
			return err
		}

		chnk, err := cmp.ToChunk()

		if err != nil {
			return err
		}

		chunks <- extractRecord{a: *or.a, data: chnk.Data()}
		return nil
	}

	var ors offsetRecSlice
	for i := uint32(0); i < tr.idx.chunkCount(); i++ {
		h := new(hash.Hash)
		e, err := tr.idx.indexEntry(i, h)
		if err != nil {
			return err
		}
		ors = append(ors, offsetRec{h, e.Offset(), e.Length()})
	}
	sort.Sort(ors)
	for _, or := range ors {
		err := sendChunk(or)
		if err != nil {
			return err
		}
	}

	return nil
}

func (tr tableReader) reader(ctx context.Context, _ dherrors.FatalBehavior) (io.ReadCloser, uint64, error) {
	i, _ := tr.index()
	sz := i.tableFileSize()
	r, err := tr.r.Reader(ctx)
	if err != nil {
		return nil, 0, err
	}
	return r, sz, nil
}

func (tr tableReader) getRecordRanges(ctx context.Context, behavior dherrors.FatalBehavior, requests []getRecord, keeper keeperF) (map[hash.Hash]Range, gcBehavior, error) {
	// findOffsets sets getRecord.found
	recs, _, gcb, err := tr.findOffsets(requests, keeper)
	if err != nil {
		return nil, gcb, err
	}
	if gcb != gcBehavior_Continue {
		return nil, gcb, nil
	}
	ranges := make(map[hash.Hash]Range, len(recs))
	for _, r := range recs {
		ranges[*r.a] = Range{
			Offset: r.offset,
			Length: r.length,
		}
	}
	return ranges, gcBehavior_Continue, nil
}

func (tr tableReader) currentSize() uint64 {
	return tr.idx.tableFileSize()
}

func (tr tableReader) close() error {
	return errors.Join(tr.idx.Close(), tr.r.Close())
}

func (tr tableReader) clone() (tableReader, error) {
	idx, err := tr.idx.clone()
	if err != nil {
		return tableReader{}, err
	}
	r, err := tr.r.clone()
	if err != nil {
		idx.Close()
		return tableReader{}, err
	}
	return tableReader{
		idx:         idx,
		r:           r,
		blockSize:   tr.blockSize,
		maxReadSize: tr.maxReadSize,
	}, nil
}

type chunkRecord struct {
	offset uint64
	length uint32
	hash   hash.Hash
}

// chunkRecordStream reads the chunk records of a table file from front to back.
type chunkRecordStream struct {
	r   *bufio.Reader
	pos uint64
	buf []byte
	// err is the first error from |r|. Nothing can be read after that.
	err error
}

// newChunkRecordStream returns a stream to read |recs| from, which must not be
// empty and must be sorted by offset.
func (tr tableReader) newChunkRecordStream(ctx context.Context, recs []chunkRecord, stats *Stats) (*chunkRecordStream, error) {
	last := recs[len(recs)-1]
	end := spanEnd(last.offset, uint64(last.length))
	if end > math.MaxInt64 {
		return nil, fmt.Errorf("%w: chunk %s ends at offset %d", ErrCorruptTableIndex, last.hash.String(), end)
	}
	return &chunkRecordStream{
		r: bufio.NewReader(io.NewSectionReader(&bridgeReaderAt{
			rdr:   tr.r,
			ctx:   ctx,
			stats: stats,
		}, 0, int64(end))),
		buf: make([]byte, localMaxReadSize),
	}, nil
}

// next returns the bytes of |rec|, which are only valid until the next call. Unless
// that sets |err|, records after |rec| can be read even if this one cannot.
func (s *chunkRecordStream) next(rec chunkRecord) ([]byte, error) {
	if s.err != nil {
		return nil, s.err
	}
	if rec.offset < s.pos {
		return nil, fmt.Errorf("%w: chunk record at offset %d overlaps the one before it, which ends at %d", ErrCorruptTableIndex, rec.offset, s.pos)
	}
	var err error
	if s.buf, err = growBuffer(s.buf, uint64(rec.length)); err != nil {
		return nil, err
	}
	// There is only a gap if the record in it could not be read, or is missing from the index.
	if gap := int64(rec.offset - s.pos); gap > 0 {
		if _, s.err = io.CopyN(io.Discard, s.r, gap); s.err != nil {
			return nil, fmt.Errorf("read error: %w", s.err)
		}
	}
	data := s.buf[:rec.length]
	if _, s.err = io.ReadFull(s.r, data); s.err != nil {
		return nil, fmt.Errorf("read error: %w", s.err)
	}
	s.pos = rec.offset + uint64(rec.length)
	return data, nil
}

func (tr tableReader) iterateAllChunks(ctx context.Context, cb func(chunk chunks.Chunk), stats *Stats) error {
	count := tr.idx.chunkCount()
	if count == 0 {
		return nil
	}

	// Collect all chunk info then sort by offset.
	// The index is sorted by prefix, but we need to process chunkRecs in storage order (by offset)
	chunkRecs := make([]chunkRecord, 0, count)
	for i := uint32(0); i < count; i++ {
		var h hash.Hash
		ie, err := tr.idx.indexEntry(i, &h)
		if err != nil {
			return err
		}

		chunkRecs = append(chunkRecs, chunkRecord{
			offset: ie.Offset(),
			length: ie.Length(),
			hash:   h,
		})
	}
	sort.Slice(chunkRecs, func(i, j int) bool {
		return chunkRecs[i].offset < chunkRecs[j].offset
	})

	stream, err := tr.newChunkRecordStream(ctx, chunkRecs, stats)
	if err != nil {
		return err
	}
	for _, chunk := range chunkRecs {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}

		chunkData, err := stream.next(chunk)
		if err != nil {
			return fmt.Errorf("chunk %s: %w", chunk.hash.String(), err)
		}

		cchk, err := NewCompressedChunk(chunk.hash, chunkData)
		if err != nil {
			return err
		}
		chk, err := cchk.ToChunk()
		if err != nil {
			return err
		}

		// Process the chunk
		cb(chk)
	}

	return nil
}

func (tr tableReader) tolerantIterateAllChunks(ctx context.Context, cb func(chunk chunks.Chunk), errCb func(error), stats *Stats) {
	count := tr.idx.chunkCount()
	if count == 0 {
		return
	}

	chunkRecs := make([]chunkRecord, 0, count)
	for i := uint32(0); i < count; i++ {
		var h hash.Hash
		ie, err := tr.idx.indexEntry(i, &h)
		if err != nil {
			errCb(fmt.Errorf("chunk index entry %d: %w", i, err))
			continue
		}
		chunkRecs = append(chunkRecs, chunkRecord{
			offset: ie.Offset(),
			length: ie.Length(),
			hash:   h,
		})
	}
	if len(chunkRecs) == 0 {
		return
	}
	sort.Slice(chunkRecs, func(i, j int) bool {
		return chunkRecs[i].offset < chunkRecs[j].offset
	})

	stream, err := tr.newChunkRecordStream(ctx, chunkRecs, stats)
	if err != nil {
		errCb(err)
		return
	}
	for _, chunk := range chunkRecs {
		if ctx.Err() != nil {
			return
		}

		chunkData, err := stream.next(chunk)
		if err != nil {
			errCb(fmt.Errorf("chunk %s: %w", chunk.hash.String(), err))
			if stream.err != nil {
				// Stream position is unknown after a read failure; cannot safely continue sequential read.
				return
			}
			continue
		}

		cchk, err := NewCompressedChunk(chunk.hash, chunkData)
		if err != nil {
			// Bytes were already consumed from the stream, so we can continue to the next chunk.
			errCb(fmt.Errorf("chunk %s: %w", chunk.hash.String(), err))
			continue
		}

		chk, err := cchk.ToChunk()
		if err != nil {
			errCb(fmt.Errorf("chunk %s: decompress error: %w", chunk.hash.String(), err))
			continue
		}

		cb(chk)
	}
}
