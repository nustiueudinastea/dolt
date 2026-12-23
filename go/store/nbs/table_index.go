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
	"errors"
	"fmt"
	"io"
	"runtime"
	"runtime/debug"
	"sync/atomic"

	"github.com/nustiueudinastea/dolt/go/store/hash"
)

var (
	ErrWrongBufferSize = errors.New("buffer length and/or capacity incorrect for chunkCount specified in footer")
	ErrWrongCopySize   = errors.New("could not copy enough bytes")

	// ErrCorruptTableIndex is returned when a table file index looks wrong.
	// Prefixes aren't sorted, offsets pointing past the end of the file, etc.
	ErrCorruptTableIndex = errors.New("corrupt table file index")
)

// By setting this to false, you can make tablefile index creation cheaper. In
// exchange, the panics which leaked table files create do not come with as
// much information.

var TableIndexGCFinalizerWithStackTrace = true

type tableIndex interface {
	// entrySuffixMatches returns true if the entry at index |idx| matches
	// the suffix of the address |h|. Used by |lookup| after finding
	// matching indexes based on |Prefixes|.
	entrySuffixMatches(idx uint32, h *hash.Hash) (bool, error)

	// indexEntry returns the |indexEntry| at |idx|. Optionally puts the
	// full address of that entry in |a| if |a| is not |nil|.
	indexEntry(idx uint32, a *hash.Hash) (indexEntry, error)

	// lookup returns an |indexEntry| for the chunk corresponding to the
	// provided address |h|. Second returns is |true| if an entry exists
	// and |false| otherwise.
	lookup(h *hash.Hash) (indexEntry, bool, error)

	// hasMany sets hasRecord.has for each of |addrs| which is indexed. It
	// implements chunkReader.hasMany for a table file. |addrs| must be sorted
	// by prefix.
	//
	// This and findOffsets take a whole batch so that searching it costs one
	// call through this interface, rather than one per comparison.
	hasMany(addrs []hasRecord, keeper keeperF) (remaining bool, gcb gcBehavior, err error)

	// findOffsets sets getRecord.found for each of |reqs| which is indexed,
	// and returns where to read them, in the order of |reqs|. |remaining| is
	// true if any were not found. |reqs| must be sorted by prefix.
	//
	// If |keeper| blocks, or on error, no getRecord is modified.
	findOffsets(reqs []getRecord, keeper keeperF) (ors offsetRecSlice, remaining bool, gcb gcBehavior, err error)

	// Ordinals returns a slice of indexes which maps the |i|th chunk in
	// the indexed file to its corresponding entry in index. The |i|th
	// entry in the result is the |i|th chunk in the indexed file, and its
	// corresponding value in the slice is the index entry that maps to it.
	ordinals(ctx context.Context) ([]uint32, func(), error)

	// Prefixes returns the sorted slice of |uint64| |addr| prefixes; each
	// entry corresponds to an indexed chunk address.
	prefixes(ctx context.Context) ([]uint64, func(), error)

	// chunkCount returns the total number of chunks in the indexed file.
	chunkCount() uint32

	// tableFileSize returns the total size of the indexed table file, in bytes.
	tableFileSize() uint64

	// totalUncompressedData returns the total uncompressed data size of
	// the table file. Used for informational statistics only.
	totalUncompressedData() uint64

	// Close releases any resources used by this tableIndex.
	Close() error

	// clone returns a |tableIndex| with the same contents which can be
	// |Close|d independently.
	clone() (tableIndex, error)
}

func ReadTableFooter(rd io.ReadSeeker) (chunkCount uint32, totalUncompressedData uint64, err error) {
	footerSize := int64(magicNumberSize + uint64Size + uint32Size)
	_, err = rd.Seek(-footerSize, io.SeekEnd)

	if err != nil {
		return 0, 0, err
	}

	footer := make([]byte, footerSize)
	_, err = io.ReadFull(rd, footer)

	if err != nil {
		return 0, 0, err
	}

	if string(footer[uint32Size+uint64Size:]) != magicNumber {
		// Give a nice error message if this is a table file format which we will support in the future.
		possibleDarc := string(footer[len(footer)-doltMagicSize:])
		if possibleDarc == doltMagicNumber {
			return 0, 0, ErrUnsupportedTableFileFormat
		}

		return 0, 0, ErrInvalidTableFile
	}

	chunkCount = binary.BigEndian.Uint32(footer)
	totalUncompressedData = binary.BigEndian.Uint64(footer[uint32Size:])

	return
}

// offsets1Size returns the size of the buffer an onHeapTableIndex needs on top of
// the index itself: the offsets of the first half of its chunks, rounded up.
func offsets1Size(chunkCount uint32) (int, error) {
	return allocSize(uint64(chunkCount-chunkCount/2), offsetSize)
}

// parses a valid nbs tableIndex from a byte stream. |buff| must end with an NBS index
// and footer and its length must match the expected indexSize for the chunkCount specified in the footer.
// Retains the buffer and does not allocate new memory except for offsets, computes on buff in place.
func parseTableIndex(ctx context.Context, buff []byte, q MemoryQuotaProvider) (onHeapTableIndex, error) {
	chunkCount, totalUncompressedData, err := ReadTableFooter(bytes.NewReader(buff))
	if err != nil {
		return onHeapTableIndex{}, err
	}
	// The footer may claim any number of chunks. Do not allocate anything for
	// them before knowing that they are there.
	if uint64(len(buff)) != indexSize(chunkCount)+footerSize {
		return onHeapTableIndex{}, ErrWrongBufferSize
	}

	offsets1Sz, err := offsets1Size(chunkCount)
	if err != nil {
		return onHeapTableIndex{}, err
	}
	offsetsBuff1, err := q.AcquireQuotaByteSlice(ctx, offsets1Sz)
	if err != nil {
		return onHeapTableIndex{}, err
	}
	idx, err := newOnHeapTableIndex(buff, offsetsBuff1, chunkCount, totalUncompressedData, q)
	if err != nil {
		q.ReleaseQuotaBytes(len(offsetsBuff1))
	}
	return idx, err
}

// similar to parseTableIndex except that it uses the given |offsetsBuff1|
// instead of allocating the additional space.
func parseTableIndexWithOffsetBuff(buff []byte, offsetsBuff1 []byte, q MemoryQuotaProvider) (onHeapTableIndex, error) {
	chunkCount, totalUncompressedData, err := ReadTableFooter(bytes.NewReader(buff))
	if err != nil {
		return onHeapTableIndex{}, err
	}

	return newOnHeapTableIndex(buff, offsetsBuff1, chunkCount, totalUncompressedData, q)
}

// parseTableIndexByCopy reads the footer, copies indexSize(chunkCount) bytes, and parses an on heap table index.
// Useful to create an onHeapTableIndex without retaining the entire underlying array of data.
func parseTableIndexByCopy(ctx context.Context, buff []byte, q MemoryQuotaProvider) (onHeapTableIndex, error) {
	return readTableIndexByCopy(ctx, bytes.NewReader(buff), q)
}

// readTableIndexByCopy loads an index into memory from an io.ReadSeeker
// Caution: Allocates new memory for entire index
func readTableIndexByCopy(ctx context.Context, rd io.ReadSeeker, q MemoryQuotaProvider) (onHeapTableIndex, error) {
	chunkCount, totalUncompressedData, err := ReadTableFooter(rd)
	if err != nil {
		return onHeapTableIndex{}, err
	}
	idxSz, err := allocSize(indexSize(chunkCount)+footerSize, 1)
	if err != nil {
		return onHeapTableIndex{}, fmt.Errorf("table file index is too large to read on this platform: %w", err)
	}
	_, err = rd.Seek(-int64(idxSz), io.SeekEnd)
	if err != nil {
		return onHeapTableIndex{}, err
	}

	buff, err := q.AcquireQuotaByteSlice(ctx, idxSz)
	if err != nil {
		return onHeapTableIndex{}, err
	}

	_, err = io.ReadFull(rd, buff)
	if err != nil {
		q.ReleaseQuotaBytes(len(buff))
		return onHeapTableIndex{}, err
	}

	offsets1Sz, err := offsets1Size(chunkCount)
	if err != nil {
		q.ReleaseQuotaBytes(len(buff))
		return onHeapTableIndex{}, err
	}
	offsets1Buff, err := q.AcquireQuotaByteSlice(ctx, offsets1Sz)
	if err != nil {
		q.ReleaseQuotaBytes(len(buff))
		return onHeapTableIndex{}, err
	}

	idx, err := newOnHeapTableIndex(buff, offsets1Buff, chunkCount, totalUncompressedData, q)
	if err != nil {
		q.ReleaseQuotaBytes(len(buff))
		q.ReleaseQuotaBytes(len(offsets1Buff))
	}
	return idx, err
}

type onHeapTableIndex struct {
	q      MemoryQuotaProvider
	refCnt *int32
	// prefixTuples is a packed array of 12 byte tuples:
	// (8 byte addr prefix, 4 byte uint32 ordinal)
	// it is sorted by addr prefix, the ordinal value
	// can be used to lookup offset and addr suffix
	prefixTuples []byte
	// the offsets arrays contains packed uint64s
	offsets1 []byte
	offsets2 []byte
	// suffixes is a array of 12 byte addr suffixes
	suffixes []byte
	// footer contains in the table file footer
	footer []byte

	tableFileSz    uint64
	uncompressedSz uint64
	count          uint32
}

var _ tableIndex = &onHeapTableIndex{}

// newOnHeapTableIndex converts a table file index with stored lengths on
// |indexBuff| into an index with stored offsets. Since offsets are twice the
// size of a length, we need to allocate additional space to store all the
// offsets. It stores the first n - n/2 offsets in |offsetsBuff1| (the
// additional space) and the rest into the region of |indexBuff| previously
// occupied by lengths. |onHeapTableIndex| computes directly on the given
// |indexBuff| and |offsetsBuff1| buffers.
func newOnHeapTableIndex(indexBuff []byte, offsetsBuff1 []byte, count uint32, totalUncompressedData uint64, q MemoryQuotaProvider) (onHeapTableIndex, error) {
	if uint64(len(indexBuff)) != indexSize(count)+footerSize {
		return onHeapTableIndex{}, ErrWrongBufferSize
	}

	cnt64 := uint64(count)

	tuples := indexBuff[:prefixTupleSize*cnt64]
	lengths := indexBuff[prefixTupleSize*cnt64 : prefixTupleSize*cnt64+lengthSize*cnt64]
	suffixes := indexBuff[prefixTupleSize*cnt64+lengthSize*cnt64 : indexSize(count)]
	footer := indexBuff[indexSize(count):]

	chunks2 := cnt64 / 2

	r := NewOffsetsReader(bytes.NewReader(lengths))
	_, err := io.ReadFull(r, offsetsBuff1)
	if err != nil {
		return onHeapTableIndex{}, err
	}

	// reuse |lengths| for offsets
	offsetsBuff2 := lengths
	if chunks2 > 0 {
		b := offsetsBuff2[:chunks2*offsetSize]
		if _, err = io.ReadFull(r, b); err != nil {
			return onHeapTableIndex{}, err
		}
	}

	ti := onHeapTableIndex{
		q:              q,
		prefixTuples:   tuples,
		offsets1:       offsetsBuff1,
		offsets2:       offsetsBuff2,
		suffixes:       suffixes,
		footer:         footer,
		count:          count,
		uncompressedSz: totalUncompressedData,
	}
	if err = ti.validate(); err != nil {
		return onHeapTableIndex{}, err
	}

	refCnt := new(int32)
	*refCnt = 1

	if TableIndexGCFinalizerWithStackTrace {
		stack := string(debug.Stack())
		runtime.SetFinalizer(refCnt, func(i *int32) {
			panic(fmt.Sprintf("OnHeapTableIndex %x not closed:\n%s", refCnt, stack))
		})
	} else {
		runtime.SetFinalizer(refCnt, func(i *int32) {
			panic(fmt.Sprintf("OnHeapTableIndex %x was not closed", refCnt))
		})
	}

	ti.refCnt = refCnt
	return ti, nil
}

// validate checks the structural invariants that the read path for the table
// file relies on. The index in the table file format has no checksums built
// in, so this is also how we sanity check that what we're dealing with
// actually makes sense as an index.
//
// This runs on every index parse. Each check here asserts a precondition
// that the future read path will rely on:
//
//   - Prefixes are sorted, which is what makes the binary search in
//     [onHeapTableIndex.findPrefix] correct.
//   - Ordinals are in [0, chunkCount), which keeps
//     [onHeapTableIndex.offsetAt] and the suffixes slicing in bounds.
//   - Offsets increase by more than |checksumSize|, which keeps the
//     length [onHeapTableIndex.getIndexEntry] computes from underflowing.
//
// These are simple preconditions which make the read path well behaved going
// forward. Deeper checks which attempt to more thoroughly verify the index
// contents live in [onHeapTableIndex.deepValidate] instead.
//
// These checks make one full pass over the prefix tuples and one over the
// offsets. They do not allocate.
func (ti onHeapTableIndex) validate() error {
	var prevPrefix uint64
	for i, off := uint32(0), int64(0); i < ti.count; i, off = i+1, off+prefixTupleSize {
		tuple := ti.prefixTuples[off : off+prefixTupleSize]

		prefix := binary.BigEndian.Uint64(tuple)
		if prefix < prevPrefix {
			return fmt.Errorf("%w: prefix tuple %d of %d is out of order: %016x follows %016x",
				ErrCorruptTableIndex, i, ti.count, prefix, prevPrefix)
		}
		prevPrefix = prefix

		ord := binary.BigEndian.Uint32(tuple[hash.PrefixLen:])
		if ord >= ti.count {
			return fmt.Errorf("%w: prefix tuple %d of %d has out of range ordinal %d",
				ErrCorruptTableIndex, i, ti.count, ord)
		}
	}

	// A chunk record is a non-empty snappy frame followed by a crc32, so the
	// offsets must strictly increase from one to the next by more than |checksumSize|.
	chunks1 := ti.count - ti.count/2
	prevOff, err := ti.checkOffsets(ti.offsets1, 0, 0)
	if err != nil {
		return err
	}
	if _, err = ti.checkOffsets(ti.offsets2[:uint64(ti.count/2)*offsetSize], chunks1, prevOff); err != nil {
		return err
	}

	return nil
}

// checkOffsets walks the packed uint64 offsets in |b|, which start at ordinal
// |ordBase| and follow the offset |prev|, and returns the last one.
func (ti onHeapTableIndex) checkOffsets(b []byte, ordBase uint32, prev uint64) (uint64, error) {
	for off := int64(0); off < int64(len(b)); off += offsetSize {
		cur := binary.BigEndian.Uint64(b[off:])
		// Subtraction rather than |cur <= prev+checksumSize|, which wraps
		// for a |prev| near the top of the range.
		if cur <= prev || cur-prev <= checksumSize {
			return 0, fmt.Errorf("%w: chunk record %d of %d spans offsets [%d, %d), too small to hold a chunk and a crc32",
				ErrCorruptTableIndex, ordBase+uint32(off/offsetSize), ti.count, prev, cur)
		}
		prev = cur
	}
	return prev, nil
}

// checkTableFileSize cross-checks the byte ranges the index entries point to
// against the actual size of the file the index came out of. Callers which do
// not know the true size of the file in storage can pass 0.
func (ti onHeapTableIndex) checkTableFileSize(actual uint64) error {
	if actual == 0 {
		return nil
	}
	if sz := ti.tableFileSize(); sz != actual {
		return fmt.Errorf("%w: index describes a %d byte table file, but the file is %d bytes",
			ErrCorruptTableIndex, sz, actual)
	}
	return nil
}

// deepValidate runs sanity checks on the index data. These are more expensive
// than what we do in |validate| and are less related to read-path
// preconditions. They have more to do with catching possible corruption and
// with defense in depth. We only run them when an Open asks for them with
// [openOpts.deepValidate].
//
// |name| is the name the table file is being opened under.
func (ti onHeapTableIndex) deepValidate(name hash.Hash) error {
	if err := ti.checkOrdinalsDistinct(); err != nil {
		return err
	}
	return ti.verifyName(name)
}

// checkOrdinalsDistinct checks that the ordinals in the prefix tuples are a
// permutation of [0, chunkCount) rather than merely in range.
func (ti onHeapTableIndex) checkOrdinalsDistinct() error {
	seen := make([]uint64, (uint64(ti.count)+63)/64)
	for i, off := uint32(0), int64(0); i < ti.count; i, off = i+1, off+prefixTupleSize {
		ord := binary.BigEndian.Uint32(ti.prefixTuples[off+hash.PrefixLen:])
		if seen[ord/64]&(1<<(ord%64)) != 0 {
			return fmt.Errorf("%w: prefix tuple %d of %d repeats ordinal %d",
				ErrCorruptTableIndex, i, ti.count, ord)
		}
		seen[ord/64] |= 1 << (ord % 64)
	}
	return nil
}

// verifyName checks |name| against the name the index's suffixes block hashes
// to. A table file is named for the sha512 of its suffixes, so this is a strong
// checksum on the suffixes block in the index.
func (ti onHeapTableIndex) verifyName(name hash.Hash) error {
	if actual := nameFromSuffixes(ti.suffixes); actual != name {
		return fmt.Errorf("%w: suffixes of %s hash to %s", ErrCorruptTableIndex, name.String(), actual.String())
	}
	return nil
}

func (ti onHeapTableIndex) entrySuffixMatches(idx uint32, h *hash.Hash) (bool, error) {
	ord := ti.ordinalAt(idx)
	o := uint64(ord) * hash.SuffixLen
	b := ti.suffixes[o : o+hash.SuffixLen]
	return bytes.Equal(h[hash.PrefixLen:], b), nil
}

func (ti onHeapTableIndex) indexEntry(idx uint32, a *hash.Hash) (entry indexEntry, err error) {
	prefix, ord := ti.tupleAt(idx)

	if a != nil {
		binary.BigEndian.PutUint64(a[:], prefix)

		o := hash.SuffixLen * uint64(ord)
		b := ti.suffixes[o : o+hash.SuffixLen]
		copy(a[hash.PrefixLen:], b)
	}

	return ti.getIndexEntry(ord), nil
}

func (ti onHeapTableIndex) getIndexEntry(ord uint32) indexEntry {
	return ti.recordAt(ord)
}

// recordAt is getIndexEntry without the allocation to return an interface.
func (ti onHeapTableIndex) recordAt(ord uint32) indexResult {
	var prevOff uint64
	if ord == 0 {
		prevOff = 0
	} else {
		prevOff = ti.offsetAt(ord - 1)
	}
	ordOff := ti.offsetAt(ord)
	length := uint32(ordOff - prevOff)
	return indexResult{
		offset: prevOff,
		length: length,
	}
}

func (ti onHeapTableIndex) lookup(h *hash.Hash) (indexEntry, bool, error) {
	ord, err := ti.lookupOrdinal(h)
	if err != nil {
		return indexResult{}, false, err
	}
	if ord == ti.count {
		return indexResult{}, false, nil
	}
	return ti.getIndexEntry(ord), true, nil
}

// lookupOrdinal returns the ordinal of |h| if present. Returns |ti.count|
// if absent.
func (ti onHeapTableIndex) lookupOrdinal(h *hash.Hash) (uint32, error) {
	prefix := h.Prefix()

	for idx := ti.findPrefix(prefix); idx < ti.count && ti.prefixAt(idx) == prefix; idx++ {
		m, err := ti.entrySuffixMatches(idx, h)
		if err != nil {
			return ti.count, err
		}
		if m {
			return ti.ordinalAt(idx), nil
		}
	}

	return ti.count, nil
}

func (ti onHeapTableIndex) hasMany(addrs []hasRecord, keeper keeperF) (bool, gcBehavior, error) {
	idx := uint32(0)
	remaining := false
	for i := range addrs {
		addr := &addrs[i]
		if addr.has {
			continue
		}

		idx = seekPrefix(ti.prefixTuples, ti.count, idx, addr.prefix)
		if idx >= ti.count {
			// Every prefix from here on is past the end of the table too.
			return true, gcBehavior_Continue, nil
		}

		_, ok, err := ti.matchAt(idx, addr.prefix, addr.a)
		if err != nil {
			return false, gcBehavior_Continue, err
		}
		if !ok {
			remaining = true
			continue
		}
		if keeper != nil && keeper(*addr.a) {
			return true, gcBehavior_Block, nil
		}
		addr.has = true
	}
	return remaining, gcBehavior_Continue, nil
}

func (ti onHeapTableIndex) findOffsets(reqs []getRecord, keeper keeperF) (ors offsetRecSlice, remaining bool, gcb gcBehavior, err error) {
	// |ors| is not sized up front. Every table in the store is asked for
	// everything still missing, and most of them have little or none of it.
	idx := uint32(0)
	for i := range reqs {
		req := &reqs[i]
		if req.found {
			continue
		}

		idx = seekPrefix(ti.prefixTuples, ti.count, idx, req.prefix)
		if idx >= ti.count {
			// Every prefix from here on is past the end of the table too.
			remaining = true
			break
		}

		at, ok, err := ti.matchAt(idx, req.prefix, req.a)
		if err != nil {
			return nil, false, gcBehavior_Continue, err
		}
		if !ok {
			remaining = true
			continue
		}
		if keeper != nil && keeper(*req.a) {
			return nil, false, gcBehavior_Block, nil
		}
		rec := ti.recordAt(ti.ordinalAt(at))
		ors = append(ors, offsetRec{req.a, rec.offset, rec.length})
	}

	// The caller retries with |reqs| after gcBehavior_Block, so no record is
	// marked found until every match has passed |keeper|. |ors| has the matches
	// in the order they come in |reqs|, which is enough to tell which they were.
	for i, matched := 0, 0; matched < len(ors); i++ {
		if !reqs[i].found && reqs[i].a == ors[matched].a {
			reqs[i].found = true
			matched++
		}
	}
	return ors, remaining, gcBehavior_Continue, nil
}

// matchAt looks for |h| in the run of entries starting at |idx| which have the
// prefix |prefix|, and returns the position of the first which matches.
func (ti onHeapTableIndex) matchAt(idx uint32, prefix uint64, h *hash.Hash) (uint32, bool, error) {
	for ; idx < ti.count && ti.prefixAt(idx) == prefix; idx++ {
		m, err := ti.entrySuffixMatches(idx, h)
		if err != nil {
			return 0, false, err
		}
		if m {
			return idx, true, nil
		}
	}
	return 0, false, nil
}

// seekPrefix returns the first position at or after |from| in the |count| packed
// |tuples| whose prefix is >= |prefix|, or |count| if there is none.
//
// It doubles its stride from |from| until it passes |prefix| and then binary
// searches the last stride. For a sorted batch of lookups, that makes the cost of
// each depend on how far it is from the previous one, not on the size of the table.
func seekPrefix(tuples []byte, count, from uint32, prefix uint64) uint32 {
	prefixAt := func(idx uint64) uint64 {
		return binary.BigEndian.Uint64(tuples[idx*prefixTupleSize:])
	}

	if from >= count || prefixAt(uint64(from)) >= prefix {
		return from
	}

	// Throughout, prefixAt(lo) < prefix, and either hi == count or
	// prefixAt(hi) >= prefix. These are uint64 so that the stride cannot wrap.
	lo, hi := uint64(from), uint64(count)
	for stride := uint64(1); lo+stride < hi; stride *= 2 {
		if prefixAt(lo+stride) >= prefix {
			hi = lo + stride
			break
		}
		lo += stride
	}
	for lo+1 < hi {
		mid := lo + (hi-lo)/2
		if prefixAt(mid) < prefix {
			lo = mid
		} else {
			hi = mid
		}
	}
	return uint32(hi)
}

// findPrefix returns the first position in |tr.prefixes| whose value == |prefix|.
// Returns |tr.chunkCount| if absent
func (ti onHeapTableIndex) findPrefix(prefix uint64) (idx uint32) {
	// NOTE: The golang impl of sort.Search is basically inlined here. This method can be called in
	// an extremely tight loop and inlining the code was a significant perf improvement.
	idx, j := 0, ti.count
	for idx < j {
		h := idx + (j-idx)/2 // avoid overflow when computing h
		// i ≤ h < j
		o := prefixTupleSize * int64(h)
		tmp := binary.BigEndian.Uint64(ti.prefixTuples[o : o+hash.PrefixLen])
		if tmp < prefix {
			idx = h + 1 // preserves f(i-1) == false
		} else {
			j = h // preserves f(j) == true
		}
	}
	return
}

func (ti onHeapTableIndex) tupleAt(idx uint32) (prefix uint64, ord uint32) {
	off := prefixTupleSize * int64(idx)
	b := ti.prefixTuples[off : off+prefixTupleSize]

	prefix = binary.BigEndian.Uint64(b[:])
	ord = binary.BigEndian.Uint32(b[hash.PrefixLen:])
	return prefix, ord
}

func (ti onHeapTableIndex) prefixAt(idx uint32) uint64 {
	off := prefixTupleSize * int64(idx)
	b := ti.prefixTuples[off : off+hash.PrefixLen]
	return binary.BigEndian.Uint64(b)
}

func (ti onHeapTableIndex) ordinalAt(idx uint32) uint32 {
	off := prefixTupleSize*int64(idx) + hash.PrefixLen
	b := ti.prefixTuples[off : off+ordinalSize]
	return binary.BigEndian.Uint32(b)
}

// the first n - n/2 offsets are stored in offsetsB1 and the rest in offsetsB2
func (ti onHeapTableIndex) offsetAt(ord uint32) uint64 {
	chunks1 := ti.count - ti.count/2
	var b []byte
	if ord < chunks1 {
		off := offsetSize * int64(ord)
		b = ti.offsets1[off : off+offsetSize]
	} else {
		off := offsetSize * int64(ord-chunks1)
		b = ti.offsets2[off : off+offsetSize]
	}
	return binary.BigEndian.Uint64(b)
}

func (ti onHeapTableIndex) ordinals(ctx context.Context) ([]uint32, func(), error) {
	o, err := ti.q.AcquireQuotaUint32Slice(ctx, int(ti.count))
	if err != nil {
		return nil, nil, err
	}
	for i, off := uint32(0), uint64(0); i < ti.count; i, off = i+1, off+prefixTupleSize {
		b := ti.prefixTuples[off+hash.PrefixLen : off+prefixTupleSize]
		o[i] = binary.BigEndian.Uint32(b)
	}
	acquired := len(o) * uint32Size
	return o, func() {
		ti.q.ReleaseQuotaBytes(acquired)
	}, nil
}

func (ti onHeapTableIndex) prefixes(ctx context.Context) ([]uint64, func(), error) {
	p, err := ti.q.AcquireQuotaUint64Slice(ctx, int(ti.count))
	if err != nil {
		return nil, nil, err
	}
	for i, off := uint32(0), uint64(0); i < ti.count; i, off = i+1, off+prefixTupleSize {
		b := ti.prefixTuples[off : off+hash.PrefixLen]
		p[i] = binary.BigEndian.Uint64(b)
	}
	acquired := len(p) * uint64Size
	return p, func() {
		ti.q.ReleaseQuotaBytes(acquired)
	}, nil
}

func (ti onHeapTableIndex) hashAt(idx uint32) hash.Hash {
	// Get tuple
	off := prefixTupleSize * int64(idx)
	tuple := ti.prefixTuples[off : off+prefixTupleSize]

	// Get prefix, ordinal, and suffix
	prefix := tuple[:hash.PrefixLen]
	ord := binary.BigEndian.Uint32(tuple[hash.PrefixLen:])
	suffixOffset := uint64(ord) * hash.SuffixLen
	suffix := ti.suffixes[suffixOffset : suffixOffset+hash.SuffixLen]

	// Combine prefix and suffix to get hash
	buf := [hash.ByteLen]byte{}
	copy(buf[:hash.PrefixLen], prefix)
	copy(buf[hash.PrefixLen:], suffix)

	return buf
}

// prefixIdxLBound returns the first position in |tr.prefixes| whose value is <= |prefix|.
// will return index less than where prefix would be if prefix is not found.
func (ti onHeapTableIndex) prefixIdxLBound(prefix uint64) uint32 {
	l, r := uint32(0), ti.count
	for l < r {
		m := l + (r-l)/2 // find middle, rounding down
		if ti.prefixAt(m) < prefix {
			l = m + 1
		} else {
			r = m
		}
	}

	return l
}

// prefixIdxUBound returns the last position in |ti.prefixTuples| whose prefix is
// <= |prefix|, or 0 if there is none. If no prefix is greater, it returns the
// number of chunks instead.
func (ti onHeapTableIndex) prefixIdxUBound(prefix uint64) (idx uint32) {
	return prefixUBound(ti.count, ti.prefixAt, prefix)
}

// prefixUBound is prefixIdxUBound for the |count| prefixes which |prefixAt| returns.
func prefixUBound(count uint32, prefixAt func(uint32) uint64, prefix uint64) uint32 {
	l, r := uint32(0), count
	for l < r {
		// Find the middle, rounding up. r-l+1 would overflow for the largest count.
		m := l + (r-l)/2 + (r-l)%2
		if m >= count { // prevent index out of bounds
			return r
		}
		pre := prefixAt(m)
		if pre <= prefix {
			l = m
		} else {
			r = m - 1
		}
	}

	return l
}

func (ti onHeapTableIndex) padStringAndDecode(s string, p string) uint64 {
	if len(p) != 1 {
		panic("pad string must be of length 1") // This is a programmer error that should never get out of PR.
	}

	for len(s) < hash.StringLen {
		if p == "0" {
			s = s + p // Pad on the right side.
		} else {
			s = p + s // pad on the left side.
		}
	}

	// Decode
	h := hash.Parse(s)
	return binary.BigEndian.Uint64(h[:])
}

func (ti onHeapTableIndex) chunkCount() uint32 {
	return ti.count
}

// tableFileSize returns the size of the table file that this index references.
// This assumes that the index follows immediately after the last chunk in the
// file and that the last chunk in the file is in the index.
func (ti onHeapTableIndex) tableFileSize() (sz uint64) {
	sz = footerSize
	if ti.count > 0 {
		last := ti.getIndexEntry(ti.count - 1)
		sz += last.Offset()
		sz += uint64(last.Length())
		sz += indexSize(ti.count)
	}
	return
}

func (ti onHeapTableIndex) totalUncompressedData() uint64 {
	return ti.uncompressedSz
}

func (ti onHeapTableIndex) Close() error {
	cnt := atomic.AddInt32(ti.refCnt, -1)
	if cnt < 0 {
		panic("Close() called and reduced ref count to < 0.")
	} else if cnt > 0 {
		return nil
	}

	runtime.SetFinalizer(ti.refCnt, nil)
	// All but |offsets1| are parts of the index buffer, so an int can hold their
	// total. |offsets1| can be an allocation of its own, and together they may be
	// too large for that on 32-bit platforms.
	ti.q.ReleaseQuotaBytes(len(ti.prefixTuples) + len(ti.offsets2) + len(ti.suffixes) + len(ti.footer))
	ti.q.ReleaseQuotaBytes(len(ti.offsets1))
	return nil
}

func (ti onHeapTableIndex) clone() (tableIndex, error) {
	cnt := atomic.AddInt32(ti.refCnt, 1)
	if cnt == 1 {
		panic("Clone() called after last Close(). This index is no longer valid.")
	}
	return ti, nil
}

func (ti onHeapTableIndex) ResolveShortHash(short []byte) ([]string, error) {
	// Convert to string
	shortHash := string(short)

	// Calculate length
	sLen := len(shortHash)

	// Find lower and upper bounds of prefix indexes to check
	var pIdxL, pIdxU uint32
	if sLen >= 13 {
		// Convert short string to prefix
		sPrefix := ti.padStringAndDecode(shortHash, "0")

		// Binary Search for prefix
		pIdxL = ti.findPrefix(sPrefix)

		// Prefix doesn't exist
		if pIdxL == ti.count {
			return []string{}, errors.New("can't find prefix")
		}

		// Find last equal
		pIdxU = pIdxL + 1
		for sPrefix == ti.prefixAt(pIdxU) {
			pIdxU++
		}
	} else {
		// Convert short string to lower and upper bounds
		sPrefixL := ti.padStringAndDecode(shortHash, "0")
		sPrefixU := ti.padStringAndDecode(shortHash, "v")

		// Binary search for lower and upper bounds
		pIdxL = ti.prefixIdxLBound(sPrefixL)
		pIdxU = ti.prefixIdxUBound(sPrefixU)
	}

	// Go through all equal prefixes
	var res []string
	for i := pIdxL; i < pIdxU; i++ {
		// Get full hash at index
		h := ti.hashAt(i)

		// Convert to string representation
		hashStr := h.String()

		// If it matches append to result
		if hashStr[:sLen] == shortHash {
			res = append(res, hashStr)
		}
	}

	return res, nil
}
