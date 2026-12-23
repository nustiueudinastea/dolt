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
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"runtime/trace"
	"sort"

	"golang.org/x/sync/errgroup"

	dherrors "github.com/nustiueudinastea/dolt/go/libraries/utils/errors"
	"github.com/nustiueudinastea/dolt/go/store/chunks"
	"github.com/nustiueudinastea/dolt/go/store/hash"
)

// journalChunkSource is a chunkSource that reads chunks
// from a ChunkJournal. Unlike other NBS chunkSources,
// it is not immutable and its set of chunks grows as
// more commits are made to the ChunkJournal.
type journalChunkSource struct {
	journal *journalWriter
}

var _ chunkSource = journalChunkSource{}

func (s journalChunkSource) has(h hash.Hash, keeper keeperF) (bool, gcBehavior, error) {
	res := s.journal.hasAddr(h)
	if res && keeper != nil && keeper(h) {
		return false, gcBehavior_Block, nil
	}
	return res, gcBehavior_Continue, nil
}

func (s journalChunkSource) hasManyCommitted(addrs []hasRecord) bool {
	missing := false
	for i := range addrs {
		if addrs[i].has {
			continue
		}
		if s.journal.hasCommittedAddr(*addrs[i].a) {
			addrs[i].has = true
		} else {
			missing = true
		}
	}
	return missing
}

func (s journalChunkSource) hasMany(addrs []hasRecord, keeper keeperF) (bool, gcBehavior, error) {
	missing := false
	for i := range addrs {
		h := *addrs[i].a
		ok := s.journal.hasAddr(h)
		if ok {
			if keeper != nil && keeper(h) {
				return true, gcBehavior_Block, nil
			}
			addrs[i].has = true
		} else {
			missing = true
		}
	}
	return missing, gcBehavior_Continue, nil
}

func (s journalChunkSource) getCompressed(ctx context.Context, h hash.Hash, _ *Stats) (CompressedChunk, error) {
	defer trace.StartRegion(ctx, "journalChunkSource.getCompressed").End()
	return s.journal.getCompressedChunk(h)
}

func (s journalChunkSource) get(ctx context.Context, h hash.Hash, keeper keeperF, _ *Stats) ([]byte, gcBehavior, error) {
	defer trace.StartRegion(ctx, "journalChunkSource.get").End()

	cc, err := s.journal.getCompressedChunk(h)
	if err != nil {
		return nil, gcBehavior_Continue, err
	} else if cc.IsEmpty() {
		return nil, gcBehavior_Continue, nil
	}
	if keeper != nil && keeper(h) {
		return nil, gcBehavior_Block, nil
	}
	ch, err := cc.ToChunk()
	if err != nil {
		return nil, gcBehavior_Continue, err
	}
	return ch.Data(), gcBehavior_Continue, nil
}

type journalRecord struct {
	// r is the journal range for this chunk
	r Range
	// idx is the array offset into the shared |reqs|
	idx int
}

func (s journalChunkSource) getMany(ctx context.Context, eg *errgroup.Group, reqs []getRecord, found func(context.Context, *chunks.Chunk), keeper keeperF, stats *Stats) (bool, gcBehavior, error) {
	return s.getManyCompressedWithErr(ctx, eg, reqs, func(ctx context.Context, cc ToChunker) error {
		ch, err := cc.ToChunk()
		if err != nil {
			return err
		}
		chWHash := chunks.NewChunkWithHash(cc.Hash(), ch.Data())
		found(ctx, &chWHash)
		return nil
	}, keeper, stats)
}

const (
	journalGetManyBatchCount = 16
	journalGetManyBatchBytes = 4 << 20
)

// getManyCompressed implements chunkReader. Under the journal read lock we (1)
// resolve read ranges and keeper dependencies before marking any request found,
// partitioning chunks into the immutable flushed committed prefix versus the
// buffered or uncommitted tail, and (2) pin s.journal.readers so Close waits
// for all dispatched reads and callbacks. Flushed committed chunks are read
// concurrently by |eg| workers via File.ReadAt without holding s.journal.lock;
// buffered or uncommitted tail chunks are read in bounded batches under short
// RLock windows with range revalidation.
func (s journalChunkSource) getManyCompressed(ctx context.Context, eg *errgroup.Group, reqs []getRecord, found func(context.Context, ToChunker), keeper keeperF, stats *Stats) (bool, gcBehavior, error) {
	return s.getManyCompressedWithErr(ctx, eg, reqs, func(ctx context.Context, cc ToChunker) error {
		found(ctx, cc)
		return nil
	}, keeper, stats)
}

func (s journalChunkSource) getManyCompressedWithErr(ctx context.Context, eg *errgroup.Group, reqs []getRecord, found func(context.Context, ToChunker) error, keeper keeperF, stats *Stats) (bool, gcBehavior, error) {
	defer trace.StartRegion(ctx, "journalChunkSource.getManyCompressed").End()

	var remaining bool
	var flushedReqs []journalRecord
	var tailReqs []journalRecord
	var f *os.File
	// Scope the index+keeper scan under a deferred RUnlock so a recovered
	// keeper panic never strands s.journal.lock.
	pinned, gcb, err := func() (bool, gcBehavior, error) {
		s.journal.lock.RLock()
		defer s.journal.lock.RUnlock()
		if s.journal.journal == nil || s.journal.closing {
			return false, gcBehavior_Continue, errJournalWriterClosed
		}
		f = s.journal.journal.f
		flushedCommitted := min(s.journal.off, s.journal.committedOff)
		for i, r := range reqs {
			if r.found {
				continue
			}
			h := *r.a
			if rang, ok := s.journal.ranges.getCommitted(h); ok {
				if keeper != nil && keeper(h) {
					return false, gcBehavior_Block, nil
				}
				if int64(rang.Offset)+int64(rang.Length) <= flushedCommitted {
					flushedReqs = append(flushedReqs, journalRecord{r: rang, idx: i})
				} else {
					tailReqs = append(tailReqs, journalRecord{r: rang, idx: i})
				}
				continue
			}
			if rang, ok := s.journal.ranges.uncommitted[h]; ok {
				if keeper != nil && keeper(h) {
					return false, gcBehavior_Block, nil
				}
				tailReqs = append(tailReqs, journalRecord{r: rang, idx: i})
				continue
			}
			remaining = true
		}
		for _, rec := range flushedReqs {
			reqs[rec.idx].found = true
		}
		for _, rec := range tailReqs {
			reqs[rec.idx].found = true
		}
		if len(flushedReqs)+len(tailReqs) > 0 {
			s.journal.readers.Add(1)
			return true, gcBehavior_Continue, nil
		}
		return false, gcBehavior_Continue, nil
	}()
	if err != nil {
		return remaining, gcBehavior_Continue, err
	}
	if gcb == gcBehavior_Block {
		return true, gcBehavior_Block, nil
	}
	if !pinned {
		return remaining, gcBehavior_Continue, nil
	}
	defer s.journal.readers.Done()

	// Dispatch immutable flushed committed chunks directly to workers without
	// holding s.journal.lock, keeping journal writes unblocked on disk I/O.
	sort.Slice(flushedReqs, func(i, j int) bool {
		return flushedReqs[i].r.Offset < flushedReqs[j].r.Offset
	})
	for _, rec := range flushedReqs {
		if ctx.Err() != nil {
			return remaining, gcBehavior_Continue, ctx.Err()
		}
		rng := rec.r
		h := *reqs[rec.idx].a
		s.journal.readers.Add(1)
		eg.Go(func() error {
			defer s.journal.readers.Done()
			if ctx.Err() != nil {
				return ctx.Err()
			}
			cc, err := readCompressedChunkAt(f, rng, h)
			if err != nil {
				return err
			}
			if cc.IsEmpty() {
				return errors.New("chunk in journal index was empty.")
			}
			return found(ctx, cc)
		})
	}

	// Sort and read buffered or uncommitted tail chunks in bounded batches under
	// s.journal.lock so callbacks never hold the lock and discarded spills are
	// cleanly revalidated.
	sort.Slice(tailReqs, func(i, j int) bool {
		return tailReqs[i].r.Offset < tailReqs[j].r.Offset
	})
	for start := 0; start < len(tailReqs); {
		if ctx.Err() != nil {
			return remaining, gcBehavior_Continue, ctx.Err()
		}
		end := start
		var batchBytes uint64
		for end < len(tailReqs) && end-start < journalGetManyBatchCount {
			sz := uint64(tailReqs[end].r.Length)
			if end > start && batchBytes+sz > journalGetManyBatchBytes {
				break
			}
			batchBytes += sz
			end++
		}

		batchChunks, readErr := func() ([]CompressedChunk, error) {
			s.journal.lock.RLock()
			defer s.journal.lock.RUnlock()
			chunksOut := make([]CompressedChunk, 0, end-start)
			for i := start; i < end; i++ {
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				rec := tailReqs[i]
				a := reqs[rec.idx].a
				rang, ok := s.journal.ranges.get(*a)
				if !ok {
					// An uncommitted spill was discarded after the initial scan.
					// Clear found and mark remaining so a durable table source
					// containing the same chunk can still satisfy it.
					reqs[rec.idx].found = false
					remaining = true
					if s.journal._testOnBatchRevalidationMiss != nil {
						s.journal._testOnBatchRevalidationMiss(*a)
					}
					continue
				}
				cc, err := s.journal.getCompressedChunkAtRange(rang, *a)
				if err != nil {
					return nil, err
				}
				if cc.IsEmpty() {
					return nil, errors.New("chunk in journal index was empty.")
				}
				chunksOut = append(chunksOut, cc)
			}
			if len(chunksOut) > 0 {
				s.journal.readers.Add(len(chunksOut))
			}
			return chunksOut, nil
		}()
		if readErr != nil {
			return remaining, gcBehavior_Continue, readErr
		}

		for i := range batchChunks {
			cc := batchChunks[i]
			eg.Go(func() error {
				defer s.journal.readers.Done()
				if ctx.Err() != nil {
					return ctx.Err()
				}
				return found(ctx, cc)
			})
		}
		start = end
	}
	return remaining, gcBehavior_Continue, nil
}

// count64 implements wideCounter.
func (s journalChunkSource) count64() uint64 {
	return s.journal.recordCount64()
}

// count implements chunkReader, which has no way to report a larger count than
// math.MaxUint32. Use sourceCount64 for anything that matters.
func (s journalChunkSource) count() uint32 {
	return uint32(min(s.count64(), math.MaxUint32))
}

func (s journalChunkSource) uncompressedLen() (uint64, error) {
	return s.journal.uncompressedSize()
}

func (s journalChunkSource) hash() hash.Hash {
	return journalAddr
}

func (s journalChunkSource) suffix() string {
	return ""
}

// reader implements chunkSource, exporting only the committed journal prefix
// so clones never publish uncommitted spills or race with tail truncation.
func (s journalChunkSource) reader(ctx context.Context, behavior dherrors.FatalBehavior) (io.ReadCloser, uint64, error) {
	rdr, sz, err := s.journal.committedSnapshot(ctx, behavior)
	return rdr, uint64(sz), err
}

func (s journalChunkSource) getRecordRanges(ctx context.Context, behavior dherrors.FatalBehavior, requests []getRecord, keeper keeperF) (map[hash.Hash]Range, gcBehavior, error) {
	ranges := make(map[hash.Hash]Range, len(requests))
	matched := make([]int, 0, len(requests))
	for i, req := range requests {
		if req.found {
			continue
		}
		h := *req.a
		rng, ok, err := s.journal.getRange(ctx, behavior, h)
		if err != nil {
			return nil, gcBehavior_Continue, err
		} else if !ok {
			continue
		}
		if keeper != nil && keeper(h) {
			return nil, gcBehavior_Block, nil
		}
		matched = append(matched, i)
		ranges[h] = rng
	}
	// The caller retries with |requests| after gcBehavior_Block, so no record
	// is marked found until every match has passed |keeper|.
	for _, i := range matched {
		requests[i].found = true
	}
	return ranges, gcBehavior_Continue, nil
}

// size implements chunkSource.
// size returns the total size of the chunkSource: chunks, index, and footer
func (s journalChunkSource) currentSize() uint64 {
	return uint64(s.journal.currentSize())
}

// index implements chunkSource.
func (s journalChunkSource) index() (tableIndex, error) {
	return nil, fmt.Errorf("journalChunkSource cannot be conjoined")
}

func (s journalChunkSource) clone() (chunkSource, error) {
	return s, nil
}

func (s journalChunkSource) close() error {
	// |s.journal| closed via ChunkJournal
	return nil
}

func (s journalChunkSource) iterateAllChunks(ctx context.Context, cb func(chunks.Chunk), stats *Stats) error {
	snap, err := s.streamSnapshot(ctx)
	if err != nil {
		return err
	}
	defer snap.close()
	return snap.iterateAllChunks(ctx, cb, stats)
}

func (s journalChunkSource) tolerantIterateAllChunks(ctx context.Context, cb func(chunks.Chunk), errCb func(error), stats *Stats) {
	snap, err := s.tolerantSnapshot(ctx)
	if err != nil {
		errCb(err)
		return
	}
	defer snap.close()
	snap.tolerantIterateAllChunks(ctx, cb, errCb, stats)
}

// journalStreamSnapshot is a journalChunkSource whose iterateAllChunks returns
// what was committed when streamSnapshot was called. It does so from a file of
// its own, with NO journal lock held across cb(chunk) (which may acquire nbs.mu
// during table import validation, avoiding lock-order deadlock with concurrent
// commits), and works whether or not the journal writer is still open. It can
// only be iterated over once, and has to be closed.
type journalStreamSnapshot struct {
	journalChunkSource
	rdr io.ReadCloser
	sz  int64
}

func (s journalChunkSource) streamSnapshot(ctx context.Context) (chunkSource, error) {
	rdr, sz, err := s.journal.committedSnapshot(ctx, dherrors.FatalBehaviorError)
	if err != nil {
		return nil, err
	}
	return journalStreamSnapshot{s, rdr, sz}, nil
}

func (s journalStreamSnapshot) close() error {
	return s.rdr.Close()
}

func (s journalStreamSnapshot) iterateAllChunks(ctx context.Context, cb func(chunks.Chunk), _ *Stats) error {
	seen := make(map[hash.Hash]struct{})
	_, endOff, recovered, err := processJournalRecordsReader(ctx, s.rdr, 0, func(_ int64, r journalRec) error {
		if r.kind != chunkJournalRecKind {
			return nil
		}
		if _, dup := seen[r.address]; dup {
			return nil
		}
		seen[r.address] = struct{}{}
		cchk, cerr := NewCompressedChunk(r.address, r.payload)
		if cerr != nil {
			return cerr
		}
		chunk, cerr := cchk.ToChunk()
		if cerr != nil {
			return cerr
		}
		cb(chunk)
		return nil
	}, nil)
	if err != nil && err != io.EOF {
		return err
	}
	if recovered || endOff != s.sz {
		return fmt.Errorf("incomplete chunk journal scan: read %d of %d committed bytes (recovered=%v)", endOff, s.sz, recovered)
	}
	return nil
}

// journalRangesSnapshot is to tolerantIterateAllChunks what journalStreamSnapshot
// is to iterateAllChunks.
type journalRangesSnapshot struct {
	journalChunkSource
	f      *os.File
	novel  map[hash.Hash]Range
	cached map[addr16]Range
}

// unreadableJournal is iterated over in place of a journal without a snapshot.
type unreadableJournal struct {
	journalChunkSource
	err error
}

func (s unreadableJournal) tolerantIterateAllChunks(_ context.Context, _ func(chunks.Chunk), errCb func(error), _ *Stats) {
	errCb(s.err)
}

// tolerantSnapshot never fails. If there cannot be a snapshot, that is reported by
// tolerantIterateAllChunks, like anything else which that cannot read.
func (s journalChunkSource) tolerantSnapshot(context.Context) (chunkSource, error) {
	f, novel, cached, err := s.journal.committedRangesSnapshot(dherrors.FatalBehaviorError)
	if err != nil {
		return unreadableJournal{s, err}, nil
	}
	return journalRangesSnapshot{s, f, novel, cached}, nil
}

func (s journalRangesSnapshot) close() error {
	return s.f.Close()
}

func (s journalRangesSnapshot) tolerantIterateAllChunks(ctx context.Context, cb func(chunks.Chunk), errCb func(error), _ *Stats) {
	f := s.f
	for h, r := range s.novel {
		if ctx.Err() != nil {
			return
		}
		cchk, err := readCompressedChunkAt(f, r, h)
		if err != nil {
			errCb(fmt.Errorf("chunk %s: %w", h.String(), err))
			continue
		}
		chunk, err := cchk.ToChunk()
		if err != nil {
			errCb(fmt.Errorf("chunk %s: decompress error: %w", h.String(), err))
			continue
		}
		cb(chunk)
	}

	for a16, r := range s.cached {
		if ctx.Err() != nil {
			return
		}
		var h hash.Hash
		copy(h[:], a16[:])
		cchk, err := readCompressedChunkAt(f, r, h)
		if err != nil {
			errCb(fmt.Errorf("chunk %s: %w", h.String(), err))
			continue
		}
		chunk, err := cchk.ToChunk()
		if err != nil {
			errCb(fmt.Errorf("chunk %s: decompress error: %w", h.String(), err))
			continue
		}
		cb(chunk)
	}
}

func equalSpecs(left, right []tableSpec) bool {
	if len(left) != len(right) {
		return false
	}
	l := make(map[hash.Hash]struct{}, len(left))
	for _, s := range left {
		l[s.name] = struct{}{}
	}
	for _, s := range right {
		if _, ok := l[s.name]; !ok {
			return false
		}
	}
	return true
}
