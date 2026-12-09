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

// getManyCompressed implements chunkReader. Here we (1) synchronously check
// the journal index for read ranges and keeper dependencies before marking
// any request found, (2) sort lookups for locality, and (3) read owned chunk
// buffers in bounded batches under the journal read lock, releasing the lock
// before dispatching callbacks through |eg|.
func (s journalChunkSource) getManyCompressed(ctx context.Context, eg *errgroup.Group, reqs []getRecord, found func(context.Context, ToChunker), keeper keeperF, stats *Stats) (bool, gcBehavior, error) {
	return s.getManyCompressedWithErr(ctx, eg, reqs, func(ctx context.Context, cc ToChunker) error {
		found(ctx, cc)
		return nil
	}, keeper, stats)
}

func (s journalChunkSource) getManyCompressedWithErr(ctx context.Context, eg *errgroup.Group, reqs []getRecord, found func(context.Context, ToChunker) error, keeper keeperF, stats *Stats) (bool, gcBehavior, error) {
	defer trace.StartRegion(ctx, "journalChunkSource.getManyCompressed").End()

	var remaining bool
	var jReqs []journalRecord
	// Scope the index+keeper scan under a deferred RUnlock so a recovered
	// keeper panic never strands s.journal.lock.
	gcb := func() gcBehavior {
		s.journal.lock.RLock()
		defer s.journal.lock.RUnlock()
		for i, r := range reqs {
			if r.found {
				continue
			}
			h := *r.a
			rang, ok := s.journal.ranges.get(h)
			if !ok {
				remaining = true
				continue
			}
			if keeper != nil && keeper(h) {
				return gcBehavior_Block
			}
			jReqs = append(jReqs, journalRecord{r: rang, idx: i})
		}
		for _, rec := range jReqs {
			reqs[rec.idx].found = true
		}
		return gcBehavior_Continue
	}()
	if gcb == gcBehavior_Block {
		return true, gcBehavior_Block, nil
	}

	if len(jReqs) == 0 {
		return remaining, gcBehavior_Continue, nil
	}

	// sort chunks by journal locality
	sort.Slice(jReqs, func(i, j int) bool {
		return jReqs[i].r.Offset < jReqs[j].r.Offset
	})

	// Read owned chunk buffers in bounded batches under s.journal.lock so
	// callbacks never execute while holding the journal read lock and memory
	// stays bounded by the batch cap + eg worker limit.
	for start := 0; start < len(jReqs); {
		if ctx.Err() != nil {
			return remaining, gcBehavior_Continue, ctx.Err()
		}
		end := start
		var batchBytes uint64
		for end < len(jReqs) && end-start < journalGetManyBatchCount {
			sz := uint64(jReqs[end].r.Length)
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
				rec := jReqs[i]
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
			return chunksOut, nil
		}()
		if readErr != nil {
			return remaining, gcBehavior_Continue, readErr
		}

		for i := range batchChunks {
			cc := batchChunks[i]
			eg.Go(func() error {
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

func (s journalChunkSource) count() uint32 {
	return s.journal.recordCount()
}

func (s journalChunkSource) uncompressedLen() (uint64, error) {
	return s.journal.uncompressedSize(), nil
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
	for _, req := range requests {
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
		req.found = true // update |requests|
		ranges[h] = rng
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

func (s journalChunkSource) iterateAllChunks(ctx context.Context, cb func(chunks.Chunk), _ *Stats) error {
	// Stream committed records from an independently owned snapshot fd with NO
	// journal lock held across cb(chunk) (which may acquire nbs.mu during table
	// import validation, avoiding lock-order deadlock with concurrent commits
	// and preventing GC writer retirement from crashing active iteration).
	rdr, sz, err := s.journal.committedSnapshot(ctx, dherrors.FatalBehaviorError)
	if err != nil {
		return err
	}
	defer rdr.Close()

	seen := make(map[hash.Hash]struct{})
	_, endOff, recovered, err := processJournalRecordsReader(ctx, rdr, 0, func(_ int64, r journalRec) error {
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
	if recovered || endOff != sz {
		return fmt.Errorf("incomplete chunk journal scan: read %d of %d committed bytes (recovered=%v)", endOff, sz, recovered)
	}
	return nil
}

func (s journalChunkSource) tolerantIterateAllChunks(ctx context.Context, cb func(chunks.Chunk), errCb func(error), _ *Stats) {
	s.journal.lock.RLock()
	defer s.journal.lock.RUnlock()

	for h, r := range s.journal.ranges.novel {
		if ctx.Err() != nil {
			return
		}
		cchk, err := s.journal.getCompressedChunkAtRange(r, h)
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

	for a16, r := range s.journal.ranges.cached {
		if ctx.Err() != nil {
			return
		}
		var h hash.Hash
		copy(h[:], a16[:])
		cchk, err := s.journal.getCompressedChunkAtRange(r, h)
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
