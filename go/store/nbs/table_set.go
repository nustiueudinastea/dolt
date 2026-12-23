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
	"errors"
	"fmt"
	"iter"
	"maps"
	"math"
	"slices"
	"sort"
	"sync"
	"sync/atomic"

	lru "github.com/hashicorp/golang-lru/v2"
	"golang.org/x/sync/errgroup"

	dherrors "github.com/nustiueudinastea/dolt/go/libraries/utils/errors"
	"github.com/nustiueudinastea/dolt/go/store/chunks"
	"github.com/nustiueudinastea/dolt/go/store/hash"
)

// Returned when a chunk with a reference to a non-existence chunk is
// persisted into the ChunkStore. The sanity check is done when we
// flush the memtable, which means that a ChunkStore interaction which
// sees this error is not necessarily responsible for the dangling ref.
// Regardless, all pending writes in the memtable are thrown away when
// any chunk in the memtable has a dangling ref.
var ErrDanglingRef = errors.New("dangling ref")

const concurrentCompactions = 5

// maxConcurrentTableOpens bounds the opens issued at once by rebase and
// openForAdd, so that opening many table files, such as on a cold remote, does
// not burst one round of requests, or one process for git remotes, per file.
const maxConcurrentTableOpens = 64

func newTableSet(p tablePersister, q MemoryQuotaProvider) *tableSet {
	return &tableSet{p: p, q: q, rl: make(chan struct{}, concurrentCompactions), refs: newTableSetRefs()}
}

// tableSetRefs counts references to the sources of a tableSet and of the sets
// append and flatten derive from it, which share those sources. The owner of
// the set, usually nbs.tables, holds one reference and each unlocked read holds
// one.
type tableSetRefs struct {
	cnt atomic.Int32
	// Written by retire before it drops the owner's reference.
	closing *tableSet
	then    func(error)
	// Written before |done| is closed.
	err  error
	done chan struct{}
}

func newTableSetRefs() *tableSetRefs {
	r := &tableSetRefs{done: make(chan struct{})}
	r.cnt.Store(1)
	return r
}

// tableSet is an immutable set of persistable chunkSources.
type tableSet struct {
	novel, upstream chunkSourceSet
	p               tablePersister
	q               MemoryQuotaProvider
	rl              chan struct{}

	refs *tableSetRefs
}

func (ts *tableSet) has(h hash.Hash, keeper keeperF) (bool, gcBehavior, error) {
	f := func(css chunkSourceSet) (bool, gcBehavior, error) {
		for _, haver := range css {
			has, gcb, err := haver.has(h, keeper)
			if err != nil {
				return false, gcb, err
			}
			if gcb != gcBehavior_Continue {
				return false, gcb, nil
			}
			if has {
				return true, gcBehavior_Continue, nil
			}
		}
		return false, gcBehavior_Continue, nil
	}

	novelHas, gcb, err := f(ts.novel)
	if err != nil {
		return false, gcb, err
	}
	if gcb != gcBehavior_Continue {
		return false, gcb, nil
	}
	if novelHas {
		return true, gcBehavior_Continue, nil
	}

	return f(ts.upstream)
}

func (ts *tableSet) hasMany(addrs []hasRecord, keeper keeperF) (bool, gcBehavior, error) {
	f := func(css chunkSourceSet) (bool, gcBehavior, error) {
		for _, haver := range css {
			has, gcb, err := haver.hasMany(addrs, keeper)
			if err != nil {
				return false, gcb, err
			}
			if gcb != gcBehavior_Continue {
				return false, gcb, nil
			}
			if !has {
				return false, gcBehavior_Continue, nil
			}
		}
		return true, gcBehavior_Continue, nil
	}
	remaining, gcb, err := f(ts.novel)
	if err != nil {
		return false, gcb, err
	}
	if gcb != gcBehavior_Continue {
		return remaining, gcb, err
	}
	if !remaining {
		return false, gcBehavior_Continue, nil
	}

	return f(ts.upstream)
}

// upstreamHasMany checks ONLY committed upstream chunk sources (excluding
// uncommitted memtable/novel chunks, and for a live ChunkJournal excluding
// uncommitted spilled records).
func (ts *tableSet) upstreamHasMany(addrs []hasRecord, keeper keeperF) (bool, gcBehavior, error) {
	for _, haver := range ts.upstream {
		if jcs, ok := haver.(journalChunkSource); ok {
			if !jcs.hasManyCommitted(addrs) {
				return false, gcBehavior_Continue, nil
			}
			continue
		}
		remaining, gcb, err := haver.hasMany(addrs, keeper)
		if err != nil {
			return false, gcBehavior_Continue, err
		}
		if gcb != gcBehavior_Continue {
			return remaining, gcb, nil
		}
		if !remaining {
			return false, gcBehavior_Continue, nil
		}
	}
	return true, gcBehavior_Continue, nil
}

func (ts *tableSet) get(ctx context.Context, h hash.Hash, keeper keeperF, stats *Stats) ([]byte, gcBehavior, error) {
	if err := ctx.Err(); err != nil {
		return nil, gcBehavior_Continue, err
	}
	f := func(css chunkSourceSet) ([]byte, gcBehavior, error) {
		for _, haver := range css {
			data, gcb, err := haver.get(ctx, h, keeper, stats)
			if err != nil {
				return nil, gcb, err
			}
			if gcb != gcBehavior_Continue {
				return nil, gcb, nil
			}
			if data != nil {
				return data, gcBehavior_Continue, nil
			}
		}
		return nil, gcBehavior_Continue, nil
	}

	data, gcb, err := f(ts.novel)
	if err != nil {
		return nil, gcb, err
	}
	if gcb != gcBehavior_Continue {
		return nil, gcb, nil
	}
	if data != nil {
		return data, gcBehavior_Continue, nil
	}

	return f(ts.upstream)
}

func (ts *tableSet) getMany(ctx context.Context, eg *errgroup.Group, reqs []getRecord, found func(context.Context, *chunks.Chunk), keeper keeperF, stats *Stats) (bool, gcBehavior, error) {
	f := func(css chunkSourceSet) (bool, gcBehavior, error) {
		for _, haver := range css {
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

	remaining, gcb, err := f(ts.novel)
	if err != nil {
		return true, gcb, err
	}
	if gcb != gcBehavior_Continue {
		return true, gcb, nil
	}
	if !remaining {
		return false, gcBehavior_Continue, nil
	}

	return f(ts.upstream)
}

func (ts *tableSet) getManyCompressed(ctx context.Context, eg *errgroup.Group, reqs []getRecord, found func(context.Context, ToChunker), keeper keeperF, stats *Stats) (bool, gcBehavior, error) {
	f := func(css chunkSourceSet) (bool, gcBehavior, error) {
		for _, haver := range css {
			remaining, gcb, err := haver.getManyCompressed(ctx, eg, reqs, found, keeper, stats)
			if err != nil {
				return true, gcb, err
			}
			if gcb != gcBehavior_Continue {
				return true, gcb, nil
			}
			if !remaining {
				return false, gcBehavior_Continue, nil
			}
		}
		return true, gcBehavior_Continue, nil
	}

	remaining, gcb, err := f(ts.novel)
	if err != nil {
		return true, gcb, err
	}
	if gcb != gcBehavior_Continue {
		return remaining, gcb, nil
	}
	if !remaining {
		return false, gcBehavior_Continue, nil
	}

	return f(ts.upstream)
}

// errTooManyChunksToCount is returned instead of a number of chunks which is too
// large for a uint32. Each table file can hold that many, so a store can hold more.
var errTooManyChunksToCount = errors.New("too many chunks to count")

// checkedChunkCount returns |count| as the type of ChunkStore.Count and the like.
func checkedChunkCount(count uint64) (uint32, error) {
	if count > math.MaxUint32 {
		return 0, fmt.Errorf("%w: %d chunks", errTooManyChunksToCount, count)
	}
	return uint32(count), nil
}

// wideCounter is implemented by chunkSources which can have more chunks than their
// count method can return.
type wideCounter interface {
	count64() uint64
}

// sourceCount64 returns the number of chunks in |src|, however many there are.
func sourceCount64(src chunkSource) uint64 {
	if wc, ok := src.(wideCounter); ok {
		return wc.count64()
	}
	return uint64(src.count())
}

// specForSource returns the tableSpec for |src|, or an error if that cannot hold
// its number of chunks.
func specForSource(src chunkSource) (tableSpec, error) {
	cnt, err := checkedChunkCount(sourceCount64(src))
	if err != nil {
		return tableSpec{}, fmt.Errorf("cannot add %s to a manifest: %w", src.hash().String(), err)
	}
	return tableSpec{src.hash(), cnt}, nil
}

var errChunkCountMismatch = errors.New("table file does not have the expected number of chunks")

// checkSourceChunkCount returns an error unless |src| has |chunkCount| chunks. The
// journal always passes: chunks are added to it, so a manifest can only have the number
// which it had at some point, and opening it does not depend on that.
func checkSourceChunkCount(src chunkSource, chunkCount uint32) error {
	if _, ok := src.(journalChunkSource); ok {
		return nil
	}
	if actual := sourceCount64(src); actual != uint64(chunkCount) {
		return fmt.Errorf("%w: %s has %d, not %d", errChunkCountMismatch, src.hash().String(), actual, chunkCount)
	}
	return nil
}

// distinct returns every source once. Both |novel| and |upstream| can have one of
// the same name: spilling a memtable to the journal adds the journal to |novel|,
// and if it has been committed to, it is in |upstream| as well. Like toSpecs, this
// returns the one in |upstream|.
func (ts *tableSet) distinct() iter.Seq[chunkSource] {
	return func(yield func(chunkSource) bool) {
		for name, src := range ts.novel {
			if _, ok := ts.upstream[name]; !ok && !yield(src) {
				return
			}
		}
		for _, src := range ts.upstream {
			if !yield(src) {
				return
			}
		}
	}
}

// count64 returns the number of chunks in all sources.
func (ts *tableSet) count64() (count uint64) {
	for src := range ts.distinct() {
		count += sourceCount64(src)
	}
	return count
}

// count implements chunkReader, which has no way to report a larger count than
// math.MaxUint32. Use count64 for anything that matters.
func (ts *tableSet) count() uint32 {
	return uint32(min(ts.count64(), math.MaxUint32))
}

func (ts *tableSet) uncompressedLen() (data uint64, err error) {
	for src := range ts.distinct() {
		uncmpLen, err := src.uncompressedLen()
		if err != nil {
			return 0, err
		}
		data += uncmpLen
	}
	return data, nil
}

func (ts *tableSet) physicalLen() (data uint64, err error) {
	for src := range ts.distinct() {
		data += src.currentSize()
	}
	return data, nil
}

// retire drops the owner's reference to |ts|. Its sources are closed, and then
// |then| is called with the result if it is non-nil, by whichever release drops
// the last reference: this one, or that of an unlocked read still using |ts|.
// retire does not wait for such reads, which can run for a long time; callers
// which need the sources closed use wait, without holding nbs.mu.
func (ts *tableSet) retire(then func(error)) {
	ts.refs.closing = ts
	ts.refs.then = then
	ts.release()
}

// wait blocks until the sources of a retired |ts| are closed.
func (ts *tableSet) wait() error {
	<-ts.refs.done
	return ts.refs.err
}

// close retires |ts| and waits for its sources to be closed.
func (ts *tableSet) close() error {
	ts.retire(nil)
	return ts.wait()
}

func (ts *tableSet) acquire() {
	ts.refs.cnt.Add(1)
}

func (ts *tableSet) release() {
	r := ts.refs
	if r.cnt.Add(-1) != 0 {
		return
	}
	var err error
	for _, t := range r.closing.novel {
		err = errors.Join(err, t.close())
	}
	for _, t := range r.closing.upstream {
		err = errors.Join(err, t.close())
	}
	r.err = err
	if r.then != nil {
		r.then(err)
	}
	close(r.done)
}

// Size returns the number of tables in this tableSet.
func (ts *tableSet) Size() (size int) {
	for range ts.distinct() {
		size++
	}
	return size
}

// append adds a memTable to an existing tableSet, compacting |mt| and
// returning a new tableSet with newly compacted table added.
func (ts *tableSet) append(ctx context.Context, fatalBehavior dherrors.FatalBehavior, mt *memTable, checker refCheck, keeper keeperF, hasCache *lru.TwoQueueCache[hash.Hash, struct{}], stats *Stats) (*tableSet, gcBehavior, error) {
	mt.pendingRefs = mt.pendingRefs[:0]
	addrs := hash.NewHashSet()
	for _, getAddrs := range mt.getChildAddrs {
		if err := getAddrs(ctx, addrs, func(h hash.Hash) bool { return hasCache.Contains(h) }); err != nil {
			return nil, gcBehavior_Continue, err
		}
	}
	mt.addChildRefs(addrs)

	for i := range mt.pendingRefs {
		if !mt.pendingRefs[i].has && hasCache.Contains(*mt.pendingRefs[i].a) {
			mt.pendingRefs[i].has = true
		}
	}

	sort.Sort(hasRecordByPrefix(mt.pendingRefs))
	absent, err := checker(mt.pendingRefs)
	if err != nil {
		return nil, gcBehavior_Continue, err
	} else if absent.Size() > 0 {
		return nil, gcBehavior_Continue, fmt.Errorf("%w: found dangling references to %s", ErrDanglingRef, absent.String())
	}

	cs, gcb, err := ts.p.Persist(ctx, fatalBehavior, mt, ts, keeper, stats)
	if err != nil {
		return nil, gcBehavior_Continue, err
	}
	if gcb != gcBehavior_Continue {
		return nil, gcb, nil
	}

	newTs := &tableSet{
		novel:    copyChunkSourceSet(ts.novel),
		upstream: copyChunkSourceSet(ts.upstream),
		p:        ts.p,
		q:        ts.q,
		rl:       ts.rl,
		// The tableset we return takes ownership of the existing
		// chunk sources. We share their reference count.
		refs: ts.refs,
	}
	newTs.novel[cs.hash()] = cs
	return newTs, gcBehavior_Continue, nil
}

// flatten returns a new tableSet with |upstream| set to the union of ts.novel
// and ts.upstream.
func (ts *tableSet) flatten(ctx context.Context) (*tableSet, error) {
	flattened := &tableSet{
		upstream: copyChunkSourceSet(ts.upstream),
		p:        ts.p,
		q:        ts.q,
		rl:       ts.rl,
		// We take ownership of the chunk sources here,
		// and so share their reference count.
		refs: ts.refs,
	}

	for _, src := range ts.novel {
		if sourceCount64(src) > 0 {
			if prev, ok := flattened.upstream[src.hash()]; ok && prev != src {
				_ = prev.close()
			}
			flattened.upstream[src.hash()] = src
		}
	}
	return flattened, nil
}

// withoutNovel returns a fresh tableSet containing clones of ts.upstream and an
// empty novel set. Callers install the returned tableSet and call ts.close() so
// active unlocked readers finish before any novel source is closed.
func (ts *tableSet) withoutNovel() (*tableSet, error) {
	upstream, err := cloneChunkSourceSet(ts.upstream)
	if err != nil {
		return nil, err
	}
	return &tableSet{
		novel:    make(chunkSourceSet),
		upstream: upstream,
		p:        ts.p,
		q:        ts.q,
		rl:       ts.rl,
		refs:     newTableSetRefs(),
	}, nil
}

// clone returns a tableSet with clones of all sources of |ts|, which must not be
// closed yet. The two are independent of each other, and the caller has to close
// the new one.
func (ts *tableSet) clone() (*tableSet, error) {
	cloned, err := ts.withoutNovel()
	if err != nil {
		return nil, err
	}
	cloned.novel, err = cloneChunkSourceSet(ts.novel)
	if err != nil {
		_ = cloned.close()
		return nil, err
	}
	return cloned, nil
}

// cloneChunkSourceSet returns clones of all of |css|, or of none if one fails.
func cloneChunkSourceSet(css chunkSourceSet) (chunkSourceSet, error) {
	ret := make(chunkSourceSet, len(css))
	for h, src := range css {
		cloned, err := src.clone()
		if err != nil {
			ret.close()
			return nil, err
		}
		ret[h] = cloned
	}
	return ret, nil
}

func (ts *tableSet) insertIntoChunkSourceSet(ctx context.Context, css chunkSourceSet, specToRead tableSpec, existing chunkSourceSet, opts openOpts, stats *Stats) error {
	fileHash := specToRead.name
	if css[fileHash] != nil {
		return nil
	}
	if s, ok := ts.novel[fileHash]; ok {
		cloned, err := s.clone()
		if err != nil {
			return err
		}
		css[fileHash] = cloned
		return nil
	} else if s, ok := ts.upstream[fileHash]; ok {
		cloned, err := s.clone()
		if err != nil {
			return err
		}
		css[fileHash] = cloned
		return nil
	} else if s, ok := existing[fileHash]; ok {
		cloned, err := s.clone()
		if err != nil {
			return err
		}
		css[fileHash] = cloned
		return nil
	}

	cs, err := ts.p.Open(ctx, fileHash, specToRead.chunkCount, opts, stats)
	if err != nil {
		return err
	}
	css[fileHash] = cs
	return nil
}

// openForAdd will attempt to open every file named in |files| with the
// table persister, returning a new chunkSourceSet for all of the files
// if they are all able to be opened. An error will be returned if any
// errors are encountered when opening the files.
//
// For any files which appear in |novel| or |upstream|, this function
// will return clones of the chunk sources, instead of opening them
// anew.
//
// The counts in |files| are about to be written to a manifest, so it
// is an error if one of them is not how many chunks the file has.
//
// |opts| applies to the files this actually opens. A clone of an
// already-open source is whatever it was opened as.
func (ts *tableSet) openForAdd(ctx context.Context, files map[hash.Hash]uint32, existing chunkSourceSet, opts openOpts, stats *Stats) (chunkSourceSet, error) {
	ret := make(chunkSourceSet)
	cleanup := func() {
		for _, source := range ret {
			source.close()
		}
	}
	// First add clones of all sources that are already present in
	// ts.novel, ts.upstream, or the pre-opened |existing| set.
	for h, chunkCount := range files {
		s, ok := ts.novel[h]
		if !ok {
			s, ok = ts.upstream[h]
		}
		if !ok {
			s, ok = existing[h]
		}
		if !ok {
			continue
		}
		if err := checkSourceChunkCount(s, chunkCount); err != nil {
			cleanup()
			return nil, err
		}
		cloned, err := s.clone()
		if err != nil {
			cleanup()
			return nil, err
		}
		ret[h] = cloned
	}
	// Concurrently open all files that are not already
	// in |ret|.
	eg, ctx := errgroup.WithContext(ctx)
	eg.SetLimit(maxConcurrentTableOpens)
	var mu sync.Mutex
	for fileId, chunkCount := range files {
		mu.Lock()
		_, ok := ret[fileId]
		mu.Unlock()
		if ok {
			continue
		}
		eg.Go(func() error {
			cs, err := ts.p.Open(ctx, fileId, chunkCount, opts, stats)
			if err != nil {
				return err
			}
			if err := checkSourceChunkCount(cs, chunkCount); err != nil {
				return errors.Join(err, cs.close())
			}
			mu.Lock()
			ret[fileId] = cs
			mu.Unlock()
			return nil
		})
	}
	err := eg.Wait()
	if err != nil {
		cleanup()
		return nil, err
	}
	return ret, nil
}

// cloneOpenSources returns clones of the chunkSources which |ts| already has
// open for |specs|. Specs which |ts| does not have open are absent from the
// result, leaving the caller to open them itself. The caller owns closing
// every source in the returned set.
//
// A clone shares the open file handle and the parsed index with |ts| instead
// of reading and parsing the index again. For a persister backed by a
// blobstore that cannot serve cheap ranged reads, opening a table file
// downloads the whole file to a local spool, so cloning avoids the transfer
// entirely.
func (ts *tableSet) cloneOpenSources(specs []tableSpec) (chunkSourceSet, error) {
	ret := make(chunkSourceSet, len(specs))
	for _, spec := range specs {
		if _, ok := ret[spec.name]; ok {
			continue
		}
		src, ok := ts.upstream[spec.name]
		if !ok {
			if src, ok = ts.novel[spec.name]; !ok {
				continue
			}
		}
		cloned, err := src.clone()
		if err != nil {
			ret.close()
			return nil, err
		}
		ret[spec.name] = cloned
	}
	return ret, nil
}

// rebase returns a new tableSet holding the novel tables managed by |ts| and
// those specified by |specs|.
func (ts *tableSet) rebase(ctx context.Context, specs []tableSpec, srcs chunkSourceSet, stats *Stats) (*tableSet, error) {
	return ts.rebaseWithMode(ctx, specs, srcs, stats, false)
}

func (ts *tableSet) rebaseWithMode(ctx context.Context, specs []tableSpec, srcs chunkSourceSet, stats *Stats, dropNovel bool) (*tableSet, error) {
	// deduplicate |specs|
	orig := specs
	specs = make([]tableSpec, 0, len(orig))
	seen := map[hash.Hash]struct{}{}
	for _, spec := range orig {
		if _, ok := seen[spec.name]; ok {
			continue
		}
		seen[spec.name] = struct{}{}
		// keep specs in order to play nicely with
		// manifest appendix optimization
		specs = append(specs, spec)
	}

	closeAll := func(css chunkSourceSet) {
		for _, cs := range css {
			cs.close()
		}
	}

	specSet := make(hash.HashSet, len(specs))
	for _, spec := range specs {
		specSet.Insert(spec.name)
	}

	// copy |ts.novel| unless |dropNovel| is requested (e.g. when adopting a
	// newer GC generation invalidates novel tables validated under the old
	// generation), skipping empty chunkSources and tables already promoted
	// into |specs|.
	novel := make(chunkSourceSet, len(ts.novel))
	if !dropNovel {
		for _, t := range ts.novel {
			if sourceCount64(t) == 0 || specSet.Has(t.hash()) {
				continue
			}
			t2, err := t.clone()
			if err != nil {
				closeAll(novel)
				return nil, err
			}
			novel[t2.hash()] = t2
		}
	}

	eg, ctx := errgroup.WithContext(ctx)
	eg.SetLimit(maxConcurrentTableOpens)
	mu := new(sync.Mutex)
	upstream := make(chunkSourceSet, len(specs))
	for _, spec := range specs {
		// open missing tables in parallel
		eg.Go(func() error {
			var cs chunkSource
			var err error
			if existing, ok := ts.upstream[spec.name]; ok {
				cs, err = existing.clone()
			} else if existing, ok := ts.novel[spec.name]; ok {
				cs, err = existing.clone()
			} else if existing, ok := srcs[spec.name]; ok {
				cs, err = existing.clone()
			} else {
				cs, err = ts.p.Open(ctx, spec.name, spec.chunkCount, openOpts{}, stats)
			}
			if err != nil {
				return err
			}
			mu.Lock()
			upstream[cs.hash()] = cs
			mu.Unlock()
			return nil
		})
	}

	if err := eg.Wait(); err != nil {
		closeAll(upstream)
		closeAll(novel)
		return nil, err
	}

	return &tableSet{
		novel:    novel,
		upstream: upstream,
		p:        ts.p,
		q:        ts.q,
		rl:       ts.rl,
		refs:     newTableSetRefs(),
	}, nil
}

func (ts *tableSet) toSpecs() ([]tableSpec, error) {
	tableSpecs := make([]tableSpec, 0, ts.Size())
	for a, src := range ts.novel {
		if _, ok := ts.upstream[a]; ok {
			continue
		}

		spec, err := specForSource(src)
		if err != nil {
			return nil, err
		}
		if spec.chunkCount > 0 {
			tableSpecs = append(tableSpecs, spec)
		}
	}
	for _, src := range ts.upstream {
		spec, err := specForSource(src)
		if err != nil {
			return nil, err
		}
		if spec.chunkCount == 0 {
			return nil, errors.New("no upstream chunks")
		}
		tableSpecs = append(tableSpecs, spec)
	}
	sort.Slice(tableSpecs, func(i, j int) bool {
		return bytes.Compare(tableSpecs[i].name[:], tableSpecs[j].name[:]) < 0
	})
	return tableSpecs, nil
}

// tableSetCalcReads returns how many reads it takes to get |reqs|, whether they
// are split across tables, and whether any of them |remaining| is in no table.
//
// Tables are searched in the order of their names. If a chunk is in several of them,
// both the number of reads and |split| depend on which one it is read from.
func tableSetCalcReads(ts *tableSet, reqs []getRecord, blockSize uint64, keeper keeperF) (reads int, split, remaining bool, gcb gcBehavior, err error) {
	all := copyChunkSourceSet(ts.upstream)
	for a, cs := range ts.novel {
		all[a] = cs
	}
	gcb = gcBehavior_Continue
	remaining = len(reqs) > 0
	tablesRead := 0
	for _, name := range slices.SortedFunc(maps.Keys(all), hash.Hash.Compare) {
		tbl := all[name]
		rdr, ok := tbl.(*fileTableReader)
		if !ok {
			err = fmt.Errorf("chunkSource %s is not a fileTableReader", tbl.hash().String())
			return 0, false, false, gcb, err
		}

		var n int
		var more bool
		n, more, gcb, err = rdr.calcReads(reqs, blockSize, keeper)
		if err != nil {
			return 0, false, false, gcb, err
		}
		if gcb != gcBehavior_Continue {
			return 0, false, false, gcb, nil
		}

		reads += n
		if n > 0 {
			tablesRead++
		}
		// Requests found in an earlier table are marked, so this is about all of them.
		remaining = more
		if !more {
			break
		}
	}
	return reads, tablesRead > 1, remaining, gcb, nil
}
