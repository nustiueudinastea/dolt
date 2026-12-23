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
// Copyright 2017 Attic Labs, Inc. All rights reserved.
// Licensed under the Apache License, version 2.0:
// http://www.apache.org/licenses/LICENSE-2.0

package nbs

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"time"

	"golang.org/x/sync/errgroup"

	dherrors "github.com/nustiueudinastea/dolt/go/libraries/utils/errors"
	"github.com/nustiueudinastea/dolt/go/store/hash"
)

type conjoinStrategy interface {
	// conjoinRequired returns true if |conjoin| should be called.
	conjoinRequired(ts *tableSet) bool

	// chooseConjoinees chooses which table files to conjoin from |specs|.
	// |tables| is where to look for the ones which are open.
	chooseConjoinees(specs []tableSpec, tables *tableSet) (conjoinees []tableSpec, err error)
}

// maxTableChunks is how many chunks one table file can hold. The format stores
// the count, and the ordinals of the chunks, in 32 bits. Archives can hold fewer,
// see |maxArchiveChunks|.
const maxTableChunks = math.MaxUint32

// errConjoinTooLarge is returned instead of conjoining table files into one
// which its format cannot represent.
var errConjoinTooLarge = errors.New("conjoined table file would be too large")

// conjoinSize is what one file has to hold after conjoining some others.
type conjoinSize struct {
	chunks, byteSpans uint64
	// Conjoining anything with an archive makes an archive.
	archive bool
}

// conjoinSizeOf returns what |spec| adds to a conjoined file. Only the open
// source knows whether it is an archive. If |tables| does not have it, this
// assumes that it is not, and leaves it to the planner to find out.
func conjoinSizeOf(spec tableSpec, tables *tableSet) conjoinSize {
	if tables != nil {
		src, ok := tables.upstream[spec.name]
		if !ok {
			src = tables.novel[spec.name]
		}
		if arc, ok := src.(*archiveChunkSource); ok {
			footer := &arc.aRdr.footer
			return conjoinSize{uint64(footer.chunkCount), uint64(footer.byteSpanCount), true}
		}
	}
	// In an archive, every chunk from a table file gets a byte span of its own.
	return conjoinSize{uint64(spec.chunkCount), uint64(spec.chunkCount), false}
}

func (s conjoinSize) plus(o conjoinSize) conjoinSize {
	return conjoinSize{s.chunks + o.chunks, s.byteSpans + o.byteSpans, s.archive || o.archive}
}

// fits returns whether there is a format which can represent a file of this size.
func (s conjoinSize) fits() bool {
	if s.archive {
		return checkArchiveCounts(s.chunks, s.byteSpans) == nil
	}
	return s.chunks <= maxTableChunks
}

type inlineConjoiner struct {
	// maxTables is how many table files a store may have before some are conjoined.
	maxTables int
	// maxChunks is a soft limit on the number of chunks in a conjoined file.
	// It gives way to |maxTables|, and to the need to conjoin at least two
	// files. 0 means there is no limit but those of the file formats, which always
	// apply.
	maxChunks uint64
}

var _ conjoinStrategy = inlineConjoiner{}

func (c inlineConjoiner) conjoinRequired(ts *tableSet) bool {
	return ts.Size() > c.maxTables && len(ts.upstream) >= 2
}

// chooseConjoinees implements conjoinStrategy. Current approach is to choose the smallest N tables which,
// when removed and replaced with the conjoinment, will leave the conjoinment as the smallest table.
// We also keep taking table files until we get below maxTables.
//
// If maxChunks is set we also stop before exceeding it, once we are below maxTables. Otherwise a few similarly
// sized large tables are a chain waiting to go off: small tables build up until they outweigh the first one, that sum
// outweighs the second, and so on until the whole store is rewritten into one file.
//
// Whatever the configuration, we never choose more than fits in one file, even if that leaves us above maxTables.
// Tables which do not fit in with smaller ones are passed over, and so are ones which cannot be conjoined with
// anything. Otherwise one of those would be chosen again and again, while small tables pile up behind it. If no two
// tables fit then there is nothing to conjoin, and this returns errConjoinTooLarge.
func (c inlineConjoiner) chooseConjoinees(upstream []tableSpec, tables *tableSet) (conjoinees []tableSpec, err error) {
	if c.maxTables < 2 {
		return nil, fmt.Errorf("runtime error: cannot conjoin with maxTables set to %d", c.maxTables)
	}
	if len(upstream) < 2 {
		return nil, nil
	}
	type candidate struct {
		spec tableSpec
		size conjoinSize
	}
	sorted := make([]candidate, len(upstream))
	for i, spec := range upstream {
		sorted[i] = candidate{spec, conjoinSizeOf(spec, tables)}
	}

	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].size.chunks < sorted[j].size.chunks
	})

	for first := range sorted {
		conjoinees = append(conjoinees[:0], sorted[first].spec)
		sum := sorted[first].size
		for _, next := range sorted[first+1:] {
			total := sum.plus(next.size)
			if !total.fits() {
				continue
			}
			if len(conjoinees) >= 2 {
				full := c.maxChunks != 0 && total.chunks > c.maxChunks
				if (sum.chunks <= next.size.chunks || full) && len(sorted)-len(conjoinees) < c.maxTables {
					break
				}
			}
			conjoinees = append(conjoinees, next.spec)
			sum = total
		}
		if len(conjoinees) >= 2 {
			return conjoinees, nil
		}
	}
	return nil, fmt.Errorf("%w: no two of %d tables fit in one file", errConjoinTooLarge, len(sorted))
}

type noopConjoiner struct{}

var _ conjoinStrategy = noopConjoiner{}

func (c noopConjoiner) conjoinRequired(ts *tableSet) bool {
	return false
}

func (c noopConjoiner) chooseConjoinees([]tableSpec, *tableSet) (conjoinees []tableSpec, err error) {
	return
}

// specificFilesConjoiner is a conjoin strategy that conjoins specific storage files
type specificFilesConjoiner struct {
	targetStorageIds []hash.Hash
}

var _ conjoinStrategy = &specificFilesConjoiner{}

func (s *specificFilesConjoiner) conjoinRequired(ts *tableSet) bool {
	return len(s.targetStorageIds) > 0
}

func (s *specificFilesConjoiner) chooseConjoinees(specs []tableSpec, _ *tableSet) (conjoinees []tableSpec, err error) {
	// Convert target storage IDs to a set for efficient lookup
	targetSet := make(map[hash.Hash]bool)
	for _, id := range s.targetStorageIds {
		targetSet[id] = true
	}

	for _, spec := range specs {
		if isJournalAddr(spec.name) {
			continue
		}
		if targetSet[spec.name] {
			conjoinees = append(conjoinees, spec)
		}
	}

	return conjoinees, nil
}

// A conjoinOperation is a multi-step process that a NomsBlockStore runs to
// conjoin the table files in the store.
//
// Conjoining the table files in a store involves copying all the data
// from |n| files into a single file, and replacing the entries for
// those table files in the manifest with the single, conjoin table
// file. Conjoining is a periodic maintanence operation which is
// automatically done against NomsBlockStores.
//
// Conjoining a lot of chunks across a number of table files can take
// a long time. On every manifest update, including every Commit,
// NomsBlockStore checks if the store needs conjoining. If it does, it
// starts an ansynchronous process which will create the new table
// file from the table files which have been chosen to be conjoined.
// This process will run in the background until the table file is
// created and in the right place. Then the conjoin finalization will
// take place. When finalizing a conjoin, the manifest contents of the
// store are updated. The conjoin only succeeds if all the table files
// which were conjoined are still in the manifest when we go to update
// it. Otherwise the conjoined table file is deleted and the store can
// try to create a new conjoined file if it is still necessary.
//
// A conjoinOperation is created when a conjoinStrategy |conjoinRequired| returns true.
type conjoinOperation struct {
	// Anything to run as cleanup after we complete successfully.
	// This comes directly from persister.ConjoinAll, but needs to
	// be run after the manifest update lands successfully.
	cleanup cleanupFunc
	// Basenames (including archive suffix) of the conjoined source files,
	// used by local stores to route source cleanup through manifest-safe
	// pruning rather than raw ftp.protected-only unlinks.
	sourceFiles []string
	// The computed things we conjoined in |conjoin|.
	conjoinees []tableSpec
	// The tableSpec for the conjoined file.
	conjoined tableSpec
	// The open chunkSource for the conjoined file. Kept open so it
	// can be passed to tables.rebase as an available source, avoiding
	// a redundant Open call.
	conjoinedSrc chunkSource
	// Clones of the chunkSources which the store already had open for
	// |conjoinees| when this operation was prepared. Taken under the
	// store's Mutex by |prepareConjoin| and handed to |conjoin|, which
	// closes them.
	sources chunkSourceSet
}

// Compute what we will conjoin and prepare to do it. This should be
// done synchronously and with the Mutex held by NomsBlockStore.
func (op *conjoinOperation) prepareConjoin(ctx context.Context, strat conjoinStrategy, upstream manifestContents, tables *tableSet) error {
	if upstream.NumAppendixSpecs() != 0 {
		upstream, _ = upstream.removeAppendixSpecs()
	}
	var err error
	op.conjoinees, err = strat.chooseConjoinees(upstream.specs, tables)
	if err != nil {
		return err
	}
	if len(op.conjoinees) == 0 {
		return nil
	}
	// Clone the sources the store already has open, rather than making
	// |conjoin| open every conjoinee again. Cloning is in-memory, so it is
	// cheap to do here under the store's Mutex.
	op.sources, err = tables.cloneOpenSources(op.conjoinees)
	if err != nil {
		return err
	}
	return nil
}

// Actually runs persister.ConjoinAll, after conjoinees are chosen by
// |prepareConjoin|.  This should be done asynchronously by
// NomsBlockStore.
func (op *conjoinOperation) conjoin(ctx context.Context, behavior dherrors.FatalBehavior, persister tablePersister, stats *Stats) error {
	// Hand off ownership of the cloned sources; conjoinTables closes them.
	sources := op.sources
	op.sources = nil

	var err error
	op.conjoined, op.conjoinedSrc, op.cleanup, op.sourceFiles, err = conjoinTables(ctx, behavior, op.conjoinees, sources, persister, stats)
	if err != nil {
		return err
	}
	return nil
}

// Land the update in the conjoin result in the manifest as an update
// which removes the conjoinees and adds the conjoined. Only updates
// the manifest by adding the conjoined file if all conjoinees are
// still present in the manifest.
//
// Whether the conjoined file lands or not, this returns a nil error
// if it runs to completion successfully, |landed| reports whether our
// conjoined table replaced the conjoinees in the manifest, and it
// returns a cleanupFunc which should be run for non-local persisters.
func (op *conjoinOperation) updateManifest(ctx context.Context, behavior dherrors.FatalBehavior, upstream manifestContents, mm manifestUpdater, stats *Stats) (manifestContents, cleanupFunc, bool, error) {
	conjoineeSet := toSpecSet(op.conjoinees)
	_, isFileManifest := mm.(fileManifest)
	_, isJournalManifest := mm.(journalManifestWrapper)
	isV5TextManifest := isFileManifest || isJournalManifest
	for {
		if upstream.unrecoverableV5Appendix {
			// Unrecognized non-appendix-free V5 lock hash: defer rather than
			// risking conjoining an appendix table.
			return upstream, func() {}, false, nil
		}
		if isV5TextManifest && len(upstream.appendix) == 0 && len(upstream.specs) > 0 && !upstream.lock.IsEmpty() {
			if recovered, ok := recoverV5Appendix(upstream); ok {
				upstream.appendix = recovered
			} else if generateLockHash(upstream.root, upstream.specs, nil, nil) != upstream.lock {
				// Unrecognized non-appendix-free V5 lock hash: defer rather than
				// risking conjoining an appendix table.
				return upstream, func() {}, false, nil
			}
		}
		upstreamSet := toSpecSet(upstream.specs)
		appendixSet := upstream.getAppendixSet()
		canApply := true
		alreadyApplied := false
		for h := range conjoineeSet {
			if _, ok := upstreamSet[h]; !ok {
				canApply = false
				break
			}
			if _, isApp := appendixSet[h]; isApp {
				canApply = false
				break
			}
		}
		if canApply {
			newSpecs := make([]tableSpec, len(upstream.specs)-len(conjoineeSet)+1)
			ins := 0
			for i, s := range upstream.specs {
				if _, ok := conjoineeSet[s.name]; !ok {
					newSpecs[ins] = s
					ins += 1
				}
				if i == len(upstream.appendix) {
					newSpecs[ins] = op.conjoined
					ins += 1
				}
			}
			newContents := manifestContents{
				nbfVers:  upstream.nbfVers,
				root:     upstream.root,
				lock:     generateLockHash(upstream.root, newSpecs, upstream.appendix, nil),
				gcGen:    upstream.gcGen,
				specs:    newSpecs,
				appendix: upstream.appendix,
			}

			updated, err := mm.Update(ctx, behavior, upstream.lock, newContents, stats, nil)
			if err != nil {
				return manifestContents{}, func() {}, false, err
			}

			if newContents.lock == updated.lock {
				return updated, op.cleanup, true, nil
			}

			// Go back around the loop, trying to apply against the new upstream.
			upstream = updated
		} else {
			if _, ok := upstreamSet[op.conjoined.name]; ok {
				alreadyApplied = true
			}
			if !alreadyApplied {
				// In theory we could delete the conjoined
				// table file here, since its conjoinees are
				// no longer in the manifest and it itself is
				// not in the manifest either.
				//
				// tablePersister does not expose a
				// functionality to prune it, and it will get
				// picked up by GC anyway, so we do not do
				// that here.
				return upstream, func() {}, false, nil
			} else {
				return upstream, func() {}, false, nil
			}
		}
	}
}

// conjoin attempts to use |p| to conjoin some number of tables referenced
// by |upstream|, allowing it to update |mm| with a new, smaller, set of tables
// that references precisely the same set of chunks. Conjoin() may not
// actually conjoin any upstream tables, usually because some out-of-
// process actor has already landed a conjoin of its own. Callers must
// handle this, likely by rebasing against upstream and re-evaluating the
// situation.
func conjoin(ctx context.Context, behavior dherrors.FatalBehavior, s conjoinStrategy, upstream manifestContents, mm manifestUpdater, p tablePersister, tables *tableSet, stats *Stats) (manifestContents, chunkSource, cleanupFunc, error) {
	var op conjoinOperation
	err := op.prepareConjoin(ctx, s, upstream, tables)
	if err != nil {
		return manifestContents{}, nil, nil, err
	}
	err = op.conjoin(ctx, behavior, p, stats)
	if err != nil {
		return manifestContents{}, nil, nil, err
	}
	mc, cf, _, err := op.updateManifest(ctx, behavior, upstream, mm, stats)
	if err != nil {
		op.conjoinedSrc.close()
		return manifestContents{}, nil, nil, err
	}
	return mc, op.conjoinedSrc, cf, nil
}

// conjoinTables conjoins the table files named by |conjoinees| into a single
// new table file.
//
// |open| holds chunkSources which are already open for some of |conjoinees|,
// keyed by table file name. Those are conjoined as they are, rather than
// opened a second time. conjoinTables takes ownership of |open| and closes
// every source in it before returning.
func conjoinTables(ctx context.Context, behavior dherrors.FatalBehavior, conjoinees []tableSpec, open chunkSourceSet, p tablePersister, stats *Stats) (conjoined tableSpec, src chunkSource, cleanup cleanupFunc, sourceFiles []string, err error) {
	eg, ectx := errgroup.WithContext(ctx)
	toConjoin := make(chunkSources, len(conjoinees))

	for idx := range conjoinees {
		i, spec := idx, conjoinees[idx]
		if cs, ok := open[spec.name]; ok {
			// Ownership moves to |toConjoin|, which is closed below.
			delete(open, spec.name)
			toConjoin[i] = cs
			continue
		}
		eg.Go(func() (err error) {
			toConjoin[i], err = p.Open(ectx, spec.name, spec.chunkCount, openOpts{}, stats)
			return
		})
	}
	defer func() {
		// Anything left in |open| was not claimed by |toConjoin|.
		open.close()
		for _, cs := range toConjoin {
			if cs != nil {
				cs.close()
			}
		}
	}()
	if err = eg.Wait(); err != nil {
		return tableSpec{}, nil, nil, nil, err
	}

	sourceFiles = make([]string, 0, len(toConjoin))
	for _, cs := range toConjoin {
		sourceFiles = append(sourceFiles, cs.hash().String()+cs.suffix())
	}

	t1 := time.Now()

	conjoinedSrc, cleanup, err := p.ConjoinAll(ctx, behavior, toConjoin, stats)
	if err != nil {
		return tableSpec{}, nil, nil, nil, err
	}

	stats.ConjoinLatency.SampleTimeSince(t1)
	stats.TablesPerConjoin.SampleLen(len(toConjoin))

	cnt := conjoinedSrc.count()

	stats.ChunksPerConjoin.Sample(uint64(cnt))

	h := conjoinedSrc.hash()
	return tableSpec{h, cnt}, conjoinedSrc, cleanup, sourceFiles, nil
}

func toSpecs(srcs chunkSources) ([]tableSpec, error) {
	specs := make([]tableSpec, len(srcs))
	for i, src := range srcs {
		spec, err := specForSource(src)
		if err != nil {
			return nil, err
		}
		if spec.chunkCount == 0 {
			return nil, errors.New("invalid table spec has no sources")
		}
		specs[i] = spec
	}

	return specs, nil
}
