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
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"cloud.google.com/go/storage"
	"github.com/dustin/go-humanize"
	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/oracle/oci-go-sdk/v65/common"
	"github.com/oracle/oci-go-sdk/v65/objectstorage"
	"github.com/sirupsen/logrus"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/sync/errgroup"

	dherrors "github.com/nustiueudinastea/dolt/go/libraries/utils/errors"
	"github.com/nustiueudinastea/dolt/go/libraries/utils/valctx"
	"github.com/nustiueudinastea/dolt/go/store/blobstore"
	"github.com/nustiueudinastea/dolt/go/store/chunks"
	"github.com/nustiueudinastea/dolt/go/store/constants"
	"github.com/nustiueudinastea/dolt/go/store/hash"
)

var (
	ErrFetchFailure                           = errors.New("fetch failed")
	ErrSpecWithoutChunkSource                 = errors.New("manifest referenced table file for which there is no chunkSource.")
	ErrConcurrentManifestWriteDuringOverwrite = errors.New("concurrent manifest write during manifest overwrite")
)

// The root of a Noms Chunk Store is stored in a 'manifest', along with the
// names of the tables that hold all the chunks in the store. The number of
// chunks in each table is also stored in the manifest.

const (
	// StorageVersion is the version of the on-disk Noms Chunks Store data format.
	StorageVersion = "5"

	defaultMemTableSize uint64 = (1 << 20) * 128 // 128MB
	defaultMaxTables           = 256

	// defaultGitBlobstoreMaxPartSize is the default maximum size (in bytes) for a single part blob written to a
	// git-backed blobstore. Large values may be rejected by some Git remotes.
	defaultGitBlobstoreMaxPartSize uint64 = 50 * 1024 * 1024
)

var tracer = otel.Tracer("github.com/nustiueudinastea/dolt/go/store/nbs")

type NBSCompressedChunkStore interface {
	chunks.ChunkStore
	// GetManyCompressed retrieves compressed chunks for |hashes|, invoking |found|
	// for each present chunk. Callbacks that reenter this store (or its paired
	// generation) MUST pass the context supplied to |found| and MUST NOT retain
	// or reuse that callback context after |found| returns.
	GetManyCompressed(context.Context, hash.HashSet, func(context.Context, ToChunker)) error
}

type gcDependencyMode int

const (
	gcDependencyMode_TakeDependency gcDependencyMode = iota
	gcDependencyMode_NoDependency
)

type CompressedChunkStoreForGC interface {
	getManyCompressed(context.Context, hash.HashSet, func(context.Context, ToChunker), gcDependencyMode) error
}

type NomsBlockStore struct {
	tables *tableSet
	// pendingTableSetCloses counts table sets swapped out of |tables| whose
	// sources are not yet closed, because unlocked reads still hold them.
	pendingTableSetCloses sync.WaitGroup

	manifest  manifest
	persister tablePersister

	conjoiner     conjoinStrategy
	conjoinOp     *conjoinOperation
	conjoinOpCond *sync.Cond

	// Incremented by DisableConjoin, decremented by
	// RestoreDefaultConjoinBeahvior. The conjoiner
	// is only consulted when this value is 0.
	conjoinBlockCnt int32

	// Lock-free conjoin observability counters and dedicated mutex for error
	// strings so ConjoinStats() never queues behind |mu|.
	conjoinCompleted atomic.Uint64
	conjoinFailed    atomic.Uint64
	conjoinStatsMu   sync.Mutex
	lastConjoinStage string
	lastConjoinErr   string

	// Table hashes pinned across uncertain manifest directory sync or failed
	// post-publish rebase until durability and in-memory reconciliation succeed.
	// Guarded by |mu|.
	retainedTableHashes  hash.HashSet
	dirSyncUncertain     bool
	needsReconcile       bool
	rootRecoveryPending  bool
	pendingGCSwap        bool
	nextJournalRetireID  uint64
	pendingJournalRetire *pendingJournalRetirement
	// expiredNovelWrites is set when adopting a newer GC generation discards
	// non-empty tables.novel (e.g. via Rebase or background conjoin), so the
	// next Commit surfaces chunks.ErrGCGenerationExpired instead of silently
	// succeeding after dropping uncommitted puts. Guarded by |mu|.
	expiredNovelWrites bool

	// gcSwapCount increments on every local GC swap or adopted external table
	// collection so AddTableFilesToManifest can detect any intervening GC
	// (including same-gcGen swaps or journal retire+recreate cycles) between
	// refCheckAllSources validation and manifest publication. Guarded by |mu|.
	gcSwapCount uint64
	// gcRootMovedByRecovery is set if any path outside Commit's keeper protocol
	// (recovery, rebase, table update, conjoin, or optimistic-lock rebase)
	// moves nbs.upstream.root during an active GC cycle, causing swapTables to
	// abort rather than pairing the newly adopted root with tables copied for
	// an earlier root. Guarded by |mu|.
	gcRootMovedByRecovery bool

	// pendingConjoin records the conjoined table and its source conjoinees
	// when a local conjoin hits an uncertain dir-sync or post-publish rebase
	// failure, so recovery rebase can exempt those exact conjoinees iff the
	// conjoined table actually landed in the reconciled manifest. Guarded by |mu|.
	pendingConjoin *pendingConjoinExempt

	// checkOldGenLocked is installed by GenerationalNBS on newGen so commit,
	// updateManifest (including after waitForGC), and errorIfDangling (before
	// consulting hasCache) verify that oldGen has no pending recovery or unseen
	// swap watermark while holding nbs.mu.
	checkOldGenLocked func() error

	// swapMu serializes table-collection swaps (swapTables / Rebase) on an
	// oldGen store against final validation + manifest publication on its
	// paired newGen store. Global lock order: newGen.mu -> oldGen.swapMu -> oldGen.mu.
	swapMu         sync.RWMutex
	oldGenSwapMu   *sync.RWMutex
	pairedGenStore *NomsBlockStore

	// Number of admitted unlocked prune passes and unlocked detached tableSet
	// closes currently in flight. Guarded by |mu|; Close waits until
	// conjoinOp == nil, activePrunes == 0, and pendingCloses == 0 on
	// conjoinOpCond before releasing manifest/persister locks.
	activePrunes  int
	pendingCloses int

	// Test-only hooks.
	_testRebaseHook               func(specs []tableSpec) error
	_testWithoutNovelHook         func() error
	_testConjoinBeforeCleanupHook func()
	_testSwapTablesWriteHook      func() error
	_testDrainWaitHook            func()
	_testIterationPinnedHook      func()

	stats    *Stats
	memtable *memTable
	// Guarded by |mu|. Notified on gcInProgress and gcOutstandingReads changes.
	// Used to implement |waitForGC|.
	gcCond   *sync.Cond
	hasCache *lru.TwoQueueCache[hash.Hash, struct{}]
	logger   *logrus.Entry

	// keeperFunc is set when |gcInProgress| and appends to the GC sweep queue
	// or blocks on GC finalize
	keeperFunc func(hash.Hash) bool
	upstream   manifestContents
	putCount   atomic.Uint64
	memtableSz uint64

	// Incremented for the duration of every unlocked read: a read
	// which runs against a table set with |mu| released. BeginGC does
	// not install a keeper, and EndGC does not return, while any is in
	// progress.
	outstandingReads int

	// Number of IterateAllChunks and TolerantIterateAllChunks calls which own
	// clones of the chunk sources. Guarded by |mu|. Close waits on
	// conjoinOpCond for there to be none. These are not |outstandingReads|,
	// see beginIteration.
	outstandingIterations int

	// Set while BeginGC is waiting for |outstandingReads| to drain.
	// New reads park instead of starting, so a steady read load cannot
	// keep the drain from reaching zero.
	gcInstallPending bool

	mu sync.RWMutex // protects the current nbs state

	// |true| after BeginGC is called, and false once the corresponding EndGC call returns.
	gcInProgress bool
	gcMode       chunks.GCMode

	// gcCycleCounter is a monotonically increasing counter incremented each
	// time a new GC cycle begins. It allows waitForGC to distinguish
	// between GC cycles and avoid getting trapped across cycle boundaries.
	gcCycleCounter uint64

	fatalBehavior dherrors.FatalBehavior

	// Held for all of Close, so a Close returns only once the store is
	// fully closed. Separate from |mu|, which Close releases while it
	// waits for a conjoin.
	closeMu         sync.Mutex
	closed          bool
	resourcesClosed bool

	staticAccessMode chunks.ExclusiveAccessMode
	staticVersion    string
	loadOnce         sync.Once

	// If loadThunk is passed |false|, it is being called as part
	// of Close(). It should clean up any retained resources,
	// instead of loading the database.
	loadThunk func(ctx context.Context, loadIt bool)
	loadErr   error
	opts      storeOptions
}

func (nbs *NomsBlockStore) PersistGhostHashes(ctx context.Context, refs hash.HashSet) error {
	return fmt.Errorf("runtime error: PersistGhostHashes should never be called on the NomsBlockStore")
}

var _ chunks.TableFileStore = (*NomsBlockStore)(nil)
var _ chunks.ChunkStoreGarbageCollector = (*NomsBlockStore)(nil)

// 20-byte keys, ~2MB of key data.
//
// Likely big enough to keep common top of DAG references in the scan resistant
// portion for most databases.
const hasCacheSize = 100000

type Range struct {
	Offset     uint64
	DictOffset uint64
	Length     uint32
	DictLength uint32
}

func (nbs *NomsBlockStore) ensureLoad(ctx context.Context) error {
	if nbs.loadThunk != nil {
		nbs.loadOnce.Do(func() {
			// Initial lazy open installs this store's first tableSet before any
			// reader can reference it; strip any enclosing active-read tokens so
			// a paired-generation callback cannot poison loadErr with
			// ErrGCGenerationExpired.
			nbs.loadThunk(withoutActiveReadTokens(ctx), true)
		})
	}
	return nbs.loadErr
}

func (nbs *NomsBlockStore) checkNotClosed() error {
	nbs.mu.RLock()
	defer nbs.mu.RUnlock()
	if nbs.closed {
		return chunks.ErrStoreClosed
	}
	return nil
}

// IterateRoots iterates over the in-memory roots tracked by the ChunkJournal, if there is one.
func (nbs *NomsBlockStore) IterateRoots(ctx context.Context, f func(root string, timestamp *time.Time) error) error {
	if err := nbs.ensureLoad(ctx); err != nil {
		return err
	}
	if err := nbs.checkNotClosed(); err != nil {
		return err
	}
	cj := nbs.chunkJournal()
	if cj == nil {
		return nil
	}
	return cj.IterateRoots(f)
}

// ChunkJournal returns the ChunkJournal in use by this NomsBlockStore, or nil if no ChunkJournal is being used.
func (nbs *NomsBlockStore) chunkJournal() *ChunkJournal {
	if cj, ok := nbs.persister.(*ChunkJournal); ok {
		return cj
	}
	return nil
}

func (nbs *NomsBlockStore) ChunkJournalSize(ctx context.Context) (int64, bool, error) {
	if err := nbs.ensureLoad(ctx); err != nil {
		return 0, false, err
	}
	nbs.mu.Lock()
	defer nbs.mu.Unlock()
	if nbs.closed {
		return 0, false, chunks.ErrStoreClosed
	}
	if cj := nbs.chunkJournal(); cj != nil {
		return cj.Size(), true, nil
	}
	return 0, false, nil
}

func (nbs *NomsBlockStore) GetChunkLocationsWithPaths(ctx context.Context, hashes hash.HashSet) (map[string]map[hash.Hash]Range, error) {
	if err := nbs.ensureLoad(ctx); err != nil {
		return nil, err
	}
	valctx.ValidateContext(ctx)
	sourcesToRanges, err := nbs.getChunkLocations(ctx, hashes)
	if err != nil {
		return nil, err
	}

	res := make(map[string]map[hash.Hash]Range, len(sourcesToRanges))
	for csP, ranges := range sourcesToRanges {
		cs := *csP
		res[cs.hash().String()+cs.suffix()] = ranges
		for h := range ranges {
			delete(hashes, h)
		}
	}
	return res, nil
}

func (nbs *NomsBlockStore) getChunkLocations(ctx context.Context, hashes hash.HashSet) (map[*chunkSource]map[hash.Hash]Range, error) {
	fn := func(behavior dherrors.FatalBehavior, css chunkSourceSet, gr []getRecord, ranges map[*chunkSource]map[hash.Hash]Range, keeper keeperF) (gcBehavior, error) {
		for _, cs := range css {
			rng, gcb, err := cs.getRecordRanges(ctx, behavior, gr, keeper)
			if err != nil {
				return gcBehavior_Continue, err
			}
			if gcb != gcBehavior_Continue {
				return gcb, nil
			}
			if len(rng) == 0 {
				continue
			}

			if m, ok := ranges[&cs]; ok {
				for k, v := range rng {
					m[k] = v
				}
			} else {
				ranges[&cs] = rng
			}
		}
		return gcBehavior_Continue, nil
	}

	var tables *tableSet
	defer func() {
		if tables != nil {
			tables.release()
		}
	}()
	var needsContinue bool
	for {
		var keeper keeperF
		var endRead func()
		var cycle uint64
		var behavior dherrors.FatalBehavior
		var loopErr error
		func() {
			nbs.mu.Lock()
			defer nbs.mu.Unlock()
			if err := nbs.waitForGCInstall(ctx); err != nil {
				loopErr = err
				return
			}
			if nbs.closed {
				loopErr = chunks.ErrStoreClosed
				return
			}
			keeper, endRead, cycle = nbs.beginRead()
			behavior = nbs.fatalBehavior
			tables = nbs.tables
			tables.acquire()
		}()
		if loopErr != nil {
			return nil, loopErr
		}

		gr := toGetRecords(hashes)
		ranges := make(map[*chunkSource]map[hash.Hash]Range)

		var err error
		needsContinue, tables, err = func() (bool, *tableSet, error) {
			readBalanced := false
			defer func() {
				if !readBalanced {
					if tables != nil {
						tables.release()
						tables = nil
					}
					nbs.mu.Lock()
					endRead()
					nbs.mu.Unlock()
				}
			}()
			gcb, err := fn(behavior, tables.upstream, gr, ranges, keeper)
			if err != nil || gcb == gcBehavior_Block {
				readBalanced = true
				return nbs.handleUnlockedRead(ctx, gcb, false, endRead, tables, cycle, err)
			}
			gcb, err = fn(behavior, tables.novel, gr, ranges, keeper)
			readBalanced = true
			return nbs.handleUnlockedRead(ctx, gcb, true, endRead, tables, cycle, err)
		}()
		if err != nil {
			return nil, err
		} else if needsContinue {
			continue
		}

		return ranges, nil
	}

}

func (nbs *NomsBlockStore) GetChunkLocations(ctx context.Context, hashes hash.HashSet) (map[hash.Hash]map[hash.Hash]Range, error) {
	if err := nbs.ensureLoad(ctx); err != nil {
		return nil, err
	}
	valctx.ValidateContext(ctx)
	sourcesToRanges, err := nbs.getChunkLocations(ctx, hashes)
	if err != nil {
		return nil, err
	}
	res := make(map[hash.Hash]map[hash.Hash]Range, len(hashes))
	for csP, ranges := range sourcesToRanges {
		cs := *csP
		res[cs.hash()] = ranges
		for h := range ranges {
			delete(hashes, h)
		}
	}
	return res, nil
}

func (nbs *NomsBlockStore) handleUnlockedRead(ctx context.Context, gcb gcBehavior, endReadOnSuccess bool, endRead func(), tables *tableSet, cycle uint64, err error) (bool, *tableSet, error) {
	if err != nil {
		tables.release()
		nbs.mu.Lock()
		endRead()
		nbs.mu.Unlock()
		return false, nil, err
	}
	if gcb == gcBehavior_Block {
		tables.release()
		nbs.mu.Lock()
		endRead()
		err := nbs.waitForGC(ctx, cycle)
		nbs.mu.Unlock()
		return true, nil, err
	} else {
		if endReadOnSuccess {
			tables.release()
			nbs.mu.Lock()
			endRead()
			nbs.mu.Unlock()
			return false, nil, nil
		}
		return false, tables, nil
	}
}

// retireTables drops nbs's reference to |old|, which the caller has just
// swapped out of |nbs.tables| under |nbs.mu|. |then|, if non-nil, runs once the
// sources of |old| are closed, which can be after unlocked reads of it finish.
func (nbs *NomsBlockStore) retireTables(old *tableSet, then func(error)) {
	nbs.pendingTableSetCloses.Add(1)
	old.retire(func(err error) {
		defer nbs.pendingTableSetCloses.Done()
		if then != nil {
			then(err)
		}
	})
}

// ConjoinStatsSnapshot is a point-in-time read-only summary of conjoin
// executions on a NomsBlockStore.
type ConjoinStatsSnapshot struct {
	Completed        uint64
	Failed           uint64
	LastFailureStage string
	LastFailureErr   string
}

// ConjoinStats returns a point-in-time snapshot of conjoin counters and the
// most recent failure without acquiring |nbs.mu|.
func (nbs *NomsBlockStore) ConjoinStats() ConjoinStatsSnapshot {
	nbs.conjoinStatsMu.Lock()
	failed := nbs.conjoinFailed.Load()
	stage := nbs.lastConjoinStage
	errStr := nbs.lastConjoinErr
	nbs.conjoinStatsMu.Unlock()
	return ConjoinStatsSnapshot{
		Completed:        nbs.conjoinCompleted.Load(),
		Failed:           failed,
		LastFailureStage: stage,
		LastFailureErr:   errStr,
	}
}

func (nbs *NomsBlockStore) recordConjoinSuccess() {
	nbs.conjoinCompleted.Add(1)
}

func (nbs *NomsBlockStore) recordConjoinFailure(stage string, err error) {
	nbs.conjoinStatsMu.Lock()
	nbs.conjoinFailed.Add(1)
	nbs.lastConjoinStage = stage
	if err != nil {
		nbs.lastConjoinErr = err.Error()
	} else {
		nbs.lastConjoinErr = ""
	}
	nbs.conjoinStatsMu.Unlock()
}

func (nbs *NomsBlockStore) retainManifestContentsLocked(mc manifestContents) {
	if nbs.retainedTableHashes == nil {
		nbs.retainedTableHashes = make(hash.HashSet)
	}
	addSpecsAndAppendix(nbs.retainedTableHashes, mc)
}

func (nbs *NomsBlockStore) noteManifestUpdateErrorLocked(err error) {
	var dirSyncErr *manifestDirSyncError
	if errors.As(err, &dirSyncErr) {
		nbs.retainManifestContentsLocked(dirSyncErr.prev)
		nbs.retainManifestContentsLocked(dirSyncErr.next)
		nbs.dirSyncUncertain = true
		nbs.needsReconcile = true
		nbs.rootRecoveryPending = true
	}
	var postPubErr *manifestPostPublishError
	if errors.As(err, &postPubErr) {
		nbs.retainManifestContentsLocked(nbs.upstream)
		nbs.retainManifestContentsLocked(postPubErr.next)
		nbs.needsReconcile = true
		nbs.rootRecoveryPending = true
	}
	if cj := nbs.chunkJournal(); cj != nil && (cj.contentsLock() != nbs.upstream.lock || cj.hasPendingReconcile()) {
		nbs.needsReconcile = true
		nbs.rootRecoveryPending = true
	}
}

func (nbs *NomsBlockStore) notePostPublishRebaseFailureLocked(oldUpstream, newUpstream manifestContents) {
	nbs.retainManifestContentsLocked(oldUpstream)
	nbs.retainManifestContentsLocked(newUpstream)
	nbs.needsReconcile = true
	if oldUpstream.root != newUpstream.root {
		nbs.rootRecoveryPending = true
	}
}

func (nbs *NomsBlockStore) rebaseTablesLocked(ctx context.Context, specs []tableSpec, srcs chunkSourceSet, dropNovel bool) (*tableSet, error) {
	if nbs._testRebaseHook != nil {
		if err := nbs._testRebaseHook(specs); err != nil {
			return nil, err
		}
	}
	return nbs.tables.rebaseWithMode(ctx, specs, srcs, nbs.stats, dropNovel)
}

func (nbs *NomsBlockStore) withoutNovelLocked() (*tableSet, error) {
	if nbs._testWithoutNovelHook != nil {
		if err := nbs._testWithoutNovelHook(); err != nil {
			return nil, err
		}
	}
	return nbs.tables.withoutNovel()
}

type pendingConjoinExempt struct {
	conjoined hash.Hash
	sources   hash.HashSet
}

type pendingJournalRetirement struct {
	id         uint64
	fromGCSwap bool
	retire     func(context.Context) error
}

func (nbs *NomsBlockStore) setPendingJournalRetireLocked(retire func(context.Context) error, fromGCSwap bool) uint64 {
	nbs.nextJournalRetireID++
	id := nbs.nextJournalRetireID
	nbs.pendingJournalRetire = &pendingJournalRetirement{
		id:         id,
		fromGCSwap: fromGCSwap,
		retire:     retire,
	}
	return id
}

func conjoinExemptSet(conjoinees []tableSpec) hash.HashSet {
	if len(conjoinees) == 0 {
		return nil
	}
	set := make(hash.HashSet, len(conjoinees))
	for _, s := range conjoinees {
		set.Insert(s.name)
	}
	return set
}

func containsSpec(specs []tableSpec, name hash.Hash) bool {
	for _, s := range specs {
		if s.name == name {
			return true
		}
	}
	return false
}

func specsRemovedExcept(prev, next []tableSpec, exempt hash.HashSet) bool {
	if len(prev) == 0 {
		return false
	}
	nextSet := make(map[hash.Hash]struct{}, len(next))
	for _, s := range next {
		nextSet[s.name] = struct{}{}
	}
	for _, s := range prev {
		if _, ok := nextSet[s.name]; ok {
			continue
		}
		if exempt != nil {
			if _, ok := exempt[s.name]; ok {
				continue
			}
		}
		return true
	}
	return false
}

func specSetMissing(required hash.HashSet, next []tableSpec) bool {
	if len(required) == 0 {
		return false
	}
	nextSet := make(map[hash.Hash]struct{}, len(next))
	for _, s := range next {
		nextSet[s.name] = struct{}{}
	}
	for h := range required {
		if _, ok := nextSet[h]; !ok {
			return true
		}
	}
	return false
}

// isExternalTableCollectionExcept reports whether adopting |next| over |prev|
// reflects a GC generation change or a removal of previously referenced tables
// outside |exempt| (which includes a repeated GC returning to the same gcGen,
// even when followed by intervening table additions or a retrying local conjoin).
func isExternalTableCollectionExcept(prev, next manifestContents, exempt hash.HashSet) bool {
	return next.gcGen != prev.gcGen || specsRemovedExcept(prev.specs, next.specs, exempt)
}

func isExternalTableCollection(prev, next manifestContents) bool {
	return isExternalTableCollectionExcept(prev, next, nil)
}

// installUpstreamLocked installs a rebased tableSet and manifestContents while
// holding nbs.mu. Any GC generation change or removal of previously referenced
// tables outside |exempt| purges hasCache, resets retained memtable presence
// flags, increments gcSwapCount, and flags expiredNovelWrites when non-empty
// novel tables were discarded.
func (nbs *NomsBlockStore) installUpstreamLocked(mc manifestContents, newTables *tableSet, exempt hash.HashSet) *tableSet {
	prev := nbs.upstream
	oldTables := nbs.tables
	nbs.upstream = mc
	nbs.tables = newTables
	if nbs.gcInProgress && mc.root != prev.root {
		nbs.gcRootMovedByRecovery = true
	}
	if isExternalTableCollectionExcept(prev, mc, exempt) {
		nbs.gcSwapCount++
		nbs.hasCache.Purge()
		if nbs.memtable != nil {
			nbs.memtable.resetPresence()
		}
		if len(oldTables.novel) > 0 && len(newTables.novel) == 0 {
			nbs.expiredNovelWrites = true
		}
		if cj := nbs.chunkJournal(); cj != nil && cj.hasUncommitted() {
			nbs.expiredNovelWrites = true
			if derr := cj.discardUncommitted(); derr != nil {
				nbs.needsReconcile = true
			}
		}
	}
	return oldTables
}

// deferCloseTableSetLocked detaches |ts| to be closed after releasing nbs.mu
// (and nbs.swapMu) so waiting on in-flight readers in ts.close() never holds
// a store mutex. Caller must hold nbs.mu.Lock().
func (nbs *NomsBlockStore) deferCloseTableSetLocked(deferred *[]*tableSet, ts *tableSet) {
	if ts == nil {
		return
	}
	nbs.pendingCloses++
	*deferred = append(*deferred, ts)
}

// closeDeferredNowLocked closes every tableSet currently queued in |deferred|
// while nbs.mu is held and nbs.outstandingReads == 0 (guaranteed non-blocking
// because all prior readers have already called tables.release()).
func (nbs *NomsBlockStore) closeDeferredNowLocked(deferred *[]*tableSet) error {
	if deferred == nil || len(*deferred) == 0 {
		return nil
	}
	batch := *deferred
	*deferred = nil
	var err error
	for _, ts := range batch {
		err = errors.Join(err, ts.close())
	}
	nbs.pendingCloses -= len(batch)
	if nbs.pendingCloses == 0 {
		nbs.conjoinOpCond.Broadcast()
	}
	return err
}

// finishDeferredCloses closes every tableSet registered via
// deferCloseTableSetLocked and releases their Close() wait counters.
// Caller must NOT hold nbs.mu or nbs.swapMu.
func (nbs *NomsBlockStore) finishDeferredCloses(deferred []*tableSet) error {
	if len(deferred) == 0 {
		return nil
	}
	var err error
	for _, ts := range deferred {
		err = errors.Join(err, ts.close())
	}
	nbs.mu.Lock()
	nbs.pendingCloses -= len(deferred)
	if nbs.pendingCloses == 0 {
		nbs.conjoinOpCond.Broadcast()
	}
	nbs.mu.Unlock()
	return err
}

// syncLocalManifestDirLocked establishes directory durability for local stores
// while holding nbs.mu (and never ftp.pruneMu).
func (nbs *NomsBlockStore) syncLocalManifestDirLocked(ctx context.Context) error {
	if ftp, ok := nbs.persister.(*fsTablePersister); ok {
		if locker, ok := nbs.manifest.(manifestLocker); ok {
			lm, err := locker.LockManifest(ctx)
			if err != nil {
				return err
			}
			syncErr := syncManifestDir(ftp.dir, "prune")
			unlockErr := lm.unlock()
			return errors.Join(syncErr, unlockErr)
		}
		return syncManifestDir(ftp.dir, "prune")
	}
	if cj := nbs.chunkJournal(); cj != nil {
		return cj.syncDir()
	}
	return nil
}

func (nbs *NomsBlockStore) hasUncertainRecoveryLocked() bool {
	if nbs.dirSyncUncertain || nbs.pendingGCSwap || nbs.pendingJournalRetire != nil {
		return true
	}
	if cj := nbs.chunkJournal(); cj != nil && cj.hasPendingReconcile() {
		return true
	}
	return false
}

func (nbs *NomsBlockStore) hasPendingRecoveryLocked() bool {
	return nbs.needsReconcile || nbs.rootRecoveryPending || nbs.hasUncertainRecoveryLocked()
}

// reconcileBeforeMaintenanceLocked establishes manifest directory durability
// and reconciles stale in-memory table state (including journal backing
// manifest state and interrupted GC swap cleanup) against the on-disk manifest
// before dependent writes or destructive maintenance run. Callers hold nbs.mu
// and must NOT hold ftp.pruneMu (rebase may call ftp.Open which acquires
// ftp.pruneMu.RLock).
func (nbs *NomsBlockStore) reconcileBeforeMaintenanceLocked(ctx context.Context, deferred *[]*tableSet) error {
	return nbs.reconcileLocked(ctx, deferred, false, false)
}

// reconcileBeforeWriteLocked performs recovery before a Put/Commit write and
// returns retryable ErrGCGenerationExpired instead of blocking in
// drainOutstandingReads when active readers exist, avoiding self-deadlock if
// the write runs inside a GetMany callback on this store.
func (nbs *NomsBlockStore) reconcileBeforeWriteLocked(ctx context.Context, deferred *[]*tableSet) error {
	return nbs.reconcileLocked(ctx, deferred, true, false)
}

func (nbs *NomsBlockStore) reconcileLocked(ctx context.Context, deferred *[]*tableSet, failIfReadersActive, deferJournalRetire bool) error {
	if !nbs.hasPendingRecoveryLocked() {
		return nil
	}
	if (failIfReadersActive && nbs.outstandingReads > 0) || nbs.isActiveReadOrPaired(ctx) {
		// Fail fast BEFORE detaching tableSets (which finishDeferredCloses
		// would wait on) or draining readers so a GetMany callback calling
		// Put/Commit never self-deadlocks on its own table reference or read
		// registration.
		return chunks.ErrGCGenerationExpired
	}
	rootBefore := nbs.upstream.root
	for nbs.hasPendingRecoveryLocked() {
		if (failIfReadersActive && nbs.outstandingReads > 0) || nbs.isActiveReadOrPaired(ctx) {
			return chunks.ErrGCGenerationExpired
		}
		if nbs.dirSyncUncertain {
			nbs.rootRecoveryPending = true
			if err := nbs.syncLocalManifestDirLocked(ctx); err != nil {
				return err
			}
			nbs.dirSyncUncertain = false
		}
		var journalReconciled bool
		if cj := nbs.chunkJournal(); cj != nil {
			if cj.hasPendingReconcile() {
				nbs.needsReconcile = true
				nbs.rootRecoveryPending = true
			}
			beforeDiscard := cj.discardCount()
			var retire func(context.Context) error
			var err error
			journalReconciled, retire, err = cj.reconcileBackingManifest(ctx)
			if cj.discardCount() != beforeDiscard {
				nbs.hasCache.Purge()
				if nbs.memtable != nil {
					nbs.memtable.resetPresence()
				}
				if len(nbs.tables.novel) > 0 {
					cleanTables, nerr := nbs.withoutNovelLocked()
					if nerr != nil {
						nbs.needsReconcile = true
						return errors.Join(err, nerr)
					}
					oldTables := nbs.tables
					nbs.tables = cleanTables
					nbs.deferCloseTableSetLocked(deferred, oldTables)
				}
				nbs.expiredNovelWrites = true
			}
			if err != nil {
				return err
			}
			if retire != nil {
				nbs.setPendingJournalRetireLocked(retire, nbs.pendingGCSwap)
			}
		}
		if journalReconciled || nbs.needsReconcile || nbs.rootRecoveryPending || nbs.pendingGCSwap || nbs.pendingJournalRetire != nil {
			prevGCGen := nbs.upstream.gcGen
			if err := nbs.rebase(ctx, deferred); err != nil {
				return err
			}
			if nbs.gcInProgress && nbs.upstream.root != rootBefore {
				nbs.gcRootMovedByRecovery = true
			}
			gcSwapLanded := nbs.pendingGCSwap
			retiringJournal := nbs.pendingJournalRetire != nil
			if gcSwapLanded || retiringJournal || nbs.upstream.gcGen != prevGCGen {
				nbs.hasCache.Purge()
			}
			if gcSwapLanded || retiringJournal {
				if len(nbs.tables.novel) > 0 {
					cleanTables, err := nbs.withoutNovelLocked()
					if err != nil {
						return err
					}
					oldTables := nbs.tables
					nbs.tables = cleanTables
					if !gcSwapLanded {
						nbs.expiredNovelWrites = true
					}
					nbs.deferCloseTableSetLocked(deferred, oldTables)
				}
				if gcSwapLanded {
					nbs.memtable = nil
				} else if nbs.memtable != nil {
					nbs.memtable.resetPresence()
				}
			}
			// Rebase and novel-table cleanup have now satisfied these flags
			// under continuous nbs.mu ownership. Clear them BEFORE
			// drainOutstandingReads can release nbs.mu so a superseded waiter
			// never wipes a newer recovery obligation set while it slept;
			// pendingJournalRetire keeps hasPendingRecoveryLocked() true until
			// retirement finishes.
			nbs.pendingGCSwap = false
			nbs.needsReconcile = false
			nbs.rootRecoveryPending = false
			nbs.retainedTableHashes = nil

			if nbs.pendingJournalRetire != nil {
				if deferJournalRetire {
					// Caller holds swapMu and will drop swapMu, finish deferred
					// tableSet closes, and then drain+retire pendingJournalRetire
					// under nbs.mu alone so swapMu is never held across reader drain.
					// nbs.mu was held continuously since rebase+reconcileBackingManifest,
					// so only the deferred retirement remains.
					return nil
				}
				retireID := nbs.pendingJournalRetire.id
				// Ensure any unlocked reader still referencing the pre-swap
				// tableSet's journalChunkSource completes before closing/unlinking
				// the retiring journal writer.
				if nbs.outstandingReads > 0 {
					if failIfReadersActive {
						return chunks.ErrGCGenerationExpired
					}
					setPending := !nbs.gcInstallPending
					if setPending {
						nbs.gcInstallPending = true
					}
					err := nbs.drainOutstandingReads(ctx)
					if setPending {
						nbs.gcInstallPending = false
						nbs.gcCond.Broadcast()
					}
					if err != nil {
						return err
					}
				}
				if nbs.pendingJournalRetire != nil && nbs.pendingJournalRetire.id == retireID {
					if cerr := nbs.closeDeferredNowLocked(deferred); cerr != nil {
						return cerr
					}
					pending := nbs.pendingJournalRetire
					nbs.pendingJournalRetire = nil
					if err := pending.retire(ctx); err != nil {
						nbs.pendingJournalRetire = pending
						return err
					}
					if cj := nbs.chunkJournal(); cj != nil && cj.consumeRetiringUncommitted() && !pending.fromGCSwap {
						nbs.expiredNovelWrites = true
					}
				}
			}
		} else {
			nbs.retainedTableHashes = nil
		}
	}
	return nil
}

// drainAndRetirePendingJournalLocked drains outstanding reads under nbs.mu
// (with swapMu NOT held) and retires the exact pendingJournalRetirement
// identified by |retireID|. Caller holds nbs.mu.
func (nbs *NomsBlockStore) drainAndRetirePendingJournalLocked(ctx context.Context, retireID uint64) error {
	if retireID == 0 || nbs.pendingJournalRetire == nil || nbs.pendingJournalRetire.id != retireID {
		return nil
	}
	if nbs.outstandingReads > 0 {
		setPending := !nbs.gcInstallPending
		if setPending {
			nbs.gcInstallPending = true
		}
		derr := nbs.drainOutstandingReads(ctx)
		if setPending {
			nbs.gcInstallPending = false
			nbs.gcCond.Broadcast()
		}
		if derr != nil {
			return derr
		}
	}
	if nbs.pendingJournalRetire != nil && nbs.pendingJournalRetire.id == retireID {
		pending := nbs.pendingJournalRetire
		nbs.pendingJournalRetire = nil
		if rerr := pending.retire(ctx); rerr != nil {
			nbs.pendingJournalRetire = pending
			return rerr
		}
		if cj := nbs.chunkJournal(); cj != nil && cj.consumeRetiringUncommitted() && !pending.fromGCSwap {
			nbs.expiredNovelWrites = true
		}
	}
	return nil
}

// cleanupConjoinedSourcesLocked removes obsolete conjoined source files through
// the manifest-locked (or journal-serialized) keep-set + directory-sync path on
// local stores, falling back to |fallback| on non-local persisters.
// Callers hold nbs.mu (order: nbs.mu -> ftp.pruneMu -> {fm.lock | j.manifestMu}).
func (nbs *NomsBlockStore) cleanupConjoinedSourcesLocked(ctx context.Context, sourceFiles []string, fallback cleanupFunc) error {
	if len(sourceFiles) == 0 {
		return nil
	}
	upstream := nbs.upstreamReferencesLocked()
	if ftp, ok := nbs.persister.(*fsTablePersister); ok {
		if locker, ok := nbs.manifest.(manifestLocker); ok {
			lock := func(ctx context.Context) (hash.HashSet, func() error, error) {
				lm, err := locker.LockManifest(ctx)
				if err != nil {
					return nil, nil, err
				}
				referenced := make(hash.HashSet, len(upstream)+len(lm.contents.specs)+len(lm.contents.appendix))
				maps.Copy(referenced, upstream)
				if lm.exists {
					addSpecsAndAppendix(referenced, lm.contents)
				}
				return referenced, lm.unlock, nil
			}
			return ftp.pruneWithKeepers(ctx, sourceFiles, lock)
		}
	}
	if cj := nbs.chunkJournal(); cj != nil {
		return cj.pruneTableFilesWithKeepers(ctx, upstream, sourceFiles)
	}
	if fallback != nil {
		fallback()
	}
	return nil
}

func (nbs *NomsBlockStore) startConjoinIfRequired(ctx context.Context, deferred *[]*tableSet) error {
	if nbs.conjoinOp != nil {
		return nil
	}
	if nbs.hasPendingRecoveryLocked() {
		if err := nbs.reconcileBeforeWriteLocked(ctx, deferred); err != nil {
			nbs.logger.WithError(err).Warn("deferring background conjoin until uncertain manifest state is reconciled")
			return nil
		}
	}
	if nbs.conjoiner.conjoinRequired(nbs.tables) {
		if nbs.conjoinDynamicallyDisabled() {
			nbs.logger.Info("conjoin dynamically disabled. not conjoining.")
			return nil
		}
		nbs.logger.WithField("upstream_len", len(nbs.tables.upstream)).Info("beginning conjoin of database")
		var op = &conjoinOperation{}
		err := op.prepareConjoin(ctx, nbs.conjoiner, nbs.upstream, nbs.tables)
		if errors.Is(err, errConjoinTooLarge) {
			// The store works with more tables than it would like to have. That
			// is no reason to refuse the write which got us here.
			nbs.recordConjoinFailure("prepare", err)
			nbs.logger.WithError(err).Warn("not conjoining, because the tables are too large")
			return nil
		}
		if err != nil {
			return err
		}
		if len(op.conjoinees) < 2 {
			return nil
		}
		nbs.conjoinOp = op
		fatalBehavior := nbs.fatalBehavior
		go func(ctx context.Context) {
			// We use context.Background(), since this context will outlive the caller
			// and it does not access NomsBlockStore storage directly, instead operating
			// only on tablePersister and manifestUpdater.
			err := op.conjoin(ctx, fatalBehavior, nbs.persister, nbs.stats)
			nbs.finalizeConjoin(ctx, err)
		}(context.Background())
	}
	return nil
}

// Called in an asynchronous context from the goroutine that |startConjoinIfRequired| kicks off.
//
// Responsible for calling conjoinOp.updateManifest under lock and dealing with its results.
func (nbs *NomsBlockStore) finalizeConjoin(ctx context.Context, err error) {
	nbs.mu.Lock()
	defer nbs.mu.Unlock()

	defer func() {
		nbs.conjoinOp = nil
		nbs.conjoinOpCond.Broadcast()
	}()

	if err != nil {
		nbs.recordConjoinFailure("conjoin", err)
		nbs.logger.WithError(err).WithField("deferred", true).Warn("background conjoin (compaction) deferred")
		return
	}

	conjoinedSrc := nbs.conjoinOp.conjoinedSrc
	// On successful rebase, this will be cloned. We own closing this copy of it, regardless of the outcome.
	defer conjoinedSrc.close()
	srcs := chunkSourceSet{conjoinedSrc.hash(): conjoinedSrc}

	for nbs.hasPendingRecoveryLocked() {
		var recDeferred []*tableSet
		rerr := nbs.reconcileBeforeMaintenanceLocked(ctx, &recDeferred)
		if len(recDeferred) > 0 {
			nbs.mu.Unlock()
			cerr := nbs.finishDeferredCloses(recDeferred)
			nbs.mu.Lock()
			rerr = errors.Join(rerr, cerr)
		}
		if rerr != nil {
			nbs.recordConjoinFailure("update_manifest", rerr)
			nbs.logger.WithError(rerr).Warn("deferring conjoin finalization until uncertain manifest state is reconciled")
			return
		}
		if nbs.closed {
			return
		}
	}

	newUpstream, cleanup, landed, err := nbs.conjoinOp.updateManifest(ctx, nbs.fatalBehavior, nbs.upstream, nbs.manifest, nbs.stats)
	if err != nil {
		nbs.noteManifestUpdateErrorLocked(err)
		var postPubErr *manifestPostPublishError
		if (nbs.dirSyncUncertain || errors.As(err, &postPubErr)) && !nbs.conjoinOp.conjoined.name.IsEmpty() {
			nbs.pendingConjoin = &pendingConjoinExempt{
				conjoined: nbs.conjoinOp.conjoined.name,
				sources:   conjoinExemptSet(nbs.conjoinOp.conjoinees),
			}
		}
		nbs.recordConjoinFailure("update_manifest", err)
		nbs.logger.WithError(err).Warn("during conjoin, updating database manifest with new table files failed")
		return
	}

	var exempt hash.HashSet
	if landed {
		exempt = conjoinExemptSet(nbs.conjoinOp.conjoinees)
	}
	newTables, err := nbs.rebaseTablesLocked(ctx, newUpstream.specs, srcs, isExternalTableCollectionExcept(nbs.upstream, newUpstream, exempt))
	if err != nil {
		nbs.notePostPublishRebaseFailureLocked(nbs.upstream, newUpstream)
		if landed {
			nbs.pendingConjoin = &pendingConjoinExempt{
				conjoined: nbs.conjoinOp.conjoined.name,
				sources:   exempt,
			}
		}
		nbs.recordConjoinFailure("rebase", err)
		nbs.logger.WithError(err).Warn("during conjoin, updating database with new table files failed")
		return
	}

	oldTables := nbs.installUpstreamLocked(newUpstream, newTables, exempt)
	nbs.pendingConjoin = nil
	nbs.logger.WithField("new_upstream_len", len(nbs.tables.upstream)).Info("conjoin completed successfully")
	var closeBatch []*tableSet
	nbs.deferCloseTableSetLocked(&closeBatch, oldTables)
	nbs.mu.Unlock()
	err = nbs.finishDeferredCloses(closeBatch)
	nbs.pendingTableSetCloses.Wait()
	nbs.mu.Lock()
	if err != nil {
		nbs.recordConjoinFailure("rebase", err)
		nbs.logger.WithError(err).Warn("during conjoin, closing old table files failed with error")
		return
	}

	if landed {
		nbs.recordConjoinSuccess()
		if nbs._testConjoinBeforeCleanupHook != nil {
			nbs._testConjoinBeforeCleanupHook()
		}
		if cerr := nbs.cleanupConjoinedSourcesLocked(ctx, nbs.conjoinOp.sourceFiles, cleanup); cerr != nil {
			nbs.logger.WithError(cerr).Warn("during conjoin, cleaning up old table files failed")
		}
	}
}

func (nbs *NomsBlockStore) UpdateManifest(ctx context.Context, updates map[hash.Hash]uint32) (mi ManifestInfo, err error) {
	if err := nbs.ensureLoad(ctx); err != nil {
		return nil, err
	}
	valctx.ValidateContext(ctx)
	if nbs.isActiveReadOrPaired(ctx) {
		return manifestContents{}, chunks.ErrGCGenerationExpired
	}
	var deferred []*tableSet
	defer func() {
		err = errors.Join(err, nbs.finishDeferredCloses(deferred))
	}()
	nbs.swapMu.Lock()
	defer nbs.swapMu.Unlock()
	sources, err := nbs.openChunkSourcesForManifestUpdateAndRebase(ctx, updates, nil, nil, &deferred)
	if err != nil {
		return manifestContents{}, err
	}
	// If these sources get added to the store, they will get cloned.
	// Either way, we want to close these instances when we are done.
	defer sources.sources.close()
	mi, _, err = nbs.updateManifestAddFiles(ctx, updates, nil, nil, nil, sources.sources, &deferred)
	return mi, err
}

func (nbs *NomsBlockStore) validateIncomingJournalSourceLocked(sources chunkSourceSet) error {
	src, ok := sources[journalAddr]
	if !ok {
		return nil
	}
	jcs, isJCS := src.(journalChunkSource)
	cj := nbs.chunkJournal()
	if !isJCS || cj == nil || !cj.isActiveWriter(jcs.journal) || jcs.journal.committedCount64() == 0 {
		return ErrTableFileNotFound
	}
	return nil
}

// errEmptyTableFile is returned for table files without chunks. A store which has one in
// its manifest cannot commit.
var errEmptyTableFile = errors.New("cannot add a table file without chunks to the manifest")

func (nbs *NomsBlockStore) updateManifestAddFiles(ctx context.Context, updates map[hash.Hash]uint32, appendixOption *ManifestAppendixOption, gcGen *hash.Hash, validatedBaseline *validatedImportBaseline, sources chunkSourceSet, deferred *[]*tableSet) (mi ManifestInfo, gcGenDifferent bool, err error) {
	if nbs.isActiveReadOrPaired(ctx) {
		return manifestContents{}, false, chunks.ErrGCGenerationExpired
	}
	// |updates| has the actual number of chunks of every one of |sources| but the journal.
	for h, count := range updates {
		if count == 0 && !isJournalAddr(h) {
			return manifestContents{}, false, fmt.Errorf("%w: %s", errEmptyTableFile, h.String())
		}
	}
	nbs.mu.Lock()
	defer nbs.mu.Unlock()
	if nbs.closed {
		return manifestContents{}, false, chunks.ErrStoreClosed
	}
	if nbs.hasPendingRecoveryLocked() {
		if err := nbs.reconcileBeforeMaintenanceLocked(ctx, deferred); err != nil {
			return manifestContents{}, false, err
		}
	}

	if err := nbs.validateIncomingJournalSourceLocked(sources); err != nil {
		return manifestContents{}, false, err
	}

	err = nbs.startConjoinIfRequired(ctx, deferred)
	if err != nil {
		return manifestContents{}, false, err
	}
	commit, err := nbs.checkAddedFiles(sources)
	if err != nil {
		return manifestContents{}, false, err
	}
	defer commit(&err, &gcGenDifferent)

	var updatedContents manifestContents
	for {
		if err := nbs.validateIncomingJournalSourceLocked(sources); err != nil {
			return manifestContents{}, false, err
		}
		var oldGenSwapUnlock func()
		if validatedBaseline != nil && validatedBaseline.oldGen != nil {
			og := validatedBaseline.oldGen
			og.swapMu.RLock()
			oldGenSwapUnlock = og.swapMu.RUnlock
		}
		ok, contents, ferr := nbs.manifest.ParseIfExists(ctx, nbs.stats, nil)
		if ferr != nil {
			if oldGenSwapUnlock != nil {
				oldGenSwapUnlock()
			}
			return manifestContents{}, false, ferr
		} else if !ok {
			contents = manifestContents{nbfVers: nbs.upstream.nbfVers}
		}

		if gcGen != nil && *gcGen != contents.gcGen {
			if oldGenSwapUnlock != nil {
				oldGenSwapUnlock()
			}
			return manifestContents{}, true, nil
		}
		if validatedBaseline != nil {
			if og := validatedBaseline.oldGen; og != nil {
				if nbs.gcInProgress && nbs.gcMode == chunks.GCMode_Full {
					oldGenSwapUnlock()
					return manifestContents{}, false, chunks.ErrGCGenerationExpired
				}
				og.mu.RLock()
				oldFullGC := og.gcInProgress
				oldPendingRec := og.hasPendingRecoveryLocked()
				oldChanged := !validatedBaseline.requireEmptyRoot && (og.gcSwapCount != validatedBaseline.oldGenSwapCount ||
					og.upstream.gcGen != validatedBaseline.oldGenGCGen ||
					specSetMissing(validatedBaseline.oldGenSpecs, og.upstream.specs))
				og.mu.RUnlock()
				if oldFullGC {
					oldGenSwapUnlock()
					return manifestContents{}, false, chunks.ErrGCGenerationExpired
				}
				if oldPendingRec || oldChanged {
					oldGenSwapUnlock()
					return manifestContents{}, true, nil
				}
				if !validatedBaseline.requireEmptyRoot {
					oldExists, oldContents, oldErr := og.manifest.ParseIfExists(ctx, og.stats, nil)
					if oldErr != nil {
						oldGenSwapUnlock()
						return manifestContents{}, false, oldErr
					}
					if oldExists && (oldContents.gcGen != validatedBaseline.oldGenGCGen || specSetMissing(validatedBaseline.oldGenSpecs, oldContents.specs)) {
						oldGenSwapUnlock()
						return manifestContents{}, true, nil
					}
				}
			}
			if validatedBaseline.requireEmptyRoot {
				if !contents.root.IsEmpty() {
					if oldGenSwapUnlock != nil {
						oldGenSwapUnlock()
					}
					return manifestContents{}, true, nil
				}
			} else if nbs.gcSwapCount != validatedBaseline.gcSwapCount || specSetMissing(validatedBaseline.specs, contents.specs) {
				if oldGenSwapUnlock != nil {
					oldGenSwapUnlock()
				}
				return manifestContents{}, true, nil
			}
		}

		originalLock := contents.lock
		unrecoverableV5Appendix := contents.unrecoverableV5Appendix
		_, isFileManifest := nbs.manifest.(fileManifest)
		_, isJournalManifest := nbs.manifest.(journalManifestWrapper)
		if !unrecoverableV5Appendix && (isFileManifest || isJournalManifest) && len(contents.appendix) == 0 && len(contents.specs) > 0 && !originalLock.IsEmpty() {
			if recovered, ok := recoverV5Appendix(contents); ok {
				contents.appendix = recovered
			} else if generateLockHash(contents.root, contents.specs, nil, nil) != originalLock {
				unrecoverableV5Appendix = true
			}
		}

		// Behavior:
		// If appendix == nil, we are appending to currSpecs and keeping the current appendix.
		// If *appendix == ManifestAppendixOption_Set, we are setting appendix to updates.
		// If *appendix == ManifestAppendixOption_Append, we are appending updates to appendix.

		currSpecs := contents.getSpecSet()
		currAppendixSpecs := contents.getAppendixSet()
		appendixSpecs := make([]tableSpec, 0)

		hasWork := (appendixOption != nil && *appendixOption == ManifestAppendixOption_Set)
		for h, count := range updates {
			if appendixOption == nil {
				if _, ok := currSpecs[h]; !ok {
					hasWork = true
					contents.specs = append(contents.specs, tableSpec{h, count})
				}
			} else if *appendixOption == ManifestAppendixOption_Set {
				hasWork = true
				appendixSpecs = append(appendixSpecs, tableSpec{h, count})
			} else if *appendixOption == ManifestAppendixOption_Append {
				if _, ok := currAppendixSpecs[h]; !ok {
					hasWork = true
					appendixSpecs = append(appendixSpecs, tableSpec{h, count})
				}
			} else {
				if oldGenSwapUnlock != nil {
					oldGenSwapUnlock()
				}
				return manifestContents{}, false, ErrUnsupportedManifestAppendixOption
			}
		}

		if !hasWork {
			if oldGenSwapUnlock != nil {
				oldGenSwapUnlock()
			}
			// Even though our specs are already in the manifest, our
			// in-memory table set may not include them (e.g. if the NBS
			// was initialized before the manifest was populated by a
			// concurrent writer). Rebase to bring tables in sync.
			if contents.lock != nbs.upstream.lock || contents.gcGen != nbs.upstream.gcGen {
				newTables, rebErr := nbs.tables.rebaseWithMode(ctx, contents.specs, sources, nbs.stats, isExternalTableCollection(nbs.upstream, contents))
				if rebErr != nil {
					if isTableFileNotFound(rebErr) {
						// A concurrent conjoin deleted files
						// between our manifest read and open.
						// Retry from the manifest read.
						continue
					}
					return manifestContents{}, false, rebErr
				}
				oldTables := nbs.installUpstreamLocked(contents, newTables, nil)
				nbs.deferCloseTableSetLocked(deferred, oldTables)
			}
			return contents, false, nil
		}

		if unrecoverableV5Appendix {
			if oldGenSwapUnlock != nil {
				oldGenSwapUnlock()
			}
			return manifestContents{}, false, errors.New("cannot preserve unrecoverable V5 manifest appendix")
		}

		if appendixOption == nil {
			// ensure we don't drop existing appendices
			if contents.appendix != nil && len(contents.appendix) > 0 {
				contents, err = fromManifestAppendixOptionNewContents(contents, contents.appendix, ManifestAppendixOption_Set)
				if err != nil {
					if oldGenSwapUnlock != nil {
						oldGenSwapUnlock()
					}
					return manifestContents{}, false, err
				}
			}
		} else {
			contents, err = fromManifestAppendixOptionNewContents(contents, appendixSpecs, *appendixOption)
			if err != nil {
				if oldGenSwapUnlock != nil {
					oldGenSwapUnlock()
				}
				return manifestContents{}, false, err
			}
		}

		contents.lock = generateLockHash(contents.root, contents.specs, contents.appendix, nil)

		updatedContents, err = nbs.manifest.Update(ctx, nbs.fatalBehavior, originalLock, contents, nbs.stats, nil)
		if oldGenSwapUnlock != nil {
			oldGenSwapUnlock()
		}
		if err != nil {
			nbs.noteManifestUpdateErrorLocked(err)
			return manifestContents{}, false, err
		}

		if updatedContents.lock == contents.lock {
			break
		}
	}

	// Rebase to the updated manifest contents. If a concurrent
	// conjoin in another process deleted files between our manifest
	// update and this rebase, re-read the manifest and retry.
	rebaseContents := updatedContents
	const maxRetries = 5
	for i := 0; ; i++ {
		var newTables *tableSet
		newTables, err = nbs.rebaseTablesLocked(ctx, rebaseContents.specs, sources, isExternalTableCollection(nbs.upstream, rebaseContents))
		if err != nil {
			if isTableFileNotFound(err) && i < maxRetries {
				ok, latest, ferr := nbs.manifest.ParseIfExists(ctx, nbs.stats, nil)
				if ferr != nil {
					nbs.notePostPublishRebaseFailureLocked(nbs.upstream, rebaseContents)
					return manifestContents{}, false, ferr
				}
				if ok {
					rebaseContents = latest
				}
				continue
			}
			nbs.notePostPublishRebaseFailureLocked(nbs.upstream, rebaseContents)
			return manifestContents{}, false, err
		}
		oldTables := nbs.installUpstreamLocked(rebaseContents, newTables, nil)
		nbs.deferCloseTableSetLocked(deferred, oldTables)
		if cj := nbs.chunkJournal(); cj != nil && cj.hasPendingReconcile() {
			if rerr := nbs.reconcileBeforeMaintenanceLocked(ctx, deferred); rerr != nil {
				return manifestContents{}, false, rerr
			}
		}
		return rebaseContents, false, nil
	}
}

func (nbs *NomsBlockStore) UpdateManifestWithAppendix(ctx context.Context, updates map[hash.Hash]uint32, option ManifestAppendixOption) (mi ManifestInfo, err error) {
	if err := nbs.ensureLoad(ctx); err != nil {
		return nil, err
	}
	valctx.ValidateContext(ctx)
	if nbs.isActiveReadOrPaired(ctx) {
		return manifestContents{}, chunks.ErrGCGenerationExpired
	}
	var deferred []*tableSet
	defer func() {
		err = errors.Join(err, nbs.finishDeferredCloses(deferred))
	}()
	nbs.swapMu.Lock()
	defer nbs.swapMu.Unlock()
	sources, err := nbs.openChunkSourcesForManifestUpdateAndRebase(ctx, updates, nil, nil, &deferred)
	if err != nil {
		return manifestContents{}, err
	}
	// If these sources get added to the store, they will get cloned.
	// Either way, we want to close these instances when we are done.
	defer sources.sources.close()
	mi, _, err = nbs.updateManifestAddFiles(ctx, updates, &option, nil, nil, sources.sources, &deferred)
	return mi, err
}

func fromManifestAppendixOptionNewContents(upstream manifestContents, appendixSpecs []tableSpec, option ManifestAppendixOption) (manifestContents, error) {
	contents, upstreamAppendixSpecs := upstream.removeAppendixSpecs()
	switch option {
	case ManifestAppendixOption_Append:
		// Keep contents.specs's leading prefix and contents.appendix in
		// identical order so V5 prefix recovery recognizes appended appendices.
		newAppendixSpecs := make([]tableSpec, 0, len(upstreamAppendixSpecs)+len(appendixSpecs))
		newAppendixSpecs = append(newAppendixSpecs, upstreamAppendixSpecs...)
		newAppendixSpecs = append(newAppendixSpecs, appendixSpecs...)
		contents.appendix = newAppendixSpecs

		specs := make([]tableSpec, 0, len(newAppendixSpecs)+len(contents.specs))
		specs = append(specs, newAppendixSpecs...)
		specs = append(specs, contents.specs...)
		contents.specs = specs

		contents.lock = generateLockHash(contents.root, contents.specs, contents.appendix, nil)
		return contents, nil
	case ManifestAppendixOption_Set:
		if len(appendixSpecs) < 1 {
			return contents, nil
		}

		// append new appendix specs to contents.specs
		// dropping all upstream appendix specs
		specs := append([]tableSpec{}, appendixSpecs...)
		contents.specs = append(specs, contents.specs...)

		// append new appendix specs to contents.appendix
		contents.appendix = append([]tableSpec{}, appendixSpecs...)

		contents.lock = generateLockHash(contents.root, contents.specs, contents.appendix, nil)
		return contents, nil
	default:
		return manifestContents{}, ErrUnsupportedManifestAppendixOption
	}
}

// OverwriteStoreManifest is a low level interface to completely replace the manifest contents
// of |store| with the supplied |root|, |tableFiles| and |appendixTableFiles|. It performs concurrency
// control on the existing |store| manifest, and can fail with |ErrConcurrentManifestWriteDuringOverwrite|
// if the |store|'s view is stale. If contents should be unconditionally replaced without regard for the existing
// contents, run this in a loop, rebasing |store| after each failure.
//
// Regardless of success or failure, |OverwriteStoreManifest| does *not* Rebase the |store|. The persisted
// manifest contents will have been updated, but nothing about the in-memory view of the |store| will reflect
// those updates. If |store| is Rebase'd, then the new upstream contents will be picked up.
//
// Extreme care should be taken when updating manifest contents through this interface. Logic typically
// assumes that stores grow monotonically unless the |gcGen| of a manifest changes. Since this interface
// cannot set |gcGen|, callers must ensure that calls to this function grow the store monotonically.
func OverwriteStoreManifest(ctx context.Context, store *NomsBlockStore, root hash.Hash, tableFiles map[hash.Hash]uint32, appendixTableFiles map[hash.Hash]uint32) (err error) {
	if err := store.ensureLoad(ctx); err != nil {
		return err
	}
	if store.isActiveReadOrPaired(ctx) {
		return chunks.ErrGCGenerationExpired
	}
	var deferred []*tableSet
	defer func() {
		err = errors.Join(err, store.finishDeferredCloses(deferred))
	}()
	store.swapMu.Lock()
	defer store.swapMu.Unlock()
	store.mu.Lock()
	defer store.mu.Unlock()
	callerLock := store.upstream.lock
	if store.hasPendingRecoveryLocked() {
		if err := store.reconcileBeforeMaintenanceLocked(ctx, &deferred); err != nil {
			return err
		}
		if store.upstream.lock != callerLock {
			return ErrConcurrentManifestWriteDuringOverwrite
		}
	}
	if store.gcInProgress && root != store.upstream.root {
		return errors.New("cannot change root via OverwriteStoreManifest while GC is in progress")
	}
	contents := manifestContents{
		root:    root,
		nbfVers: store.upstream.nbfVers,
		gcGen:   store.upstream.gcGen,
	}
	// Appendix table files should come first in specs
	for h, c := range appendixTableFiles {
		s := tableSpec{name: h, chunkCount: c}
		contents.appendix = append(contents.appendix, s)
		contents.specs = append(contents.specs, s)
	}
	for h, c := range tableFiles {
		s := tableSpec{name: h, chunkCount: c}
		contents.specs = append(contents.specs, s)
	}
	contents.lock = generateLockHash(contents.root, contents.specs, contents.appendix, nil)

	cj := store.chunkJournal()
	var beforeDiscard uint64
	if cj != nil {
		beforeDiscard = cj.discardCount()
	}

	updatedContents, err := store.manifest.Update(ctx, store.fatalBehavior, callerLock, contents, store.stats, nil)

	// If manifest.Update accepted callerLock and discarded uncommitted journal
	// spills (even if a later step in manifest.Update failed), invalidate
	// cached presence and novel tables immediately so discarded chunks cannot
	// survive in hasCache. On a stale-lock rejection, journal.Update returns
	// before discarding, leaving pending writes untouched.
	if cj != nil && cj.discardCount() != beforeDiscard {
		store.hasCache.Purge()
		if store.memtable != nil {
			store.memtable.resetPresence()
		}
		if len(store.tables.novel) > 0 {
			cleanTables, nerr := store.withoutNovelLocked()
			if nerr != nil {
				store.needsReconcile = true
				if err != nil {
					return errors.Join(err, nerr)
				}
				return nerr
			}
			oldTables := store.tables
			store.tables = cleanTables
			store.deferCloseTableSetLocked(&deferred, oldTables)
		}
		store.expiredNovelWrites = true
	}

	if err != nil {
		store.noteManifestUpdateErrorLocked(err)
		return err
	}
	if updatedContents.lock != contents.lock {
		return ErrConcurrentManifestWriteDuringOverwrite
	}
	if specsRemovedExcept(store.upstream.specs, contents.specs, nil) {
		store.gcSwapCount++
		store.needsReconcile = true
		store.hasCache.Purge()
		if store.memtable != nil {
			store.memtable.resetPresence()
		}
		if cj != nil && cj.hasUncommitted() {
			store.expiredNovelWrites = true
			if derr := cj.discardUncommitted(); derr != nil {
				return derr
			}
		}
	}
	// We don't update |nbs.upstream| here since the tables have not been rebased
	return nil
}

func NewAWSStore(ctx context.Context, nbfVerStr string, table, ns, bucket string, s3 S3APIV2, ddb DynamoDBAPIV2, memTableSize uint64, q MemoryQuotaProvider, storeOpts ...StoreOption) (*NomsBlockStore, error) {
	readRateLimiter := make(chan struct{}, 32)
	p := &awsTablePersister{
		s3:     s3,
		q:      q,
		rl:     readRateLimiter,
		bucket: bucket,
		ns:     ns,
		limits: awsLimits{defaultS3PartSize, minS3PartSize, maxS3PartSize},
	}
	mm := manifest(newDynamoManifest(table, ns, ddb))
	return newNomsBlockStore(ctx, nbfVerStr, mm, p, q, inlineConjoiner{maxTables: defaultMaxTables}, memTableSize, storeOpts...)
}

// NewGCSStore returns an nbs implementation backed by a GCSBlobstore
func NewGCSStore(ctx context.Context, nbfVerStr string, bucketName, path string, gcs *storage.Client, memTableSize uint64, q MemoryQuotaProvider, storeOpts ...StoreOption) (*NomsBlockStore, error) {
	bs := blobstore.NewGCSBlobstore(gcs, bucketName, path)
	return NewBSStore(ctx, nbfVerStr, bs, memTableSize, q, storeOpts...)
}

// NewGCSStore returns an nbs implementation backed by a GCSBlobstore
func NewOCISStore(ctx context.Context, nbfVerStr string, bucketName, path string, provider common.ConfigurationProvider, client objectstorage.ObjectStorageClient, memTableSize uint64, q MemoryQuotaProvider, storeOpts ...StoreOption) (*NomsBlockStore, error) {
	bs, err := blobstore.NewOCIBlobstore(ctx, provider, client, bucketName, path)
	if err != nil {
		return nil, err
	}

	return NewNoConjoinBSStore(ctx, nbfVerStr, bs, memTableSize, q, storeOpts...)
}

// NewGitStore returns an nbs implementation backed by a GitBlobstore.
func NewGitStore(ctx context.Context, nbfVerStr string, gitDir string, ref string, opts blobstore.GitBlobstoreOptions, memTableSize uint64, q MemoryQuotaProvider, storeOpts ...StoreOption) (*NomsBlockStore, error) {
	// A Git remote may reject large blobs. To keep git-backed remotes broadly usable by default, enable
	// chunked-object writes with a conservative max part size unless the caller explicitly overrides it.
	if opts.MaxPartSize == 0 {
		opts.MaxPartSize = defaultGitBlobstoreMaxPartSize
	}

	bs, err := blobstore.NewGitBlobstoreWithOptions(gitDir, ref, opts)
	if err != nil {
		return nil, err
	}

	mm := manifest(blobstoreManifest{bs})
	p := &singleBlobBSPersister{bs: bs, q: q, blockSize: s3BlockSize}
	return newNomsBlockStore(ctx, nbfVerStr, mm, p, q, inlineConjoiner{maxTables: defaultMaxTables}, memTableSize, storeOpts...)
}

// NewNoConjoinGitStore returns an nbs implementation backed by a GitBlobstore, but disables conjoin.
// This can be useful for deployments where conjoin's table rewrite cost is undesirable.
func NewNoConjoinGitStore(ctx context.Context, nbfVerStr string, gitDir string, ref string, opts blobstore.GitBlobstoreOptions, memTableSize uint64, q MemoryQuotaProvider, storeOpts ...StoreOption) (*NomsBlockStore, error) {
	if opts.MaxPartSize == 0 {
		opts.MaxPartSize = defaultGitBlobstoreMaxPartSize
	}

	bs, err := blobstore.NewGitBlobstoreWithOptions(gitDir, ref, opts)
	if err != nil {
		return nil, err
	}

	mm := manifest(blobstoreManifest{bs})
	p := &noConjoinBlobstorePersister{bs: bs, q: q, blockSize: s3BlockSize}
	return newNomsBlockStore(ctx, nbfVerStr, mm, p, q, noopConjoiner{}, memTableSize, storeOpts...)
}

// NewBSStore returns an nbs implementation backed by a Blobstore
func NewBSStore(ctx context.Context, nbfVerStr string, bs blobstore.Blobstore, memTableSize uint64, q MemoryQuotaProvider, storeOpts ...StoreOption) (*NomsBlockStore, error) {
	mm := manifest(blobstoreManifest{bs})

	p := &blobstorePersister{bs: bs, q: q, blockSize: s3BlockSize}
	return newNomsBlockStore(ctx, nbfVerStr, mm, p, q, inlineConjoiner{maxTables: defaultMaxTables}, memTableSize, storeOpts...)
}

// NewNoConjoinBSStore returns a nbs implementation backed by a Blobstore
func NewNoConjoinBSStore(ctx context.Context, nbfVerStr string, bs blobstore.Blobstore, memTableSize uint64, q MemoryQuotaProvider, storeOpts ...StoreOption) (*NomsBlockStore, error) {
	mm := manifest(blobstoreManifest{bs})

	p := &noConjoinBlobstorePersister{bs: bs, q: q, blockSize: s3BlockSize}
	return newNomsBlockStore(ctx, nbfVerStr, mm, p, q, noopConjoiner{}, memTableSize, storeOpts...)
}

func NewLocalStore(ctx context.Context, nbfVerStr string, dir string, memTableSize uint64, q MemoryQuotaProvider, mmapArchiveIndexes bool, storeOpts ...StoreOption) (*NomsBlockStore, error) {
	return newLocalStore(ctx, nbfVerStr, dir, memTableSize, inlineConjoiner{maxTables: defaultMaxTables}, q, mmapArchiveIndexes, storeOpts...)
}

// NewLocalStoreWithMaxTables creates a local-filesystem NomsBlockStore with an
// explicit background-conjoin table-count threshold. maxTables must be at least 2.
func NewLocalStoreWithMaxTables(ctx context.Context, nbfVerStr string, dir string, memTableSize uint64, maxTables int, q MemoryQuotaProvider, mmapArchiveIndexes bool, storeOpts ...StoreOption) (*NomsBlockStore, error) {
	return NewLocalStoreWithConjoinLimits(ctx, nbfVerStr, dir, memTableSize, maxTables, 0, q, mmapArchiveIndexes, storeOpts...)
}

// NewLocalStoreWithConjoinLimits is NewLocalStoreWithMaxTables with a limit on
// how large background conjoins may get. Files are not added to a conjoin which
// would take it past maxConjoinChunks chunks, unless that is needed to get the
// number of table files back down to maxTables, or to have two files to conjoin.
// A maxConjoinChunks of 0 means there is no limit.
func NewLocalStoreWithConjoinLimits(ctx context.Context, nbfVerStr string, dir string, memTableSize uint64, maxTables int, maxConjoinChunks uint64, q MemoryQuotaProvider, mmapArchiveIndexes bool, storeOpts ...StoreOption) (*NomsBlockStore, error) {
	if maxTables < 2 {
		return nil, fmt.Errorf("invalid maxTables %d: must be at least 2", maxTables)
	}
	c := inlineConjoiner{maxTables: maxTables, maxChunks: maxConjoinChunks}
	return newLocalStore(ctx, nbfVerStr, dir, memTableSize, c, q, mmapArchiveIndexes, storeOpts...)
}

func newLocalStore(ctx context.Context, nbfVerStr string, dir string, memTableSize uint64, c conjoinStrategy, q MemoryQuotaProvider, mmapArchiveIndexes bool, storeOpts ...StoreOption) (*NomsBlockStore, error) {
	if err := checkDir(dir); err != nil {
		return nil, err
	}
	ok, err := fileExists(filepath.Join(dir, chunkJournalAddr))
	if err != nil {
		return nil, err
	} else if ok {
		return nil, fmt.Errorf("cannot create NBS store for directory containing chunk journal: %s", dir)
	}

	m, err := getFileManifest(ctx, dir)
	if err != nil {
		return nil, err
	}
	p := newFSTablePersister(dir, q, mmapArchiveIndexes)

	return newNomsBlockStore(ctx, nbfVerStr, m, p, q, c, memTableSize, storeOpts...)
}

func NewLocalJournalingStore(ctx context.Context, nbfVers, dir string, q MemoryQuotaProvider, mmapArchiveIndexes bool, warningsCb func(error), storeOpts ...StoreOption) (*NomsBlockStore, error) {
	return NewLocalJournalingStoreWithOptions(ctx, nbfVers, dir, q, mmapArchiveIndexes, warningsCb, JournalingStoreOptions{}, storeOpts...)
}

// JournalingStoreOptions controls behavior of local journaling store creation.
type JournalingStoreOptions struct {
	// FailOnLockTimeout returns an error if the exclusive journal manifest lock cannot be acquired
	// within Dolt's internal lock timeout, instead of falling back to opening in read-only mode.
	FailOnLockTimeout bool

	// If true, instead of waiting a short time to try to acquire the lock, proceed immediately
	// as soon as the lock acquire has failed. This is useful to Dolt if some databases have
	// already been loaded in ExclusiveAccessMode_ReadOnly and there is no real reason to wait
	// around trying to get Exclusive mode if you fail on the first non-blocking flock call.
	SkipLockFileTimeout bool
}

func NewLocalJournalingStoreWithOptions(ctx context.Context, nbfVers, dir string, q MemoryQuotaProvider, mmapArchiveIndexes bool, warningsCb func(error), opts JournalingStoreOptions, storeOpts ...StoreOption) (*NomsBlockStore, error) {
	if err := checkDir(dir); err != nil {
		return nil, err
	}

	timeout := lockFileTimeout
	if opts.SkipLockFileTimeout {
		timeout = 0
	}
	lock, staticAccessMode, err := newJournalLock(dir, timeout, opts.FailOnLockTimeout)
	if err != nil {
		return nil, err
	}

	nbs, err := newEmptyNomsBlockStore(defaultMemTableSize)
	if err != nil {
		if lock != nil {
			lock.Unlock()
			lock.Close()
		}
		return nil, err
	}
	nbs.staticAccessMode = staticAccessMode
	nbs.staticVersion = constants.FormatDoltString
	nbs.applyOptions(storeOpts)
	if nbfVers, err = nbs.journalFormat(dir, nbfVers); err != nil {
		if lock != nil {
			lock.Unlock()
			lock.Close()
		}
		return nil, err
	}
	nbs.loadThunk = func(ctx context.Context, loadIt bool) {
		if loadIt == false {
			if lock != nil {
				lock.Unlock()
				lock.Close()
			}
			return
		}
		m, err := newJournalManifest(ctx, dir, lock)
		if err != nil {
			nbs.loadErr = err
			if lock != nil {
				lock.Unlock()
				lock.Close()
			}
			return
		}
		p := newFSTablePersister(dir, q, mmapArchiveIndexes).(*fsTablePersister)
		nbs.configurePersister(p)

		// The NomsBlockStore is not constructed yet, so bootstrapping errors should fail store
		// creation rather than crash the process. Callers configure crash behavior afterwards
		// via SetFatalBehavior.
		journal, err := newChunkJournal(ctx, nbfVers, dir, m, p, dherrors.FatalBehaviorError, warningsCb)
		if err != nil {
			// *journalManifest exclusively owns the lock, if any, at this point.
			m.Close()
			nbs.loadErr = err
			return
		}

		// |journal| serves as both the tablePersister and (wrapped) the manifest.
		// The wrapper keeps the two roles' Close paths distinct: the persister path
		// closes the journal writer, while the manifest path releases the backing
		// manifest's file lock.
		mm := manifest(journalManifestWrapper{journal: journal})
		c := journalConjoiner{child: inlineConjoiner{maxTables: defaultMaxTables}}

		nbs.manifest = mm
		nbs.persister = journal
		nbs.conjoiner = c
		nbs.tables = newTableSet(journal, q)
		nbs.upstream = manifestContents{nbfVers: nbfVers}

		var initDeferred []*tableSet
		if err = nbs.rebase(ctx, &initDeferred); err != nil {
			err = errors.Join(err, nbs.finishDeferredCloses(initDeferred))
			journal.Close()
			mm.Close()
			nbs.loadErr = err
			return
		}
		if err = nbs.finishDeferredCloses(initDeferred); err != nil {
			journal.Close()
			mm.Close()
			nbs.loadErr = err
			return
		}
	}

	return nbs, nil
}

func checkDir(dir string) error {
	stat, err := os.Stat(dir)
	if err != nil {
		return err
	}
	if !stat.IsDir() {
		return fmt.Errorf("path is not a directory: %s", dir)
	}
	return nil
}

func newEmptyNomsBlockStore(memTableSize uint64) (*NomsBlockStore, error) {
	if memTableSize == 0 {
		memTableSize = defaultMemTableSize
	}
	hasCache, err := lru.New2Q[hash.Hash, struct{}](hasCacheSize)
	if err != nil {
		return nil, err
	}
	nbs := &NomsBlockStore{
		memtableSz: memTableSize,
		hasCache:   hasCache,
		stats:      NewStats(),
		logger:     logrus.StandardLogger().WithField("pkg", "store.noms"),
	}
	nbs.gcCond = sync.NewCond(&nbs.mu)
	nbs.conjoinOpCond = sync.NewCond(&nbs.mu)
	return nbs, nil
}

func newNomsBlockStore(ctx context.Context, nbfVerStr string, m manifest, p tablePersister, q MemoryQuotaProvider, c conjoinStrategy, memTableSize uint64, storeOpts ...StoreOption) (*NomsBlockStore, error) {
	nbs, err := newEmptyNomsBlockStore(memTableSize)
	if err != nil {
		if p != nil {
			_ = p.Close()
		}
		if m != nil {
			_ = m.Close()
		}
		return nil, err
	}

	nbs.manifest = m
	nbs.persister = p
	nbs.conjoiner = c
	nbs.tables = newTableSet(p, q)
	nbs.upstream = manifestContents{nbfVers: nbfVerStr}
	nbs.applyOptions(storeOpts)

	t1 := time.Now()
	defer nbs.stats.OpenLatency.SampleTimeSince(t1)

	var initDeferred []*tableSet
	if err = nbs.rebase(ctx, &initDeferred); err != nil {
		err = errors.Join(err, nbs.finishDeferredCloses(initDeferred))
		if p != nil {
			_ = p.Close()
		}
		if m != nil {
			_ = m.Close()
		}
		_ = nbs.tables.close()
		return nil, err
	}
	if err = nbs.finishDeferredCloses(initDeferred); err != nil {
		if p != nil {
			_ = p.Close()
		}
		if m != nil {
			_ = m.Close()
		}
		_ = nbs.tables.close()
		return nil, err
	}

	return nbs, nil
}

// isTableFileNotFound returns true if the error indicates a table file
// could not be opened because it no longer exists on disk. This can
// happen when a concurrent process (e.g. a push to a file remote)
// conjoins and cleans up table files between our manifest read and
// our attempt to open them.
func isTableFileNotFound(err error) bool {
	return errors.Is(err, ErrTableFileNotFound) || os.IsNotExist(err)
}

// Sets logging fields for the logger used by this store.
func (nbs *NomsBlockStore) AppendLoggerFields(fields logrus.Fields) {
	nbs.logger = nbs.logger.WithFields(fields)
}

func (nbs *NomsBlockStore) SetFatalBehavior(behavior dherrors.FatalBehavior) {
	nbs.mu.Lock()
	defer nbs.mu.Unlock()
	nbs.fatalBehavior = behavior
}

// waitForGC blocks until the GC cycle identified by |cycle| completes or
// a new cycle begins. Called with nbs.mu held. The caller must pass the
// value of nbs.gcCycleCounter that was current when the keeper rejected
// the operation. This prevents a goroutine from being trapped across GC
// cycle boundaries: if a new cycle starts before the goroutine
// reacquires nbs.mu, it will observe gcCycleCounter != cycle and return
// immediately, allowing the caller to re-evaluate the new cycle's
// keeper.
type activeReadTokensKey struct{}

// activeReadToken tracks the lifetime of a single admitted unlocked read
// registration (beginRead..endRead) so a callback context can never outlive
// its own read registration or bypass gcInstallPending after the read ends.
type activeReadToken struct {
	store  *NomsBlockStore
	active atomic.Bool
}

func withActiveReadToken(ctx context.Context, tok *activeReadToken) context.Context {
	prev, _ := ctx.Value(activeReadTokensKey{}).([]*activeReadToken)
	next := make([]*activeReadToken, len(prev)+1)
	copy(next, prev)
	next[len(prev)] = tok
	return context.WithValue(ctx, activeReadTokensKey{}, next)
}

func withoutActiveReadTokens(ctx context.Context) context.Context {
	if ctx == nil || ctx.Value(activeReadTokensKey{}) == nil {
		return ctx
	}
	return context.WithValue(ctx, activeReadTokensKey{}, ([]*activeReadToken)(nil))
}

func (nbs *NomsBlockStore) isActiveRead(ctx context.Context) bool {
	if ctx == nil || nbs == nil {
		return false
	}
	tokens, _ := ctx.Value(activeReadTokensKey{}).([]*activeReadToken)
	for _, tok := range tokens {
		if tok.store == nbs && tok.active.Load() {
			return true
		}
	}
	return false
}

// isActiveReadOrPaired reports whether |ctx| is currently executing inside an
// admitted unlocked read callback on |nbs| or on its paired generation store.
func (nbs *NomsBlockStore) isActiveReadOrPaired(ctx context.Context) bool {
	return nbs.isActiveRead(ctx) || (nbs.pairedGenStore != nil && nbs.pairedGenStore.isActiveRead(ctx))
}

func (nbs *NomsBlockStore) waitForGC(ctx context.Context, cycle uint64) error {
	if !nbs.gcInProgress || nbs.gcCycleCounter != cycle {
		return ctx.Err()
	}
	// If this call was issued from inside an admitted unlocked read callback
	// on this store or on its paired generation (in either default-mode
	// promotion or full GC), waiting for EndGC can deadlock with EndGC,
	// swapTables, or AddChunksToStore draining that callback's read
	// registration or table reference; return retryable ErrGCGenerationExpired
	// instead. Independent goroutines wait until EndGC as required.
	if nbs.isActiveReadOrPaired(ctx) {
		return chunks.ErrGCGenerationExpired
	}
	defer nbs.broadcastOnCancel(ctx)()
	for nbs.gcInProgress && nbs.gcCycleCounter == cycle && ctx.Err() == nil {
		nbs.gcCond.Wait()
	}
	return ctx.Err()
}

// broadcastOnCancel broadcasts |nbs.gcCond| when |ctx| is cancelled. A
// sync.Cond wait cannot select on a context, so without this a wait
// whose predicate includes |ctx.Err()| sleeps until something else
// broadcasts.
//
// The broadcast takes |nbs.mu| so that it cannot land between a waiter
// checking its predicate and its call to Wait, where it would find
// nobody parked and be lost.
//
// The returned func ends the watch. It does not wait for a broadcast
// already in progress, so it is safe to call with |nbs.mu| held.
func (nbs *NomsBlockStore) broadcastOnCancel(ctx context.Context) func() bool {
	return context.AfterFunc(ctx, func() {
		nbs.mu.Lock()
		defer nbs.mu.Unlock()
		nbs.gcCond.Broadcast()
	})
}

func (nbs *NomsBlockStore) Put(ctx context.Context, c chunks.Chunk, getAddrs chunks.InsertAddrsCurry) error {
	if err := nbs.ensureLoad(ctx); err != nil {
		return err
	}
	valctx.ValidateContext(ctx)
	return nbs.putChunk(ctx, c, getAddrs, nbs.refCheck)
}

func (nbs *NomsBlockStore) putChunk(ctx context.Context, c chunks.Chunk, getAddrs chunks.InsertAddrsCurry, checker refCheck) error {
	t1 := time.Now()

	success, err := nbs.addChunk(ctx, c, getAddrs, checker)
	if err != nil {
		return err
	} else if !success {
		return errors.New("failed to add chunk")
	}
	nbs.putCount.Add(1)

	nbs.stats.PutLatency.SampleTimeSince(t1)

	return nil
}

// When we have chunks with dangling references in our memtable, we have to
// throw away the entire memtable.
func (nbs *NomsBlockStore) handlePossibleDanglingRefError(err error) {
	if errors.Is(err, ErrDanglingRef) {
		nbs.memtable = nil
	}
}

// Writes to a Dolt database typically involve mutating some tuple maps and
// then mutating the top-level address map which points to all the branch heads
// and working sets. Each internal node of the address map can have many
// references and many of them typically change quite slowly. We keep a cache
// of recently written references which we know are in the database so that we
// don't have to check the table file indexes for these  chunks when we write
// references to them again in the near future.
//
// This cache needs to be treated in a principled manner. The integrity checks
// that we run against the a set of chunks we are attempting to write consider
// the to-be-written chunks themselves as also being in the database. This is
// correct, assuming that all the chunks are written at the same time. However,
// we should not add the results of those presence checks to the cache until
// those chunks actually land in the database.
func (nbs *NomsBlockStore) addPendingRefsToHasCache() {
	for _, e := range nbs.memtable.pendingRefs {
		if e.has {
			nbs.hasCache.Add(*e.a, struct{}{})
		}
	}
}

func (nbs *NomsBlockStore) addChunk(ctx context.Context, ch chunks.Chunk, getAddrs chunks.InsertAddrsCurry, checker refCheck) (added bool, err error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := nbs.checkWrite(); err != nil {
		return false, err
	}
	// It would have to be compressed to get it out of the memtable again.
	if err := checkSnappyRecordLength(uint64(len(ch.Data()))); err != nil {
		return false, err
	}
	var deferred []*tableSet
	defer func() {
		err = errors.Join(err, nbs.finishDeferredCloses(deferred))
	}()
	nbs.mu.Lock()
	defer nbs.mu.Unlock()

	retry := true
	var addChunkRes addChunkResult
	for retry {
		retry = false
		if nbs.hasPendingRecoveryLocked() {
			if err := nbs.reconcileBeforeWriteLocked(ctx, &deferred); err != nil {
				return false, err
			}
		}
		if nbs.memtable == nil {
			nbs.memtable = newMemTable(nbs.memtableSz)
		}

		addChunkRes = nbs.memtable.addChunk(ch.Hash(), ch.Data())
		if addChunkRes == chunkNotAdded {
			if err := nbs.ensurePreservableV5AppendixLocked(); err != nil {
				return false, err
			}
			ts, gcb, err := nbs.tables.append(ctx, nbs.fatalBehavior, nbs.memtable, checker, nbs.keeperFunc, nbs.hasCache, nbs.stats)
			if err != nil {
				nbs.handlePossibleDanglingRefError(err)
				return false, err
			}
			if gcb == gcBehavior_Block {
				retry = true
				if err := nbs.waitForGC(ctx, nbs.gcCycleCounter); err != nil {
					return false, err
				}
				continue
			}
			nbs.addPendingRefsToHasCache()
			nbs.tables = ts
			nbs.memtable = newMemTable(nbs.memtableSz)
			addChunkRes = nbs.memtable.addChunk(ch.Hash(), ch.Data())
		}
		if addChunkRes == chunkAdded {
			nbs.memtable.addGetChildRefs(getAddrs(ch))
		}
		if addChunkRes == chunkAdded || addChunkRes == chunkExists {
			if nbs.keeperFunc != nil && nbs.keeperFunc(ch.Hash()) {
				retry = true
				if err := nbs.waitForGC(ctx, nbs.gcCycleCounter); err != nil {
					return false, err
				}
				continue
			}
		}
	}

	return addChunkRes == chunkAdded || addChunkRes == chunkExists, nil
}

// refCheck checks that no dangling references are being committed.
type refCheck func(reqs []hasRecord) (hash.HashSet, error)

func (nbs *NomsBlockStore) errorIfDangling(root hash.Hash, checker refCheck) error {
	if !root.IsEmpty() {
		if nbs.checkOldGenLocked != nil {
			if err := nbs.checkOldGenLocked(); err != nil {
				return err
			}
		}
		if _, ok := nbs.hasCache.Get(root); !ok {
			var hr [1]hasRecord
			hr[0].a = &root
			hr[0].prefix = root.Prefix()
			absent, err := checker(hr[:])
			if err != nil {
				return err
			} else if absent.Size() > 0 {
				return fmt.Errorf("%w: found dangling references to %s", ErrDanglingRef, absent.String())
			}
			nbs.hasCache.Add(root, struct{}{})
		}
	}
	return nil
}

func (nbs *NomsBlockStore) Get(ctx context.Context, h hash.Hash) (chunks.Chunk, error) {
	if err := nbs.ensureLoad(ctx); err != nil {
		return chunks.Chunk{}, err
	}
	valctx.ValidateContext(ctx)
	ctx, span := tracer.Start(ctx, "nbs.Get")
	defer span.End()

	t1 := time.Now()
	defer func() {
		nbs.stats.GetLatency.SampleTimeSince(t1)
		nbs.stats.ChunksPerGet.Sample(1)
	}()

	var tables *tableSet
	defer func() {
		if tables != nil {
			tables.release()
		}
	}()
	var needsContinue bool
	for {
		var memData []byte
		var keeper keeperF
		var endRead func()
		var cycle uint64
		var loopErr error
		var shouldContinue bool
		var memFound bool

		func() {
			nbs.mu.Lock()
			defer nbs.mu.Unlock()
			if err := nbs.waitForGCInstall(ctx); err != nil {
				loopErr = err
				return
			}
			if nbs.closed {
				loopErr = chunks.ErrStoreClosed
				return
			}
			if nbs.memtable != nil {
				data, gcb, err := nbs.memtable.get(ctx, h, nbs.keeperFunc, nbs.stats)
				if err != nil {
					loopErr = err
					return
				}
				if gcb == gcBehavior_Block {
					if err := nbs.waitForGC(ctx, nbs.gcCycleCounter); err != nil {
						loopErr = err
						return
					}
					shouldContinue = true
					return
				}
				if data != nil {
					memData = data
					memFound = true
					return
				}
			}
			keeper, endRead, cycle = nbs.beginRead()
			tables = nbs.tables
			tables.acquire()
		}()
		if loopErr != nil {
			return chunks.EmptyChunk, loopErr
		}
		if shouldContinue {
			continue
		}
		if memFound {
			return chunks.NewChunkWithHash(h, memData), nil
		}

		var data []byte
		var err error
		needsContinue, tables, err = func() (bool, *tableSet, error) {
			readBalanced := false
			defer func() {
				if !readBalanced {
					if tables != nil {
						tables.release()
						tables = nil
					}
					nbs.mu.Lock()
					endRead()
					nbs.mu.Unlock()
				}
			}()
			var gcb gcBehavior
			data, gcb, err = tables.get(ctx, h, keeper, nbs.stats)
			readBalanced = true
			return nbs.handleUnlockedRead(ctx, gcb, true, endRead, tables, cycle, err)
		}()
		if err != nil {
			return chunks.EmptyChunk, err
		}
		if needsContinue {
			continue
		}

		if data != nil {
			return chunks.NewChunkWithHash(h, data), nil
		}
		return chunks.EmptyChunk, nil
	}
}

func (nbs *NomsBlockStore) GetMany(ctx context.Context, hashes hash.HashSet, found func(context.Context, *chunks.Chunk)) error {
	if err := nbs.ensureLoad(ctx); err != nil {
		return err
	}
	valctx.ValidateContext(ctx)
	ctx, span := tracer.Start(ctx, "nbs.GetMany", trace.WithAttributes(attribute.Int("num_hashes", len(hashes))))
	defer span.End()
	return nbs.getManyWithFunc(ctx, hashes, gcDependencyMode_TakeDependency,
		func(ctx context.Context, cr chunkReader, eg *errgroup.Group, reqs []getRecord, keeper keeperF, stats *Stats) (bool, gcBehavior, error) {
			return cr.getMany(ctx, eg, reqs, found, keeper, nbs.stats)
		},
		func(ctx context.Context, hits []chunks.Chunk) error {
			for i := range hits {
				c := hits[i]
				found(ctx, &c)
			}
			return nil
		},
	)
}

func (nbs *NomsBlockStore) GetManyCompressed(ctx context.Context, hashes hash.HashSet, found func(context.Context, ToChunker)) error {
	if err := nbs.ensureLoad(ctx); err != nil {
		return err
	}
	valctx.ValidateContext(ctx)
	return nbs.getManyCompressed(ctx, hashes, found, gcDependencyMode_TakeDependency)
}

func (nbs *NomsBlockStore) getManyCompressed(ctx context.Context, hashes hash.HashSet, found func(context.Context, ToChunker), gcDepMode gcDependencyMode) error {
	ctx, span := tracer.Start(ctx, "nbs.GetManyCompressed", trace.WithAttributes(attribute.Int("num_hashes", len(hashes))))
	defer span.End()
	return nbs.getManyWithFunc(ctx, hashes, gcDepMode,
		func(ctx context.Context, cr chunkReader, eg *errgroup.Group, reqs []getRecord, keeper keeperF, stats *Stats) (bool, gcBehavior, error) {
			return cr.getManyCompressed(ctx, eg, reqs, found, keeper, nbs.stats)
		},
		func(ctx context.Context, hits []chunks.Chunk) error {
			for i := range hits {
				cc, err := chunkToCompressedChunk(hits[i])
				if err != nil {
					return err
				}
				found(ctx, cc)
			}
			return nil
		},
	)
}

func (nbs *NomsBlockStore) getManyWithFunc(
	ctx context.Context,
	hashes hash.HashSet,
	gcDepMode gcDependencyMode,
	getManyFunc func(ctx context.Context, cr chunkReader, eg *errgroup.Group, reqs []getRecord, keeper keeperF, stats *Stats) (bool, gcBehavior, error),
	deliverMemHits func(ctx context.Context, hits []chunks.Chunk) error,
) error {
	// GenerationalNBS gets here without going through a method which does this.
	if err := nbs.ensureLoad(ctx); err != nil {
		return err
	}
	if len(hashes) == 0 {
		return nil
	}

	t1 := time.Now()
	defer func() {
		nbs.stats.GetLatency.SampleTimeSince(t1)
		nbs.stats.ChunksPerGet.Sample(uint64(len(hashes)))
	}()

	reqs := toGetRecords(hashes)

	var tables *tableSet
	defer func() {
		if tables != nil {
			tables.release()
		}
	}()
	var needsContinue bool
	// How many reads run at once bounds how many read buffers are live. GC walks
	// the whole store and has nobody waiting on it, so it gets fewer.
	const ioParallelism = 16
	const gcIOParallelism = 4
	readLimit := ioParallelism
	if gcDepMode == gcDependencyMode_NoDependency {
		readLimit = gcIOParallelism
	}
	for {
		var memHits []chunks.Chunk
		remaining := true
		var keeper keeperF
		var endRead func()
		var cycle uint64
		var readToken *activeReadToken
		var loopErr error
		var shouldContinue bool
		var done bool

		// Scope the locked memtable/keeper scan with defer nbs.mu.Unlock() so
		// a recovered keeper panic never strands nbs.mu.
		func() {
			nbs.mu.Lock()
			defer nbs.mu.Unlock()
			if err := nbs.waitForGCInstall(ctx); err != nil {
				loopErr = err
				return
			}
			if nbs.closed {
				loopErr = chunks.ErrStoreClosed
				return
			}
			if nbs.memtable != nil {
				mk := nbs.keeperFunc
				mc := nbs.gcCycleCounter
				if gcDepMode == gcDependencyMode_NoDependency {
					mk = nil
				}
				var gcb gcBehavior
				memHits, remaining, gcb = nbs.memtable.getManyHits(reqs, mk)
				if gcb == gcBehavior_Block {
					if err := nbs.waitForGC(ctx, mc); err != nil {
						loopErr = err
						return
					}
					shouldContinue = true
					return
				}
				if !remaining && len(memHits) == 0 {
					done = true
					return
				}
			}
			// Register the unlocked read BEFORE releasing nbs.mu so both
			// unlocked memtable callback delivery and table reads respect the
			// BeginGC/EndGC read barrier without holding nbs.mu across callbacks.
			// |readToken| is automatically invalidated inside |endRead| under
			// nbs.mu before outstandingReads decrements.
			keeper, endRead, cycle, readToken = nbs.beginReadWithToken()
			if gcDepMode == gcDependencyMode_NoDependency {
				keeper = nil
			}
			if remaining {
				tables = nbs.tables
				tables.acquire()
			}
		}()
		if loopErr != nil {
			return loopErr
		}
		if shouldContinue {
			continue
		}
		if done {
			return nil
		}

		cbCtx := withActiveReadToken(ctx, readToken)
		var err error
		needsContinue, tables, err = func() (bool, *tableSet, error) {
			readBalanced := false
			defer func() {
				if !readBalanced {
					if tables != nil {
						tables.release()
						tables = nil
					}
					nbs.mu.Lock()
					endRead()
					nbs.mu.Unlock()
				}
			}()
			if len(memHits) > 0 {
				// Unless this succeeds, the deferred func above ends the read.
				if err := deliverMemHits(cbCtx, memHits); err != nil {
					return false, nil, err
				}
			}
			if !remaining {
				readBalanced = true
				nbs.mu.Lock()
				endRead()
				nbs.mu.Unlock()
				return false, nil, nil
			}
			gcb, readErr := func() (gcBehavior, error) {
				eg, egCtx := errgroup.WithContext(cbCtx)
				eg.SetLimit(readLimit)
				waited := false
				defer func() {
					if !waited {
						_ = eg.Wait()
					}
				}()
				_, gcb, err := getManyFunc(egCtx, tables, eg, reqs, keeper, nbs.stats)
				waited = true
				return gcb, errors.Join(err, eg.Wait())
			}()
			readBalanced = true
			return nbs.handleUnlockedRead(ctx, gcb, true, endRead, tables, cycle, readErr)
		}()
		if err != nil {
			return err
		}
		if needsContinue {
			continue
		}

		return nil
	}
}

func toGetRecords(hashes hash.HashSet) []getRecord {
	reqs := make([]getRecord, len(hashes))
	idx := 0
	for h := range hashes {
		reqs[idx] = getRecord{
			a:      &h,
			prefix: h.Prefix(),
		}
		idx++
	}

	sort.Sort(getRecordByPrefix(reqs))
	return reqs
}

func (nbs *NomsBlockStore) Count(ctx context.Context) (uint32, error) {
	if err := nbs.ensureLoad(ctx); err != nil {
		return 0, err
	}
	// The journal is a mutable source. A commit moves chunks to it from the memtable
	// while holding |nbs.mu|, so both have to be counted without releasing that, or
	// some chunks could be counted twice. As everywhere, |nbs.mu| is acquired before
	// journalWriter.lock.
	nbs.mu.RLock()
	defer nbs.mu.RUnlock()
	if nbs.closed {
		return 0, chunks.ErrStoreClosed
	}
	count := nbs.tables.count64()
	if nbs.memtable != nil {
		count += nbs.memtable.count64()
	}
	return checkedChunkCount(count)
}

func (nbs *NomsBlockStore) Has(ctx context.Context, h hash.Hash) (bool, error) {
	if err := nbs.ensureLoad(ctx); err != nil {
		return false, err
	}
	valctx.ValidateContext(ctx)
	t1 := time.Now()
	defer func() {
		nbs.stats.HasLatency.SampleTimeSince(t1)
		nbs.stats.AddressesPerHas.Sample(1)
	}()

	var tables *tableSet
	defer func() {
		if tables != nil {
			tables.release()
		}
	}()
	var needsContinue bool
	for {
		var keeper keeperF
		var endRead func()
		var cycle uint64
		var loopErr error
		var shouldContinue bool
		var memHas bool

		func() {
			nbs.mu.Lock()
			defer nbs.mu.Unlock()
			if err := nbs.waitForGCInstall(ctx); err != nil {
				loopErr = err
				return
			}
			if nbs.closed {
				loopErr = chunks.ErrStoreClosed
				return
			}
			if nbs.memtable != nil {
				has, gcb, err := nbs.memtable.has(h, nbs.keeperFunc)
				if err != nil {
					loopErr = err
					return
				}
				if gcb == gcBehavior_Block {
					if err := nbs.waitForGC(ctx, nbs.gcCycleCounter); err != nil {
						loopErr = err
						return
					}
					shouldContinue = true
					return
				}
				if has {
					memHas = true
					return
				}
			}
			keeper, endRead, cycle = nbs.beginRead()
			tables = nbs.tables
			tables.acquire()
		}()
		if loopErr != nil {
			return false, loopErr
		}
		if shouldContinue {
			continue
		}
		if memHas {
			return true, nil
		}

		var has bool
		var err error
		needsContinue, tables, err = func() (bool, *tableSet, error) {
			readBalanced := false
			defer func() {
				if !readBalanced {
					if tables != nil {
						tables.release()
						tables = nil
					}
					nbs.mu.Lock()
					endRead()
					nbs.mu.Unlock()
				}
			}()
			var gcb gcBehavior
			has, gcb, err = tables.has(h, keeper)
			readBalanced = true
			return nbs.handleUnlockedRead(ctx, gcb, true, endRead, tables, cycle, err)
		}()
		if err != nil {
			return false, err
		}
		if needsContinue {
			continue
		}

		return has, nil
	}
}

func (nbs *NomsBlockStore) HasMany(ctx context.Context, hashes hash.HashSet) (hash.HashSet, error) {
	if err := nbs.ensureLoad(ctx); err != nil {
		return nil, err
	}
	valctx.ValidateContext(ctx)
	return nbs.hasManyDep(ctx, hashes, gcDependencyMode_TakeDependency)
}

func (nbs *NomsBlockStore) hasManyDep(ctx context.Context, hashes hash.HashSet, gcDepMode gcDependencyMode) (hash.HashSet, error) {
	// GenerationalNBS gets here without going through a method which does this.
	if err := nbs.ensureLoad(ctx); err != nil {
		return nil, err
	}
	if hashes.Size() == 0 {
		return nil, nil
	}

	t1 := time.Now()
	defer func() {
		nbs.stats.HasLatency.SampleTimeSince(t1)
		nbs.stats.AddressesPerHas.SampleLen(hashes.Size())
	}()

	var tables *tableSet
	defer func() {
		if tables != nil {
			tables.release()
		}
	}()
	var needsContinue bool
	for {
		reqs := toHasRecords(hashes)
		var keeper keeperF
		var endRead func()
		var cycle uint64
		var loopErr error
		var shouldContinue bool
		var allFound bool

		func() {
			nbs.mu.Lock()
			defer nbs.mu.Unlock()
			if err := nbs.waitForGCInstall(ctx); err != nil {
				loopErr = err
				return
			}
			if nbs.closed {
				loopErr = chunks.ErrStoreClosed
				return
			}
			if nbs.memtable != nil {
				mk := nbs.keeperFunc
				mc := nbs.gcCycleCounter
				if gcDepMode == gcDependencyMode_NoDependency {
					mk = nil
				}
				remaining, gcb, err := nbs.memtable.hasMany(reqs, mk)
				if err != nil {
					loopErr = err
					return
				}
				if gcb == gcBehavior_Block {
					if err := nbs.waitForGC(ctx, mc); err != nil {
						loopErr = err
						return
					}
					shouldContinue = true
					return
				}
				if !remaining {
					allFound = true
					return
				}
			}
			keeper, endRead, cycle = nbs.beginRead()
			if gcDepMode == gcDependencyMode_NoDependency {
				keeper = nil
			}
			tables = nbs.tables
			tables.acquire()
		}()
		if loopErr != nil {
			return nil, loopErr
		}
		if shouldContinue {
			continue
		}
		if allFound {
			return hash.HashSet{}, nil
		}

		var remaining bool
		var err error
		needsContinue, tables, err = func() (bool, *tableSet, error) {
			readBalanced := false
			defer func() {
				if !readBalanced {
					if tables != nil {
						tables.release()
						tables = nil
					}
					nbs.mu.Lock()
					endRead()
					nbs.mu.Unlock()
				}
			}()
			var gcb gcBehavior
			remaining, gcb, err = tables.hasMany(reqs, keeper)
			readBalanced = true
			return nbs.handleUnlockedRead(ctx, gcb, true, endRead, tables, cycle, err)
		}()
		if err != nil {
			return nil, err
		}
		if needsContinue {
			continue
		}

		if !remaining {
			return hash.HashSet{}, nil
		}

		absent := hash.HashSet{}
		for _, r := range reqs {
			if !r.has {
				absent.Insert(*r.a)
			}
		}
		return absent, nil
	}
}

// Operates a lot like |hasMany|, but without locking and without
// taking read dependencies on the checked references. Should only be
// used for the sanity checking on references for written chunks.
func (nbs *NomsBlockStore) refCheck(reqs []hasRecord) (hash.HashSet, error) {
	if nbs.memtable != nil {
		remaining, _, err := nbs.memtable.hasMany(reqs, nil)
		if err != nil {
			return nil, err
		}
		if !remaining {
			return hash.HashSet{}, nil
		}
	}

	remaining, _, err := nbs.tables.hasMany(reqs, nil)
	if err != nil {
		return nil, err
	}
	if !remaining {
		return hash.HashSet{}, nil
	}

	absent := hash.HashSet{}
	for _, r := range reqs {
		if !r.has {
			absent.Insert(*r.a)
		}
	}
	return absent, nil
}

// durableTablesRefCheck validates chunk references strictly against durable
// published upstream tables (excluding uncommitted memtable and novel tables),
// used when importing table files directly into the manifest without committing
// in-memory pending writes.
func (nbs *NomsBlockStore) durableTablesRefCheck(reqs []hasRecord) (hash.HashSet, error) {
	remaining, _, err := nbs.tables.upstreamHasMany(reqs, nil)
	if err != nil {
		return nil, err
	}
	if !remaining {
		return hash.HashSet{}, nil
	}

	absent := hash.HashSet{}
	for _, r := range reqs {
		if !r.has {
			absent.Insert(*r.a)
		}
	}
	return absent, nil
}

func toHasRecords(hashes hash.HashSet) []hasRecord {
	reqs := make([]hasRecord, len(hashes))
	idx := 0
	for h := range hashes {
		reqs[idx] = hasRecord{
			a:      &h,
			prefix: h.Prefix(),
			order:  idx,
		}
		idx++
	}

	sort.Sort(hasRecordByPrefix(reqs))
	return reqs
}

func (nbs *NomsBlockStore) Rebase(ctx context.Context) (err error) {
	if err := nbs.ensureLoad(ctx); err != nil {
		return err
	}
	valctx.ValidateContext(ctx)
	if nbs.isActiveReadOrPaired(ctx) {
		return chunks.ErrGCGenerationExpired
	}
	var deferred []*tableSet
	var retireID uint64
	err = func() error {
		nbs.swapMu.Lock()
		defer nbs.swapMu.Unlock()
		nbs.mu.Lock()
		defer nbs.mu.Unlock()
		if nbs.closed {
			return chunks.ErrStoreClosed
		}
		if nbs.hasPendingRecoveryLocked() {
			// Defer journal retirement drain until AFTER releasing swapMu so no
			// concurrent caller waiting on swapMu can deadlock behind reader drain.
			if err := nbs.reconcileLocked(ctx, &deferred, false, true); err != nil {
				return err
			}
		}
		if err := nbs.rebase(ctx, nil); err != nil {
			return err
		}
		if nbs.pendingJournalRetire != nil {
			retireID = nbs.pendingJournalRetire.id
		}
		return nil
	}()
	err = errors.Join(err, nbs.finishDeferredCloses(deferred))
	if err != nil {
		return err
	}
	if retireID != 0 {
		nbs.pendingTableSetCloses.Wait()
		nbs.mu.Lock()
		err = nbs.drainAndRetirePendingJournalLocked(ctx, retireID)
		nbs.mu.Unlock()
	}
	return err
}

func (nbs *NomsBlockStore) rebase(ctx context.Context, deferred *[]*tableSet) error {
	const maxRetries = 5
	for i := 0; ; i++ {
		exists, contents, err := nbs.manifest.ParseIfExists(ctx, nbs.stats, nil)
		if err != nil {
			return err
		}
		if err = nbs.checkManifest(exists, contents); err != nil {
			return err
		}
		if !exists {
			return nil
		}
		if contents.root == nbs.upstream.root && contents.lock == nbs.upstream.lock && contents.gcGen == nbs.upstream.gcGen {
			// short-circuit if manifest and GC generation are unchanged
			nbs.pendingConjoin = nil
			return nil
		}
		if nbs.isActiveReadOrPaired(ctx) {
			if isExternalTableCollection(nbs.upstream, contents) {
				nbs.needsReconcile = true
			}
			return chunks.ErrGCGenerationExpired
		}
		var exempt hash.HashSet
		if nbs.pendingConjoin != nil && containsSpec(contents.specs, nbs.pendingConjoin.conjoined) {
			exempt = nbs.pendingConjoin.sources
		}
		newTables, err := nbs.rebaseTablesLocked(ctx, contents.specs, nil, isExternalTableCollectionExcept(nbs.upstream, contents, exempt))
		if err != nil {
			if isTableFileNotFound(err) && i < maxRetries {
				continue
			}
			return err
		}
		oldTables := nbs.installUpstreamLocked(contents, newTables, exempt)
		nbs.pendingConjoin = nil
		if deferred != nil {
			nbs.deferCloseTableSetLocked(deferred, oldTables)
		} else {
			nbs.retireTables(oldTables, nil)
		}
		return nil
	}
}

func (nbs *NomsBlockStore) Root(ctx context.Context) (hash.Hash, error) {
	if err := nbs.ensureLoad(ctx); err != nil {
		return hash.Hash{}, err
	}
	valctx.ValidateContext(ctx)
	nbs.mu.RLock()
	if nbs.closed {
		nbs.mu.RUnlock()
		return hash.Hash{}, chunks.ErrStoreClosed
	}
	if nbs.resourcesClosed || (!nbs.rootRecoveryPending && !nbs.hasUncertainRecoveryLocked()) {
		root := nbs.upstream.root
		nbs.mu.RUnlock()
		return root, nil
	}
	nbs.mu.RUnlock()

	// Resolve durable root without rebasing nbs.tables or calling
	// oldTables.close(), so Root() can run safely inside GetMany callbacks
	// while still detecting mid-GC root moves and keeping rootRecoveryPending
	// armed until full reconciliation installs the durable upstream.
	nbs.mu.Lock()
	defer nbs.mu.Unlock()
	if nbs.closed {
		return hash.Hash{}, chunks.ErrStoreClosed
	}
	if nbs.resourcesClosed || (!nbs.rootRecoveryPending && !nbs.hasUncertainRecoveryLocked()) {
		return nbs.upstream.root, nil
	}
	if nbs.dirSyncUncertain {
		nbs.rootRecoveryPending = true
		if err := nbs.syncLocalManifestDirLocked(ctx); err != nil {
			return hash.Hash{}, err
		}
		nbs.dirSyncUncertain = false
	}
	var durableRoot hash.Hash
	if cj := nbs.chunkJournal(); cj != nil {
		var err error
		durableRoot, err = cj.durableRoot(ctx, nbs.stats)
		if err != nil {
			return hash.Hash{}, err
		}
	} else {
		exists, contents, err := nbs.manifest.ParseIfExists(ctx, nbs.stats, nil)
		if err != nil {
			return hash.Hash{}, err
		}
		if exists {
			durableRoot = contents.root
		}
	}
	if nbs.gcInProgress && durableRoot != nbs.upstream.root {
		nbs.gcRootMovedByRecovery = true
	}
	return durableRoot, nil
}

func (nbs *NomsBlockStore) Commit(ctx context.Context, current, last hash.Hash) (success bool, err error) {
	if err := nbs.ensureLoad(ctx); err != nil {
		return false, err
	}
	valctx.ValidateContext(ctx)
	return nbs.commit(ctx, current, last, nbs.refCheck)
}

func (nbs *NomsBlockStore) commit(ctx context.Context, current, last hash.Hash, checker refCheck) (success bool, err error) {
	t1 := time.Now()
	defer nbs.stats.CommitLatency.SampleTimeSince(t1)

	var deferred []*tableSet
	defer func() {
		err = errors.Join(err, nbs.finishDeferredCloses(deferred))
	}()

	nbs.mu.Lock()
	defer nbs.mu.Unlock()

	for {
		if nbs.hasPendingRecoveryLocked() {
			if err := nbs.reconcileBeforeWriteLocked(ctx, &deferred); err != nil {
				return false, err
			}
		}

		if nbs.expiredNovelWrites {
			nbs.expiredNovelWrites = false
			return false, chunks.ErrGCGenerationExpired
		}
		if nbs.checkOldGenLocked != nil {
			if err := nbs.checkOldGenLocked(); err != nil {
				return false, err
			}
		}

		if nbs.keeperFunc != nil && nbs.keeperFunc(current) {
			if err := nbs.waitForGC(ctx, nbs.gcCycleCounter); err != nil {
				return false, err
			}
			// Re-evaluate against the current cycle's keeper and state because
			// waitForGC released nbs.mu and a subsequent GC cycle may now be active.
			continue
		}
		break
	}

	anyPossiblyNovelChunks := nbs.memtable != nil || len(nbs.tables.novel) > 0
	if !anyPossiblyNovelChunks {
		if cj := nbs.chunkJournal(); cj != nil && (cj.hasUnsyncedData() || cj.hasUncommitted()) {
			anyPossiblyNovelChunks = true
		}
	}

	if !anyPossiblyNovelChunks && current == last {
		// Reject stale |last| if in-handle recovery (or an earlier rebase) has
		// already moved nbs.upstream.root past |last|. When |last| matches this
		// handle's view, preserve upstream Dolt's no-op flush+rebase behavior
		// pinned by BlockStoreSuite.TestChunkStoreRebaseOnNoOpFlush.
		if nbs.upstream.root != last {
			return false, nil
		}
		err := nbs.rebase(ctx, &deferred)
		if err != nil {
			return false, err
		}
		return true, nil
	}

	for {
		if err := nbs.updateManifest(ctx, current, last, checker, &deferred); err == nil {
			return true, nil
		} else if err == errOptimisticLockFailedRoot || err == errLastRootMismatch {
			return false, nil
		} else if err != errOptimisticLockFailedTables {
			return false, err
		}
	}
}

var (
	errLastRootMismatch           = fmt.Errorf("last does not match nbs.Root()")
	errOptimisticLockFailedRoot   = fmt.Errorf("root moved")
	errOptimisticLockFailedTables = fmt.Errorf("tables changed")
	errReadOnlyManifest           = fmt.Errorf("cannot update manifest: database is read only")
)

func (nbs *NomsBlockStore) ensurePreservableV5AppendixLocked() error {
	if nbs.upstream.unrecoverableV5Appendix {
		return errors.New("cannot preserve unrecoverable V5 manifest appendix")
	}
	_, isFileManifest := nbs.manifest.(fileManifest)
	_, isJournalManifest := nbs.manifest.(journalManifestWrapper)
	if (isFileManifest || isJournalManifest) && len(nbs.upstream.appendix) == 0 && len(nbs.upstream.specs) > 0 && !nbs.upstream.lock.IsEmpty() {
		if recovered, ok := recoverV5Appendix(nbs.upstream); ok {
			nbs.upstream.appendix = recovered
		} else if generateLockHash(nbs.upstream.root, nbs.upstream.specs, nil, nil) != nbs.upstream.lock {
			nbs.upstream.unrecoverableV5Appendix = true
			return errors.New("cannot preserve unrecoverable V5 manifest appendix")
		}
	}
	return nil
}

// callers must acquire lock |nbs.mu|
func (nbs *NomsBlockStore) updateManifest(ctx context.Context, current, last hash.Hash, checker refCheck, deferred *[]*tableSet) error {
	handleOptimisticLockFailure := func(upstream manifestContents) error {
		if err := nbs.checkManifest(true, upstream); err != nil {
			return err
		}
		gcCollected := isExternalTableCollection(nbs.upstream, upstream)
		if nbs.isActiveReadOrPaired(ctx) {
			if gcCollected {
				nbs.needsReconcile = true
			}
			return chunks.ErrGCGenerationExpired
		}
		hadNovel := len(nbs.tables.novel) > 0
		newTables, err := nbs.tables.rebaseWithMode(ctx, upstream.specs, nil, nbs.stats, gcCollected)
		if err != nil {
			return err
		}

		oldTables := nbs.installUpstreamLocked(upstream, newTables, nil)
		nbs.deferCloseTableSetLocked(deferred, oldTables)

		if gcCollected && hadNovel {
			nbs.expiredNovelWrites = false
			return chunks.ErrGCGenerationExpired
		}

		if last != upstream.root {
			return errOptimisticLockFailedRoot
		}

		return errOptimisticLockFailedTables
	}

	// Re-check recovery, root match, V5 appendix preservation, memtable spill,
	// AND the root GC keeper in one loop so nbs.mu is NEVER released between
	// verifying nbs.keeperFunc(current) and publishing |current|.
	for {
		if nbs.hasPendingRecoveryLocked() {
			if err := nbs.reconcileBeforeWriteLocked(ctx, deferred); err != nil {
				return err
			}
		}
		if nbs.expiredNovelWrites {
			nbs.expiredNovelWrites = false
			return chunks.ErrGCGenerationExpired
		}
		if nbs.checkOldGenLocked != nil {
			if err := nbs.checkOldGenLocked(); err != nil {
				return err
			}
		}
		if nbs.upstream.root != last {
			return errLastRootMismatch
		}
		// Verify V5 appendix recoverability BEFORE spilling the memtable so a
		// rejected commit cannot lazily create chunk_journal and record a root.
		if err := nbs.ensurePreservableV5AppendixLocked(); err != nil {
			return err
		}
		if nbs.memtable != nil && nbs.memtable.count64() > 0 {
			ts, gcb, err := nbs.tables.append(ctx, nbs.fatalBehavior, nbs.memtable, checker, nbs.keeperFunc, nbs.hasCache, nbs.stats)
			if err != nil {
				nbs.handlePossibleDanglingRefError(err)
				return err
			}
			if gcb == gcBehavior_Block {
				err = nbs.waitForGC(ctx, nbs.gcCycleCounter)
				if err != nil {
					return err
				}
				continue
			}
			nbs.addPendingRefsToHasCache()
			nbs.tables, nbs.memtable = ts, nil
		}
		if nbs.keeperFunc != nil && nbs.keeperFunc(current) {
			if err := nbs.waitForGC(ctx, nbs.gcCycleCounter); err != nil {
				return err
			}
			continue
		}
		break
	}

	err := nbs.startConjoinIfRequired(ctx, deferred)
	if err != nil {
		return err
	}
	if nbs.upstream.root != last {
		return errLastRootMismatch
	}
	if err := nbs.ensurePreservableV5AppendixLocked(); err != nil {
		return err
	}

	// Serialize final root validation + manifest publication against any
	// concurrent oldGen table swap (lock order: newGen.mu -> oldGen.swapMu -> oldGen.mu).
	var oldGenSwapUnlock func()
	if nbs.oldGenSwapMu != nil {
		nbs.oldGenSwapMu.RLock()
		oldGenSwapUnlock = nbs.oldGenSwapMu.RUnlock
	}
	if nbs.checkOldGenLocked != nil {
		if err = nbs.checkOldGenLocked(); err != nil {
			if oldGenSwapUnlock != nil {
				oldGenSwapUnlock()
			}
			return err
		}
	}

	// check for dangling reference to the new root
	if err = nbs.errorIfDangling(current, checker); err != nil {
		if oldGenSwapUnlock != nil {
			oldGenSwapUnlock()
		}
		nbs.handlePossibleDanglingRefError(err)
		return err
	}

	specs, err := nbs.tables.toSpecs()
	if err != nil {
		if oldGenSwapUnlock != nil {
			oldGenSwapUnlock()
		}
		return err
	}

	// ensure we don't drop appendices on commit
	if err := nbs.ensurePreservableV5AppendixLocked(); err != nil {
		if oldGenSwapUnlock != nil {
			oldGenSwapUnlock()
		}
		return err
	}
	var appendixSpecs []tableSpec
	if nbs.upstream.appendix != nil && len(nbs.upstream.appendix) > 0 {
		appendixSet := nbs.upstream.getAppendixSet()

		filtered := make([]tableSpec, 0, len(specs))
		for _, s := range specs {
			if _, present := appendixSet[s.name]; !present {
				filtered = append(filtered, s)
			}
		}

		_, appendixSpecs = nbs.upstream.removeAppendixSpecs()
		prepended := append([]tableSpec{}, appendixSpecs...)
		specs = append(prepended, filtered...)
	}

	newContents := manifestContents{
		nbfVers:  nbs.upstream.nbfVers,
		root:     current,
		lock:     generateLockHash(current, specs, appendixSpecs, nil),
		gcGen:    nbs.upstream.gcGen,
		specs:    specs,
		appendix: appendixSpecs,
	}

	var upstream manifestContents
	applied := true
	cj := nbs.chunkJournal()
	if cj != nil {
		upstream, applied, err = cj.updateCommitWithApplied(ctx, nbs.fatalBehavior, nbs.upstream.lock, newContents, nbs.stats, nil)
	} else if au, ok := nbs.manifest.(manifestAppliedUpdater); ok {
		upstream, applied, err = au.updateWithApplied(ctx, nbs.fatalBehavior, nbs.upstream.lock, newContents, nbs.stats, nil)
	} else {
		upstream, err = nbs.manifest.Update(ctx, nbs.fatalBehavior, nbs.upstream.lock, newContents, nbs.stats, nil)
	}
	if oldGenSwapUnlock != nil {
		oldGenSwapUnlock()
	}
	if err != nil {
		nbs.noteManifestUpdateErrorLocked(err)
		return err
	}

	if !applied || newContents.lock != upstream.lock || (cj != nil && (cj.hasUnsyncedData() || cj.hasUncommitted())) {
		// Optimistic lock failure. Someone else moved to the root, the set of tables, or both out from under us.
		return handleOptimisticLockFailure(upstream)
	}

	newTables, err := nbs.tables.flatten(ctx)
	if err != nil {
		nbs.notePostPublishRebaseFailureLocked(nbs.upstream, newContents)
		return err
	}

	nbs.upstream = newContents
	nbs.tables = newTables

	return nil
}

func (nbs *NomsBlockStore) Version() string {
	if nbs.staticVersion != "" {
		return nbs.staticVersion
	}
	nbs.mu.RLock()
	defer nbs.mu.RUnlock()
	return nbs.upstream.nbfVers
}

func (nbs *NomsBlockStore) AccessMode() chunks.ExclusiveAccessMode {
	if nbs.loadThunk != nil {
		return nbs.staticAccessMode
	}
	return nbs.persister.AccessMode()
}

// Close releases the store's resources. Later calls wait for the first
// to finish, then return nil.
func (nbs *NomsBlockStore) Close() error {
	nbs.closeMu.Lock()
	defer nbs.closeMu.Unlock()
	if nbs.loadThunk != nil {
		loaded := true
		nbs.loadOnce.Do(func() {
			nbs.loadThunk(context.Background(), false)
			loaded = false
			// An unloaded store has no persister to close.
			nbs.mu.Lock()
			nbs.closed = true
			nbs.resourcesClosed = true
			nbs.mu.Unlock()
		})
		if !loaded || nbs.loadErr != nil {
			return nil
		}
	}
	nbs.mu.Lock()
	defer nbs.mu.Unlock()
	if nbs.closed {
		return nil
	}
	nbs.closed = true
	for nbs.conjoinOp != nil || nbs.activePrunes > 0 || nbs.pendingCloses > 0 || nbs.outstandingIterations > 0 || nbs.outstandingReads > 0 {
		if nbs._testDrainWaitHook != nil {
			nbs._testDrainWaitHook()
		}
		if nbs.outstandingReads > 0 {
			nbs.gcCond.Wait()
		} else {
			nbs.conjoinOpCond.Wait()
		}
	}
	nbs.resourcesClosed = true
	err := nbs.persister.Close()
	if err != nil {
		err = dherrors.Fatalf(nbs.fatalBehavior, "%w: fatal error closing table persister", err)
	}
	// Close the manifest after the persister. For a journaling store the
	// persister (the journal) flushes the latest root to the backing manifest
	// during its Close, and the manifest Close then releases the backing
	// manifest's file lock.
	if merr := nbs.manifest.Close(); merr != nil {
		err = errors.Join(err, dherrors.Fatalf(nbs.fatalBehavior, "%w: fatal error closing manifest", merr))
	}
	err = errors.Join(err, nbs.tables.close())
	// So that Close returns with every source closed, wait for retired
	// table sets as well, as their last unlocked reads finish.
	nbs.pendingTableSetCloses.Wait()
	return err
}

func (nbs *NomsBlockStore) Teardown(ctx context.Context) error {
	return nbs.persister.Teardown(ctx)
}

func (nbs *NomsBlockStore) Stats() interface{} {
	return nbs.stats.Clone()
}

func (nbs *NomsBlockStore) StatsSummary() string {
	if err := nbs.ensureLoad(context.TODO()); err != nil {
		return "failed to load"
	}
	nbs.mu.Lock()
	defer nbs.mu.Unlock()
	cnt := nbs.tables.count64()
	physLen, _ := nbs.tables.physicalLen()
	return fmt.Sprintf("Root: %s; Chunk Count %d; Physical Bytes %s", nbs.upstream.root, cnt, humanize.Bytes(physLen))
}

// tableFile is our implementation of TableFile.
type tableFile struct {
	info                  TableSpecInfo
	open                  func(ctx context.Context) (io.ReadCloser, uint64, error)
	suffix                string
	splitOffset           uint64
	exactCommittedJournal bool
}

func (tf tableFile) IsExactCommittedJournal() bool { return tf.exactCommittedJournal }

// LocationPrefix
func (tf tableFile) LocationPrefix() string {
	return ""
}

func (tf tableFile) LocationSuffix() string {
	return tf.suffix
}

// FileID gets the id of the file
func (tf tableFile) FileID() string {
	return tf.info.GetName()
}

// NumChunks returns the number of chunks in a table file
func (tf tableFile) NumChunks() int {
	return int(tf.info.GetChunkCount())
}

func (tf tableFile) SplitOffset() uint64 { return tf.splitOffset }

// Open returns an io.ReadCloser which can be used to read the bytes of a table file and the content length in bytes.
func (tf tableFile) Open(ctx context.Context) (io.ReadCloser, uint64, error) {
	return tf.open(ctx)
}

// Sources retrieves the current root hash, a list of all table files (which may include appendix tablefiles),
// and a second list of only the appendix table files
func (nbs *NomsBlockStore) Sources(ctx context.Context) (chunks.TableFileSources, error) {
	if err := nbs.ensureLoad(ctx); err != nil {
		return chunks.TableFileSources{}, err
	}
	valctx.ValidateContext(ctx)
	nbs.mu.Lock()
	defer nbs.mu.Unlock()
	if nbs.closed {
		return chunks.TableFileSources{}, chunks.ErrStoreClosed
	}

	// This is our local view. Callers are responsible for Rebase() if they need it.
	contents := nbs.upstream

	css, err := nbs.chunkSourcesByAddr()
	if err != nil {
		return chunks.TableFileSources{}, err
	}

	appendixTableFiles, err := getTableFiles(css, nbs.fatalBehavior, contents, contents.NumAppendixSpecs(), func(mc manifestContents, idx int) tableSpec {
		return mc.getAppendixSpec(idx)
	})
	if err != nil {
		return chunks.TableFileSources{}, err
	}

	allTableFiles, err := getTableFiles(css, nbs.fatalBehavior, contents, contents.NumTableSpecs(), func(mc manifestContents, idx int) tableSpec {
		return mc.getSpec(idx)
	})
	if err != nil {
		return chunks.TableFileSources{}, err
	}

	return chunks.TableFileSources{
		Root:               contents.GetRoot(),
		TableFiles:         allTableFiles,
		AppendixTableFiles: appendixTableFiles,
	}, nil
}

func getTableFiles(css map[hash.Hash]chunkSource, behavior dherrors.FatalBehavior, contents manifestContents, numSpecs int, specFunc func(mc manifestContents, idx int) tableSpec) ([]chunks.TableFile, error) {
	tableFiles := make([]chunks.TableFile, 0)
	if numSpecs == 0 {
		return tableFiles, nil
	}
	for i := 0; i < numSpecs; i++ {
		info := specFunc(contents, i)
		cs, ok := css[info.name]
		if !ok {
			return nil, ErrSpecWithoutChunkSource
		}

		tf, err := newTableFile(cs, info, behavior)
		if err != nil {
			return nil, err
		}
		tableFiles = append(tableFiles, tf)
	}
	return tableFiles, nil
}

func newTableFile(cs chunkSource, info tableSpec, behavior dherrors.FatalBehavior) (tableFile, error) {
	sfx := ""
	dataOffset := uint64(0)
	if a, ok := cs.(*archiveChunkSource); ok {
		sfx = ArchiveFileSuffix
		dataSpan := a.aRdr.footer.dataSpan()
		dataOffset = dataSpan.length
	}
	dataOffset = tableFileSplitOffset(cs, dataOffset)

	if jcs, ok := cs.(journalChunkSource); ok {
		capturedOff, capturedInfo, err := jcs.journal.captureCommittedSnapshotPoint()
		if err != nil {
			return tableFile{}, err
		}
		return tableFile{
			info: info,
			open: func(ctx context.Context) (io.ReadCloser, uint64, error) {
				r, s, err := jcs.journal.committedSnapshotAt(ctx, behavior, capturedOff, capturedInfo)
				if err != nil {
					return nil, 0, err
				}
				return r, uint64(s), nil
			},
			suffix:                sfx,
			splitOffset:           dataOffset,
			exactCommittedJournal: true,
		}, nil
	}

	if info.chunkCount == 0 {
		// Manifests written before their updates were checked can have archives like
		// this. Whoever copies the file has to know how many chunks it really has.
		info.chunkCount = cs.count()
	}

	return tableFile{
		info: info,
		open: func(ctx context.Context) (io.ReadCloser, uint64, error) {
			r, s, err := cs.reader(ctx, behavior)
			if err != nil {
				return nil, 0, err
			}
			return r, s, nil
		},
		suffix:      sfx,
		splitOffset: dataOffset,
	}, nil
}

func (nbs *NomsBlockStore) Size(ctx context.Context) (uint64, error) {
	if err := nbs.ensureLoad(ctx); err != nil {
		return 0, err
	}
	nbs.mu.Lock()
	defer nbs.mu.Unlock()
	if nbs.closed {
		return 0, chunks.ErrStoreClosed
	}

	return nbs.tables.physicalLen()
}

func (nbs *NomsBlockStore) chunkSourcesByAddr() (map[hash.Hash]chunkSource, error) {
	css := make(map[hash.Hash]chunkSource, len(nbs.tables.upstream)+len(nbs.tables.novel))
	for _, cs := range nbs.tables.upstream {
		css[cs.hash()] = cs
	}
	for _, cs := range nbs.tables.novel {
		css[cs.hash()] = cs
	}
	return css, nil

}

func (nbs *NomsBlockStore) SupportedOperations(ctx context.Context) (chunks.TableFileStoreOps, error) {
	if err := nbs.ensureLoad(ctx); err != nil {
		return chunks.TableFileStoreOps{}, err
	}
	var ok bool
	_, ok = nbs.persister.(tableFilePersister)

	return chunks.TableFileStoreOps{
		CanRead:  true,
		CanWrite: ok,
		CanPrune: ok,
		CanGC:    ok,
	}, nil
}

func (nbs *NomsBlockStore) Path(ctx context.Context) (string, bool, error) {
	if err := nbs.ensureLoad(ctx); err != nil {
		return "", false, err
	}
	if tfp, ok := nbs.persister.(tableFilePersister); ok {
		switch p := tfp.(type) {
		case *fsTablePersister, *ChunkJournal:
			return p.Path(), true, nil
		default:
			return "", false, nil
		}
	}
	return "", false, nil
}

// WriteTableFile will read a table file from the provided reader and write it to the TableFileStore
func (nbs *NomsBlockStore) WriteTableFile(ctx context.Context, fileName string, splitOffset uint64, numChunks int, _ []byte, getRd func() (io.ReadCloser, uint64, error)) (io.Closer, error) {
	if err := nbs.ensureLoad(ctx); err != nil {
		return nil, err
	}
	valctx.ValidateContext(ctx)
	tfp, ok := nbs.persister.(tableFilePersister)
	if !ok {
		return nil, errors.New("runtime error: table file persister required for WriteTableFile")
	}

	chunkCount, err := checkedFileChunkCount(fileName, numChunks)
	if err != nil {
		return nil, err
	}

	r, sz, err := getRd()
	if err != nil {
		return nil, err
	}
	defer r.Close()

	if splitOffset == 0 && sz > 0 && sz != math.MaxUint64 && !strings.HasSuffix(fileName, ArchiveFileSuffix) && !nbs.encrypted() {
		splitOffset, err = tableTailOffset(sz, chunkCount)
		if err != nil {
			return nil, fmt.Errorf("cannot write table file %s: %w", fileName, err)
		}
	}

	// CopyTableFile can cope with a 0 splitOffset.
	pending, err := tfp.CopyTableFile(ctx, r, fileName, sz, splitOffset)
	if err != nil {
		return nil, err
	}
	return pending, nil
}

// checkedFileChunkCount returns |numChunks|, which a caller claims |fileName| has, as
// the type of a manifest's chunk counts.
func checkedFileChunkCount(fileName string, numChunks int) (uint32, error) {
	if numChunks < 0 {
		return 0, fmt.Errorf("invalid number of chunks in table file %s: %d", fileName, numChunks)
	}
	count, err := checkedChunkCount(uint64(numChunks))
	if err != nil {
		return 0, fmt.Errorf("invalid number of chunks in table file %s: %w", fileName, err)
	}
	return count, nil
}

// AddTableFilesToManifest adds table files to the manifest
func (nbs *NomsBlockStore) AddTableFilesToManifest(ctx context.Context, fileIdToNumChunks map[string]int, getAddrs chunks.InsertAddrsCurry) error {
	if err := nbs.ensureLoad(ctx); err != nil {
		return err
	}
	valctx.ValidateContext(ctx)
	return nbs.addTableFilesToManifest(ctx, fileIdToNumChunks, getAddrs, func(func([]tableSpec)) func([]hasRecord) (hash.HashSet, error) {
		return nbs.durableTablesRefCheck
	}, nil, nil)
}

// A small helper which returns a composite refCheck function combining |base| and a |hasMany| call against each source in |css|.
func getRefCheck(nbs *NomsBlockStore, base func([]hasRecord) (hash.HashSet, error), css chunkSourceSet, baseline *validatedImportBaseline) func([]hasRecord) (hash.HashSet, error) {
	if base == nil {
		return nil
	}
	return func(recs []hasRecord) (hash.HashSet, error) {
		nbs.mu.Lock()
		if baseline != nil {
			for _, s := range nbs.upstream.specs {
				baseline.specs.Insert(s.name)
			}
		}
		absent, err := base(recs)
		nbs.mu.Unlock()
		if err != nil {
			return nil, err
		}
		if len(absent) == 0 {
			return nil, nil
		}

		// Still some missing. Check the chunkSourceSet (restricting any
		// live journal source to committed records only).
		for _, cs := range css {
			if jcs, ok := cs.(journalChunkSource); ok {
				if !jcs.hasManyCommitted(recs) {
					return nil, nil
				}
				continue
			}
			remaining, _, err := cs.hasMany(recs, nil)
			if err != nil {
				return nil, err
			}
			if !remaining {
				return nil, nil
			}
		}

		ret := hash.HashSet{}
		for _, r := range recs {
			if !r.has {
				ret.Insert(*r.a)
			}
		}
		return ret, nil
	}
}

var ErrChunkHashMismatch = errors.New("chunk data does not hash to its address")

// For each chunk in sources, check that its data hashes to its address, then
// walk all its addresses with |getAddrs| and ensure that none are missing from
// a call to |refCheck|.
func refCheckAllSources(ctx context.Context, getAddrs chunks.InsertAddrsCurry, refCheck func([]hasRecord) (hash.HashSet, error), sources chunkSourceSet, stats *Stats) error {
	if refCheck == nil {
		return nil
	}
	var checkErr error
	// TODO: Bigger batching.
	checkDeps := func(c chunks.Chunk) {
		if checkErr != nil {
			return
		}
		if actual := hash.Of(c.Data()); actual != c.Hash() {
			checkErr = fmt.Errorf("cannot add table files: %w: chunk %s hashes to %s", ErrChunkHashMismatch, c.Hash(), actual)
			return
		}
		addrs := make(hash.HashSet)
		if err := getAddrs(c)(ctx, addrs, func(hash.Hash) bool { return false }); err != nil {
			checkErr = err
			return
		}
		remaining, err := refCheck(toHasRecords(addrs))
		if err != nil {
			checkErr = err
		}
		if len(remaining) > 0 {
			checkErr = fmt.Errorf("cannot add table files: %w, missing: %v", ErrTableFileNotFound, remaining)
		}
	}
	for _, source := range sources {
		err := source.iterateAllChunks(ctx, func(c chunks.Chunk) {
			if checkErr != nil {
				return
			}
			checkDeps(c)
		}, stats)
		if err != nil {
			checkErr = errors.Join(err, checkErr)
		}
		if checkErr != nil {
			break
		}
	}
	return checkErr
}

func (nbs *NomsBlockStore) addTableFilesToManifest(ctx context.Context, fileIdToNumChunks map[string]int, getAddrs chunks.InsertAddrsCurry, makeRefCheck func(recordOldGen func([]tableSpec)) func([]hasRecord) (hash.HashSet, error), srcs chunkSourceSet, oldGen *NomsBlockStore) error {
	fileIdHashToNumChunks := make(map[hash.Hash]uint32)
	// Files which have no chunks are not added, but it has to be true that they do not.
	filesToOpen := make(map[hash.Hash]uint32)
	for fileId, numChunks := range fileIdToNumChunks {
		fileIdHash, ok := hash.MaybeParse(fileId)
		if !ok {
			return errors.New("invalid base32 encoded hash: " + fileId)
		}
		chunkCount, err := checkedFileChunkCount(fileId, numChunks)
		if err != nil {
			return err
		}
		if chunkCount > 0 {
			fileIdHashToNumChunks[fileIdHash] = chunkCount
		}
		if chunkCount > 0 || !isJournalAddr(fileIdHash) {
			filesToOpen[fileIdHash] = chunkCount
		}
	}

	if len(filesToOpen) == 0 {
		return nil
	}
	if nbs.isActiveReadOrPaired(ctx) || (oldGen != nil && oldGen.isActiveRead(ctx)) {
		return chunks.ErrGCGenerationExpired
	}

	for {
		if oldGen != nil {
			var oldDeferred []*tableSet
			oldGen.mu.Lock()
			var recErr error
			if oldGen.hasPendingRecoveryLocked() {
				if oldGen.outstandingReads > 0 {
					recErr = chunks.ErrGCGenerationExpired
				} else {
					recErr = oldGen.reconcileBeforeMaintenanceLocked(ctx, &oldDeferred)
				}
			}
			oldGen.mu.Unlock()
			recErr = errors.Join(recErr, oldGen.finishDeferredCloses(oldDeferred))
			if recErr != nil {
				return fmt.Errorf("addTableFiles, oldGen reconcile: %w", recErr)
			}
		}

		// Open chunk sources for each of the fileIdHashToNumChunks files.
		// This is done with the lock held. We also inspect |gcGen| and table
		// baselines at this time so that we can ensure our view of the store is
		// still accurate when we add these files to the store if all the sanity
		// checks pass.
		var openDeferred []*tableSet
		sources, err := nbs.openChunkSourcesForManifestUpdateAndRebase(ctx, filesToOpen, srcs, oldGen, &openDeferred)
		err = errors.Join(err, nbs.finishDeferredCloses(openDeferred))
		if err != nil {
			if sources.sources != nil {
				sources.sources.close()
			}
			return fmt.Errorf("addTableFiles, openChunkSources: %w", err)
		}
		for h, source := range sources.sources {
			if _, ok := fileIdHashToNumChunks[h]; !ok {
				source.close()
				delete(sources.sources, h)
			}
		}
		if len(fileIdHashToNumChunks) == 0 {
			return nil
		}
		var validatedBaseline *validatedImportBaseline
		if makeRefCheck != nil && nbs.canReadChunks() {
			if sources.root.IsEmpty() {
				validatedBaseline = &validatedImportBaseline{
					requireEmptyRoot: true,
					oldGen:           oldGen,
				}
			} else {
				validatedBaseline = &validatedImportBaseline{
					gcSwapCount:     sources.gcSwapCount,
					specs:           make(hash.HashSet, len(sources.specs)),
					oldGen:          oldGen,
					oldGenGCGen:     sources.oldGenGCGen,
					oldGenSwapCount: sources.oldGenSwapCount,
					oldGenSpecs:     make(hash.HashSet, len(sources.oldGenSpecs)),
				}
				for _, s := range sources.specs {
					validatedBaseline.specs.Insert(s.name)
				}
				for _, s := range sources.oldGenSpecs {
					validatedBaseline.oldGenSpecs.Insert(s.name)
				}
				var recordOldGen func([]tableSpec)
				if oldGen != nil {
					recordOldGen = func(specs []tableSpec) {
						for _, s := range specs {
							validatedBaseline.oldGenSpecs.Insert(s.name)
						}
					}
				}
				refCheck := getRefCheck(nbs, makeRefCheck(recordOldGen), sources.sources, validatedBaseline)
				err = refCheckAllSources(ctx, getAddrs, refCheck, sources.sources, nbs.stats)
				if err != nil {
					sources.sources.close()
					return fmt.Errorf("addTableFiles, refCheckAllSources: %w", err)
				}
			}
		}

		// At this point, the added files are consistent with our view of the store.
		// We add them to the set of table files in the store.
		var deferred []*tableSet
		_, gcGenMismatch, err := nbs.updateManifestAddFiles(ctx, fileIdHashToNumChunks, nil, &sources.gcGen, validatedBaseline, sources.sources, &deferred)
		sources.sources.close()
		err = errors.Join(err, nbs.finishDeferredCloses(deferred))
		if err != nil {
			return fmt.Errorf("addTableFiles, updateManifestAddFiles: %w", err)
		} else if gcGenMismatch {
			// A gcGenMismatch means that the store (or oldGen) changed out from
			// under us as we were running these checks. Rebase our view before
			// retrying so openChunkSourcesForManifestUpdateAndRebase sees the
			// updated state.
			if oldGen != nil {
				if rerr := oldGen.Rebase(ctx); rerr != nil {
					return fmt.Errorf("addTableFiles, oldGen Rebase: %w", rerr)
				}
			}
			if rerr := nbs.Rebase(ctx); rerr != nil {
				return fmt.Errorf("addTableFiles, Rebase: %w", rerr)
			}
			continue
		}

		return nil
	}
}

type validatedImportBaseline struct {
	requireEmptyRoot bool
	gcSwapCount      uint64
	specs            hash.HashSet

	oldGen          *NomsBlockStore
	oldGenGCGen     hash.Hash
	oldGenSwapCount uint64
	oldGenSpecs     hash.HashSet
}

type openChunkSourcesResult struct {
	sources         chunkSourceSet
	gcGen           hash.Hash
	root            hash.Hash
	gcSwapCount     uint64
	specs           []tableSpec
	oldGenGCGen     hash.Hash
	oldGenSwapCount uint64
	oldGenSpecs     []tableSpec
}

func (nbs *NomsBlockStore) openChunkSourcesForManifestUpdateAndRebase(ctx context.Context, files map[hash.Hash]uint32, existing chunkSourceSet, oldGen *NomsBlockStore, deferred *[]*tableSet) (openChunkSourcesResult, error) {
	return nbs.openAddedChunkSources(ctx, files, existing, oldGen, deferred)
}

func (nbs *NomsBlockStore) openChunkSourcesForManifestUpdate(ctx context.Context, files map[hash.Hash]uint32, existing chunkSourceSet, oldGen *NomsBlockStore, deferred *[]*tableSet) (openChunkSourcesResult, error) {
	nbs.mu.Lock()
	defer nbs.mu.Unlock()
	if nbs.closed {
		return openChunkSourcesResult{}, chunks.ErrStoreClosed
	}
	if nbs.hasPendingRecoveryLocked() {
		if err := nbs.reconcileBeforeMaintenanceLocked(ctx, deferred); err != nil {
			return openChunkSourcesResult{}, err
		}
	}
	var oldGenGCGen hash.Hash
	var oldGenSwapCount uint64
	var oldGenSpecs []tableSpec
	if oldGen != nil {
		// Fail fast with a retryable conflict instead of waiting for EndGC:
		// SQL full GC waits for outstanding commands (e.g. DOLT_FETCH) at its
		// safepoint before reaching EndGC, so blocking here would deadlock.
		if nbs.gcInProgress && nbs.gcMode == chunks.GCMode_Full {
			return openChunkSourcesResult{}, chunks.ErrGCGenerationExpired
		}
		oldGen.mu.RLock()
		if oldGen.gcInProgress {
			oldGen.mu.RUnlock()
			return openChunkSourcesResult{}, chunks.ErrGCGenerationExpired
		}
		if oldGen.hasPendingRecoveryLocked() {
			oldGen.mu.RUnlock()
			return openChunkSourcesResult{}, errOldGenReconcilePending
		}
		oldGenGCGen = oldGen.upstream.gcGen
		oldGenSwapCount = oldGen.gcSwapCount
		oldGenSpecs = append([]tableSpec(nil), oldGen.upstream.specs...)
		oldGen.mu.RUnlock()
	}
	// These files are being admitted into the store from outside it --- a
	// push, a pull, a manual AddTableFiles. We run the more expensive deep
	// validation here, before we add them to the store and take a dependency
	// on them.
	sources, err := nbs.tables.openForAdd(ctx, files, existing, addedFileOpts(openOpts{deepValidate: true}), nbs.stats)
	if err != nil {
		return openChunkSourcesResult{}, err
	}
	return openChunkSourcesResult{
		sources:         sources,
		gcGen:           nbs.upstream.gcGen,
		root:            nbs.upstream.root,
		gcSwapCount:     nbs.gcSwapCount,
		specs:           append([]tableSpec(nil), nbs.upstream.specs...),
		oldGenGCGen:     oldGenGCGen,
		oldGenSwapCount: oldGenSwapCount,
		oldGenSpecs:     oldGenSpecs,
	}, nil
}

// PruneTableFiles deletes old table files that are no longer referenced in the manifest.
func (nbs *NomsBlockStore) PruneTableFiles(ctx context.Context) (err error) {
	if err := nbs.ensureLoad(ctx); err != nil {
		return err
	}
	valctx.ValidateContext(ctx)
	return nbs.pruneTableFiles(ctx)
}

func (nbs *NomsBlockStore) pruneTableFiles(ctx context.Context) (err error) {
	if nbs.isActiveReadOrPaired(ctx) {
		return chunks.ErrGCGenerationExpired
	}
	// Reconcile stale/uncertain manifest state and snapshot in-memory upstream
	// references BEFORE acquiring ftp.pruneMu.Lock() so rebase's ftp.Open
	// (which takes ftp.pruneMu.RLock()) never deadlocks and lock ordering stays
	// strictly nbs.mu -> ftp.pruneMu -> {ftp.mu, fm.lockMu->fm.lock, j.manifestMu}.
	// Track activePrunes so Close() drains this pass before releasing locks.
	var deferred []*tableSet
	nbs.mu.Lock()
	if nbs.closed {
		nbs.mu.Unlock()
		return chunks.ErrStoreClosed
	}
	nbs.activePrunes++
	releasePrune := func() {
		nbs.mu.Lock()
		nbs.activePrunes--
		if nbs.activePrunes == 0 {
			nbs.conjoinOpCond.Broadcast()
		}
		nbs.mu.Unlock()
	}
	if err := nbs.reconcileBeforeMaintenanceLocked(ctx, &deferred); err != nil {
		nbs.mu.Unlock()
		err = errors.Join(err, nbs.finishDeferredCloses(deferred))
		releasePrune()
		return err
	}
	upstream := nbs.upstreamReferencesLocked()
	nbs.mu.Unlock()
	defer releasePrune()
	if cerr := nbs.finishDeferredCloses(deferred); cerr != nil {
		return cerr
	}
	nbs.pendingTableSetCloses.Wait()

	if ftp, ok := nbs.persister.(*fsTablePersister); ok {
		if locker, ok := nbs.manifest.(manifestLocker); ok {
			lock := func(ctx context.Context) (hash.HashSet, func() error, error) {
				lm, err := locker.LockManifest(ctx)
				if err != nil {
					return nil, nil, err
				}
				referenced := make(hash.HashSet, len(upstream)+len(lm.contents.specs)+len(lm.contents.appendix))
				maps.Copy(referenced, upstream)
				if lm.exists {
					addSpecsAndAppendix(referenced, lm.contents)
				}
				return referenced, lm.unlock, nil
			}
			return ftp.pruneWithKeepers(ctx, nil, lock)
		}
		return ftp.PruneTableFiles(ctx)
	}
	if cj := nbs.chunkJournal(); cj != nil {
		return cj.pruneTableFilesWithKeepers(ctx, upstream, nil)
	}
	return nbs.persister.PruneTableFiles(ctx)
}

// PruneUnreferencedWithGrace implements [GracePruner]. Only plain local-file
// stores (with a manifestLocker) support it; journaled stores and other store
// types return ErrGracePruneUnsupported.
func (nbs *NomsBlockStore) PruneUnreferencedWithGrace(ctx context.Context, grace time.Duration) (PruneStats, error) {
	if err := nbs.ensureLoad(ctx); err != nil {
		return PruneStats{}, err
	}
	valctx.ValidateContext(ctx)
	if nbs.isActiveReadOrPaired(ctx) {
		return PruneStats{}, chunks.ErrGCGenerationExpired
	}

	ftp, ok := nbs.persister.(*fsTablePersister)
	if !ok {
		return PruneStats{}, ErrGracePruneUnsupported
	}
	// A prune deletes files a manifest update is about to depend on unless the
	// two are serialized, so a manifest that cannot be locked cannot be pruned.
	locker, ok := nbs.manifest.(manifestLocker)
	if !ok {
		return PruneStats{}, ErrGracePruneUnsupported
	}

	// Reconcile any stale/uncertain manifest state and snapshot what this store
	// has rebased to before the persister's prune lock is taken, not under it:
	// readers hold nbs.mu while taking that lock's read side, so acquiring
	// nbs.mu underneath it would invert the order and deadlock.
	var deferred []*tableSet
	nbs.mu.Lock()
	if nbs.closed {
		nbs.mu.Unlock()
		return PruneStats{}, chunks.ErrStoreClosed
	}
	nbs.activePrunes++
	releasePrune := func() {
		nbs.mu.Lock()
		nbs.activePrunes--
		if nbs.activePrunes == 0 {
			nbs.conjoinOpCond.Broadcast()
		}
		nbs.mu.Unlock()
	}
	if err := nbs.reconcileBeforeMaintenanceLocked(ctx, &deferred); err != nil {
		nbs.mu.Unlock()
		err = errors.Join(err, nbs.finishDeferredCloses(deferred))
		releasePrune()
		return PruneStats{}, err
	}
	upstream := nbs.upstreamReferencesLocked()
	nbs.mu.Unlock()
	defer releasePrune()
	if cerr := nbs.finishDeferredCloses(deferred); cerr != nil {
		return PruneStats{}, cerr
	}
	nbs.pendingTableSetCloses.Wait()

	lock := func(ctx context.Context) (hash.HashSet, func() error, error) {
		lm, err := locker.LockManifest(ctx)
		if err != nil {
			return nil, nil, err
		}
		referenced := make(hash.HashSet, len(upstream)+len(lm.contents.specs)+len(lm.contents.appendix))
		maps.Copy(referenced, upstream)
		if lm.exists {
			addSpecsAndAppendix(referenced, lm.contents)
		}
		return referenced, lm.unlock, nil
	}
	return ftp.pruneUnreferencedWithGrace(ctx, grace, lock)
}

// upstreamReferences returns the table files currently referenced by
// |nbs.upstream| plus any retained uncertain-publication / unrebased hashes.
func (nbs *NomsBlockStore) upstreamReferences() hash.HashSet {
	nbs.mu.Lock()
	defer nbs.mu.Unlock()
	return nbs.upstreamReferencesLocked()
}

func (nbs *NomsBlockStore) upstreamReferencesLocked() hash.HashSet {
	referenced := make(hash.HashSet, len(nbs.upstream.specs)+len(nbs.upstream.appendix)+len(nbs.retainedTableHashes))
	addSpecsAndAppendix(referenced, nbs.upstream)
	maps.Copy(referenced, nbs.retainedTableHashes)
	return referenced
}

func addSpecsAndAppendix(referenced map[hash.Hash]struct{}, contents manifestContents) {
	for _, s := range contents.specs {
		referenced[s.name] = struct{}{}
	}
	for _, s := range contents.appendix {
		referenced[s.name] = struct{}{}
	}
}

func (nbs *NomsBlockStore) BeginGC(ctx context.Context, keeper func(hash.Hash) bool, mode chunks.GCMode) error {
	if err := nbs.ensureLoad(ctx); err != nil {
		return err
	}
	if nbs.isActiveReadOrPaired(ctx) {
		return chunks.ErrGCGenerationExpired
	}
	nbs.mu.Lock()
	defer nbs.mu.Unlock()
	return nbs.lockedBeginGCWithMode(ctx, keeper, mode)
}

// lockedBeginGC performs the work of BeginGC with nbs.mu already held.
func (nbs *NomsBlockStore) lockedBeginGC(ctx context.Context, keeper func(hash.Hash) bool) error {
	return nbs.lockedBeginGCWithMode(ctx, keeper, chunks.GCMode_Default)
}

func (nbs *NomsBlockStore) lockedBeginGCWithMode(ctx context.Context, keeper func(hash.Hash) bool, mode chunks.GCMode) error {
	if nbs.isActiveReadOrPaired(ctx) {
		return chunks.ErrGCGenerationExpired
	}
	// Block until there is no ongoing conjoin...
	for nbs.conjoinOp != nil {
		if nbs._testDrainWaitHook != nil {
			nbs._testDrainWaitHook()
		}
		nbs.conjoinOpCond.Wait()
	}
	if nbs.gcInProgress || nbs.gcInstallPending {
		return errors.New("gc already in progress")
	}

	// Disable conjoin during GC. The GC process can land new
	// table files in the store, can continue to reference them by
	// their file id, and can later ask the store to swap
	// exclusively to them. In order for all of that to work
	// without too much complication, it is simplest to prevent
	// conjoin while GC is ongoing.
	//
	// Doing this here does _not_ prevent conjoin from running
	// against the OldGen during a normal generation collection,
	// because the OldGen is not in |gcInProgress| during that
	// operation. That's because nothing is actually being
	// collected from the old gen - things are only being added.
	// In that case, we don't need to refer to any specific files
	// that have been added to the store later in the process,
	// either in HasMany filters or in SwapTables.
	//
	// The end result is that BeginGC/EndGC gets called on
	// NomsBlockStore only when we are getting ready to build a
	// table file and swap to it. In such a case, conjoin is
	// likely to be wasted work anyway. Most table files are about
	// to be deleted.
	//
	// This must happen before we drop |nbs.mu| to drain readers below,
	// or a new conjoin could start while we are waiting.
	nbs.DisableConjoin()

	// Installing the keeper has to be a barrier. A read which sampled
	// the previous keeper can still be running against a table set
	// with |nbs.mu| released, and installing over it would let it
	// return chunks with no read dependency taken on them.
	nbs.gcInstallPending = true
	if err := nbs.drainOutstandingReads(ctx); err != nil {
		nbs.gcInstallPending = false
		nbs.RestoreDefaultConjoinBehavior()
		nbs.gcCond.Broadcast()
		return err
	}
	// Reconcile any uncertain manifest state BEFORE BeginGC returns so GC's
	// Root() sampling observes the durable on-disk root instead of marking an
	// older root and later pairing a reconciled newer root with those tables.
	// Acquire swapMu only AFTER draining outstanding readers (avoiding ABBA
	// deadlock with oldGen GetMany callbacks that perform generational writes)
	// while gcInstallPending and DisableConjoin keep new reads/conjoins parked.
	for nbs.hasPendingRecoveryLocked() {
		var deferred []*tableSet
		nbs.mu.Unlock()
		nbs.swapMu.Lock()
		nbs.mu.Lock()
		var recErr error
		if nbs.closed {
			recErr = chunks.ErrStoreClosed
		} else if nbs.hasPendingRecoveryLocked() {
			recErr = nbs.reconcileBeforeMaintenanceLocked(ctx, &deferred)
		}
		nbs.swapMu.Unlock()
		if len(deferred) > 0 {
			nbs.mu.Unlock()
			cerr := nbs.finishDeferredCloses(deferred)
			nbs.mu.Lock()
			recErr = errors.Join(recErr, cerr)
			if recErr == nil && nbs.closed {
				recErr = chunks.ErrStoreClosed
			}
		}
		if recErr != nil {
			nbs.gcInstallPending = false
			nbs.RestoreDefaultConjoinBehavior()
			nbs.gcCond.Broadcast()
			return recErr
		}
	}

	nbs.gcInProgress = true
	nbs.gcMode = mode
	nbs.gcCycleCounter++
	nbs.keeperFunc = keeper
	nbs.gcRootMovedByRecovery = false
	nbs.gcInstallPending = false
	nbs.gcCond.Broadcast()
	return nil
}

func (nbs *NomsBlockStore) EndGC(_ chunks.GCMode) {
	nbs.gcCond.L.Lock()
	defer nbs.gcCond.L.Unlock()
	nbs.lockedEndGC()
}

// lockedEndGC performs the work of EndGC with nbs.mu already held.
func (nbs *NomsBlockStore) lockedEndGC() {
	if !nbs.gcInProgress {
		panic("EndGC called when gc was not in progress")
	}
	for nbs.outstandingReads > 0 {
		nbs.gcCond.Wait()
	}
	nbs.RestoreDefaultConjoinBehavior()
	nbs.gcInProgress = false
	nbs.gcMode = chunks.GCMode_Default
	nbs.keeperFunc = nil
	nbs.gcRootMovedByRecovery = false
	nbs.gcCond.Broadcast()
}

// beginRead is called with |nbs.mu| held, immediately before the caller
// releases the lock and reads against a table set it took from the
// store. It registers the read and returns the |keeper| and GC |cycle|
// the read must use; the caller must not release |nbs.mu| in between,
// or they can be replaced before the read is registered.
//
// The read must be bracketed by a call to the returned |endRead|, with
// |nbs.mu| held. A GC in progress when this returns cannot finish until
// then.
func (nbs *NomsBlockStore) beginRead() (keeper keeperF, endRead func(), cycle uint64) {
	keeper, endRead, cycle, _ = nbs.beginReadWithToken()
	return keeper, endRead, cycle
}

// beginReadWithToken registers an unlocked read and returns an activeReadToken
// whose active flag is cleared inside endRead() while holding nbs.mu, before
// outstandingReads decrements and wakes drainOutstandingReads / EndGC.
func (nbs *NomsBlockStore) beginReadWithToken() (keeper keeperF, endRead func(), cycle uint64, token *activeReadToken) {
	nbs.outstandingReads += 1
	token = &activeReadToken{store: nbs}
	token.active.Store(true)
	return nbs.keeperFunc, func() {
		token.active.Store(false)
		nbs.outstandingReads -= 1
		if nbs.outstandingReads < 0 {
			panic("impossible")
		}
		nbs.gcCond.Broadcast()
	}, nbs.gcCycleCounter, token
}

// waitForGCInstall blocks while a GC is waiting to install its keeper.
// Called with |nbs.mu| held, which it releases while it blocks.
//
// Read paths call this at the top of their locked section, before the
// memtable is consulted and before |beginRead|. Parking in |beginRead|
// instead would miss the memtable, which is served with |nbs.mu| held,
// and a read spanning both would return half its chunks under the old
// keeper and half under the new one.
//
// A read parked here has registered no read, so it cannot hold up the
// drain it is waiting for. A nested read issued from inside an already
// admitted GetMany callback on this store (whose activeReadToken is still
// live) cannot park here without deadlocking the drain it holds open, and
// safely proceeds under the outer callback's pre-install keeper.
func (nbs *NomsBlockStore) waitForGCInstall(ctx context.Context) error {
	if !nbs.gcInstallPending || nbs.isActiveRead(ctx) {
		return nil
	}
	if nbs.pairedGenStore != nil && nbs.pairedGenStore.isActiveRead(ctx) {
		// A callback active in the paired generation cannot park behind this
		// store's install drain without risking cross-generation deadlock when
		// both generations begin GC concurrently, and must not bypass this
		// store's install barrier either.
		return chunks.ErrGCGenerationExpired
	}
	defer nbs.broadcastOnCancel(ctx)()
	for nbs.gcInstallPending && ctx.Err() == nil {
		nbs.gcCond.Wait()
	}
	return ctx.Err()
}

// drainOutstandingReads blocks until no unlocked reads are running
// against a table set they took from this store. Called with |nbs.mu|
// held, which it releases while it blocks. |nbs.gcInstallPending| must
// already be set, or a steady read load can keep the count from ever
// reaching zero.
func (nbs *NomsBlockStore) drainOutstandingReads(ctx context.Context) error {
	if nbs.outstandingReads == 0 {
		return nil
	}
	defer nbs.broadcastOnCancel(ctx)()
	for nbs.outstandingReads > 0 && ctx.Err() == nil {
		nbs.gcCond.Wait()
	}
	return ctx.Err()
}

func (nbs *NomsBlockStore) MarkAndSweepChunks(ctx context.Context, getAddrs chunks.GetAddrs, filter chunks.HasManyFunc, dest chunks.ChunkStore, gcConfig chunks.GCConfig, incrementalUpdateManifest bool) (chunks.MarkAndSweeper, error) {
	if err := nbs.ensureLoad(ctx); err != nil {
		return nil, err
	}
	valctx.ValidateContext(ctx)
	return markAndSweepChunks(ctx, nbs, nbs, dest, getAddrs, filter, gcConfig, incrementalUpdateManifest)
}

// Returns true if this NomsBlockStore instance is carrying local
// changes which wouldn't be reflected in a GCGen.
func (nbs *NomsBlockStore) hasLocalGCNovelty() bool {
	if nbs.memtable != nil {
		return true
	}
	if len(nbs.tables.novel) != 0 {
		return true
	}
	if cj := nbs.chunkJournal(); cj != nil && cj.wr != nil {
		return true
	}
	return false
}

func markAndSweepChunks(ctx context.Context, nbs *NomsBlockStore, src CompressedChunkStoreForGC, dest chunks.ChunkStore, getAddrs chunks.GetAddrs, filter chunks.HasManyFunc, gcConfig chunks.GCConfig, incrementalUpdateManifest bool) (chunks.MarkAndSweeper, error) {
	ops, err := nbs.SupportedOperations(ctx)
	if err != nil {
		return nil, err
	}
	if !ops.CanGC || !ops.CanPrune {
		return nil, chunks.ErrUnsupportedOperation
	}

	precheck := func() error {
		nbs.mu.RLock()
		defer nbs.mu.RUnlock()

		sameSpecs := func(upstreamSrcs chunkSourceSet, contents manifestContents) bool {
			upstreams := make(map[hash.Hash]struct{})
			for k := range upstreamSrcs {
				upstreams[k] = struct{}{}
			}
			for _, spec := range contents.specs {
				delete(upstreams, spec.name)
			}
			return len(upstreams) == 0
		}

		if nbs.hasLocalGCNovelty() || !sameSpecs(nbs.tables.upstream, nbs.upstream) {
			// If we have any novelty or if we have different table files than
			// upstream, the precheck always succeeds and we go ahead and run
			// a GC.
			return nil
		}

		// Check to see if the specs have changed since last gc. If they haven't bail early.
		gcGenCheck := generateLockHash(nbs.upstream.root, nbs.upstream.specs, nbs.upstream.appendix, []byte("full"))
		if nbs.upstream.gcGen == gcGenCheck {
			return chunks.ErrNothingToCollect
		}
		if gcConfig.Mode != chunks.GCMode_Full {
			// Allow a non-full GC to match the no-op work check as well.
			gcGenCheck := generateLockHash(nbs.upstream.root, nbs.upstream.specs, nbs.upstream.appendix, nil)
			if nbs.upstream.gcGen == gcGenCheck {
				return chunks.ErrNothingToCollect
			}
		}
		return nil
	}
	err = precheck()
	if err != nil {
		return nil, err
	}

	var destNBS *NomsBlockStore
	if dest != nil {
		switch typed := dest.(type) {
		case *NomsBlockStore:
			destNBS = typed
		case NBSMetricWrapper:
			destNBS = typed.nbs
		default:
			return nil, fmt.Errorf("cannot MarkAndSweep into a non-NomsBlockStore ChunkStore: %w", chunks.ErrUnsupportedOperation)
		}
	} else {
		destNBS = nbs
	}
	if err := destNBS.ensureLoad(ctx); err != nil {
		return nil, err
	}

	if err := nbs.checkGC(destNBS); err != nil {
		return nil, err
	}

	tfp, ok := destNBS.persister.(tableFilePersister)
	if !ok {
		return nil, fmt.Errorf("NBS does not support copying garbage collection")
	}

	// If incremental garbage collection is enabled (IncrementalFileSize > 0),
	// we will write leaf chunks to a different chunk file which is periodically finalized and replaced
	// with a new writer.
	//
	// Only leaf chunks can go there if the files are added to the manifest as they are finished,
	// because the destination must never contain a chunk without also containing everything it
	// references. A full GC instead swaps in all of its files at the end, so nothing sees them until
	// they are complete, and it can split up everything it writes.
	writeIncremental := gcConfig.IncrementalFileSize != chunks.IncrementalGCTablesDisabled
	rotateAll := writeIncremental &&
		gcConfig.Mode == chunks.GCMode_Full &&
		!incrementalUpdateManifest &&
		gcConfig.ArchiveLevel == chunks.NoArchive

	// Only open the writers which will be written to.
	var gcc *gcCopier
	if !rotateAll {
		gcc, err = destNBS.newGCCopier(gcConfig.ArchiveLevel, tfp)
		if err != nil {
			return nil, err
		}
	}
	var incrementalGcc *rotatingGCCopier
	if writeIncremental {
		incrementalGcc, err = newRotatingGCCopier(gcConfig.ArchiveLevel, tfp, destNBS, gcConfig.IncrementalFileSize, incrementalUpdateManifest)
		if err != nil {
			if gcc != nil {
				err = errors.Join(err, gcc.cancel(ctx))
			}
			return nil, err
		}
	}

	return &markAndSweeper{
		src:              src,
		dest:             destNBS,
		getAddrs:         getAddrs,
		filter:           filter,
		visited:          make(hash.HashSet),
		tfp:              tfp,
		gcc:              gcc,
		gcConfig:         gcConfig,
		incrementalGcc:   incrementalGcc,
		writeIncremental: writeIncremental,
		rotateAll:        rotateAll,
	}, nil
}

type markAndSweeper struct {
	src      CompressedChunkStoreForGC
	dest     *NomsBlockStore
	getAddrs chunks.GetAddrs
	filter   chunks.HasManyFunc

	// visited is what has been written through |gcc|. What has been written
	// through |incrementalGcc| is looked up in the files themselves.
	visited hash.HashSet

	tfp      tableFilePersister
	gcConfig chunks.GCConfig

	// writeIncremental is whether chunks are written through |incrementalGcc|,
	// and rotateAll is whether that goes for all of them or only for leaves.
	// Either copier is nil when this GC has nothing to write through it.
	writeIncremental bool
	rotateAll        bool
	gcc              *gcCopier
	incrementalGcc   *rotatingGCCopier
	specs            []tableSpec

	// Where the sweeper is in its lifecycle. This is tracked separately from
	// the copiers, because a missing copier can also mean there was nothing to
	// write through it. finalizing is set by the first call to Finalize, however
	// that goes, and failure is the first error of either SaveHashes or Finalize.
	finalizing bool
	closed     bool
	failure    error
}

var errSweeperClosed = errors.New("mark and sweep is already closed")
var errSweeperFinalized = errors.New("mark and sweep is already finalized")

// checkOpen returns an error unless more chunks can be saved, or the ones which
// have been can be finalized. After a failure neither is safe: what was written
// is missing chunks which it references, and nothing remembers which.
func (i *markAndSweeper) checkOpen() error {
	switch {
	case i.failure != nil:
		return fmt.Errorf("mark and sweep has already failed: %w", i.failure)
	case i.closed:
		return errSweeperClosed
	case i.finalizing:
		return errSweeperFinalized
	default:
		return nil
	}
}

func (i *markAndSweeper) SaveHashes(ctx context.Context, toVisit hash.HashSet) error {
	valctx.ValidateContext(ctx)

	if err := i.checkOpen(); err != nil {
		return fmt.Errorf("SaveHashes: %w", err)
	}
	if err := i.saveHashes(ctx, toVisit); err != nil {
		i.failure = err
		return err
	}
	return nil
}

func (i *markAndSweeper) saveHashes(ctx context.Context, toVisit hash.HashSet) error {
	var err error
	var mu sync.Mutex

	// Each pass deletes from |toVisit| in place. The caller's set is not ours to
	// modify, but every later one is a |nextToVisit| nobody else has seen.
	toVisit = toVisit.Copy()

	for {
		// We manually check context here, because in some cases
		// the work we are doing here does not result in a timely
		// error once the context is canceled.
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}

		// We must wait here for all pending incremental chunk files to be written
		// and the tableSet updated. Otherwise, we might not filter out
		// chunks that have already been written during this walk.
		err = i.incrementalGcc.waitForPendingChunkFiles()
		if err != nil {
			return err
		}

		for h := range toVisit {
			if i.visited.Has(h) || i.incrementalGcc.containsChunk(h) {
				delete(toVisit, h)
			}
		}
		if i.incrementalGcc != nil {
			err = i.incrementalGcc.specs.removePresent(ctx, toVisit)
			if err != nil {
				return err
			}
		}
		// What |filter| returns may be shared with it, so |wave| is only read.
		wave, err := i.filter(ctx, toVisit)
		if err != nil {
			return err
		}
		if len(wave) == 0 {
			break
		}

		nextToVisit := make(hash.HashSet)

		found := 0
		var addErr error
		// Do not shadow |ctx| with the short-lived read callback context:
		// incrementalGcc.addChunk may launch an asynchronous rotate/finalizer
		// goroutine that outlives this getManyCompressed call (whose errgroup
		// cancels the callback context when Wait returns), so it must inherit
		// SaveHashes's owning GC context.
		err = i.src.getManyCompressed(ctx, wave, func(_ context.Context, tc ToChunker) {
			// Decompress before taking |mu|, so that concurrent reads are not
			// serialized behind it. The error waits for |mu| below, where it
			// cannot replace one which got there first.
			var c chunks.Chunk
			var chunkErr error
			if !tc.IsGhost() {
				mu.Lock()
				failed := addErr != nil
				mu.Unlock()
				if failed {
					return
				}
				c, chunkErr = tc.ToChunk()
			}

			mu.Lock()
			defer mu.Unlock()
			if addErr != nil {
				return
			}
			found += 1
			if tc.IsGhost() {
				// Ghost chunks encountered on the walk can be left alone --- they
				// do not bring their dependencies, and because of how generational
				// store works, they will still be ghost chunks
				// in the store after the GC is finished.
				return
			}
			if chunkErr != nil {
				addErr = chunkErr
				return
			}
			if c.IsEmpty() {
				// There is nothing in it for |getAddrs| to look at.
				addErr = fmt.Errorf("chunk %s: %w", tc.Hash().String(), errEmptyChunk)
				return
			}
			isLeaf := true
			// |getAddrs| makes no promise to be safe for concurrent use, so it
			// stays under |mu|.
			addErr = i.getAddrs(c, func(h hash.Hash) error {
				isLeaf = false
				nextToVisit.Insert(h)
				return nil
			})
			if addErr != nil {
				return
			}

			// To maintain the invariant that the destination only contains references to other chunks in
			// the destination, we can only safely write leaf chunks into incremental chunk files, unless
			// none of those files are visible in the destination until all of them are.
			if i.writeIncremental && (isLeaf || i.rotateAll) {
				addErr = i.incrementalGcc.addChunk(ctx, tc)
			} else {
				addErr = i.gcc.addChunk(ctx, tc)
				if addErr == nil {
					i.visited.Insert(tc.Hash())
				}
			}
		}, gcDependencyMode_NoDependency)
		if err != nil {
			return fmt.Errorf("SaveHashes, error calling getManyCompressed: %w", err)
		}
		if addErr != nil {
			return fmt.Errorf("SaveHashes, error calling gcc.addChunk: %w", addErr)
		}
		if found != len(wave) {
			return fmt.Errorf("dangling references requested during GC. GC not successful. %v", wave)
		}

		toVisit = nextToVisit

	}

	return nil
}

func (i *markAndSweeper) Finalize(ctx context.Context) (chunks.GCFinalizer, error) {
	valctx.ValidateContext(ctx)

	if err := i.checkOpen(); err != nil {
		return nil, fmt.Errorf("Finalize: %w", err)
	}
	i.finalizing = true
	finalizer, err := i.finalize(ctx)
	if err != nil {
		i.failure = err
		return nil, err
	}
	return finalizer, nil
}

func (i *markAndSweeper) finalize(ctx context.Context) (chunks.GCFinalizer, error) {
	// The walk is over. Writing and opening the table files below needs memory of
	// its own, so do not hold on to this while it happens.
	i.visited = nil

	var incrementalSources chunkSourceSet
	if i.incrementalGcc != nil {
		// we don't need to acquire the mutex on the specs because all other tasks that reference it have completed.
		incrementalSpecs, err := i.incrementalGcc.finalize(ctx)
		if err != nil {
			return nil, err
		}
		i.specs = append(i.specs, incrementalSpecs.specs...)
		incrementalSources = incrementalSpecs.sourceSet
	}

	if i.gcc != nil {
		specs, pendingHandle, err := i.gcc.copyTablesToDir(ctx)
		if err != nil {
			return nil, err
		}
		// Held until the files are open below, so nothing prunes them first.
		defer pendingHandle.Close()
		i.specs = append(i.specs, specs...)
		i.gcc = nil
	}

	files := make(map[hash.Hash]uint32, len(i.specs))
	for _, s := range i.specs {
		files[s.name] = s.chunkCount
	}
	var deferred []*tableSet
	result, err := i.dest.openChunkSourcesForManifestUpdateAndRebase(ctx, files, incrementalSources, nil, &deferred)
	err = errors.Join(err, i.dest.finishDeferredCloses(deferred))
	if err != nil {
		if result.sources != nil {
			result.sources.close()
		}
		return nil, err
	}

	return gcFinalizer{
		nbs:   i.dest,
		specs: i.specs,
		mode:  i.gcConfig.Mode,
		srcs:  result.sources,
	}, nil
}

func (i *markAndSweeper) Close(ctx context.Context) error {
	i.closed = true
	i.visited = nil
	var err error
	if i.gcc != nil {
		err = errors.Join(err, i.gcc.cancel(ctx))
		i.gcc = nil
	}
	if i.incrementalGcc != nil {
		err = errors.Join(err, i.incrementalGcc.cancel(ctx))
		i.incrementalGcc = nil
	}
	return err
}

type gcFinalizer struct {
	nbs   *NomsBlockStore
	specs []tableSpec
	mode  chunks.GCMode
	srcs  chunkSourceSet
}

func (gcf gcFinalizer) AddChunksToStore(ctx context.Context) (chunks.HasManyFunc, error) {
	var addrs []hash.Hash
	for _, spec := range gcf.specs {
		addrs = append(addrs, spec.name)
	}

	return gcf.srcs.hasMany, addTableFilesToManifest(ctx, gcf.nbs, gcf.specs, gcf.srcs)
}

func addTableFilesToManifest(ctx context.Context, nbs *NomsBlockStore, specs []tableSpec, srcs chunkSourceSet) error {
	fileIdToNumChunks := tableSpecsToMap(specs)
	return nbs.addTableFilesToManifest(ctx, fileIdToNumChunks, nil, nil, srcs, nil)
}

func (gcf gcFinalizer) SwapChunksInStore(ctx context.Context) error {
	return gcf.nbs.swapTables(ctx, gcf.specs, gcf.mode, gcf.srcs)
}

func (gcf gcFinalizer) Close() error {
	gcf.srcs.close()
	return nil
}

// beginIteration returns the chunk sources to iterate over, and a function which
// has to be called when that is done.
//
// The sources are clones, all from one table set, so whatever replaces and
// retires that table set does not affect them. An iteration can take as long as
// it takes to read the whole store, and its callback can use the store: fsck
// loads every chunk it is given. So it neither holds a reference to the table
// set nor registers as an outstanding read. Conjoins, commits and GC wait for
// those, while the reads made by the callback would wait for the GC.
//
// Like any clone, these keep a persister from removing the files they read.
//
// A clone of the journal is the exception, because it still reads through the
// journal writer, which a GC closes. |snapshotJournal| has to return a source
// which does not. Until it has, this is an outstanding read after all, which is
// what a GC waits for before it retires the journal. That ends before this
// returns, and so before there are any callbacks.
func (nbs *NomsBlockStore) beginIteration(ctx context.Context, snapshotJournal func(journalChunkSource, context.Context) (chunkSource, error)) (sources []chunkSource, end func() error, err error) {
	if err := nbs.ensureLoad(ctx); err != nil {
		return nil, nil, err
	}
	tables, endRead, err := func() (*tableSet, func(), error) {
		nbs.mu.Lock()
		defer nbs.mu.Unlock()
		if err := nbs.waitForGCInstall(ctx); err != nil {
			return nil, nil, err
		}
		if nbs.closed {
			return nil, nil, chunks.ErrStoreClosed
		}
		tables, err := nbs.tables.clone()
		if err != nil {
			return nil, nil, err
		}
		nbs.outstandingIterations++
		_, endRead, _ := nbs.beginRead()
		return tables, endRead, nil
	}()
	if err != nil {
		return nil, nil, err
	}

	var journal chunkSource
	finish := func() error {
		var err error
		if journal != nil {
			err = journal.close()
		}
		err = errors.Join(err, tables.close())
		nbs.mu.Lock()
		defer nbs.mu.Unlock()
		nbs.outstandingIterations--
		if nbs.outstandingIterations == 0 {
			nbs.conjoinOpCond.Broadcast()
		}
		return err
	}
	defer func() {
		nbs.mu.Lock()
		endRead()
		nbs.mu.Unlock()
		if err != nil {
			err = errors.Join(err, finish())
		}
	}()

	if nbs._testIterationPinnedHook != nil {
		nbs._testIterationPinnedHook()
	}
	sources = make([]chunkSource, 0, tables.Size())
	for src := range tables.distinct() {
		if jcs, ok := src.(journalChunkSource); ok {
			// There is only one, since they all have the same name.
			if journal, err = snapshotJournal(jcs, ctx); err != nil {
				return nil, nil, err
			}
			src = journal
		}
		sources = append(sources, src)
	}
	return sources, finish, nil
}

func (nbs *NomsBlockStore) IterateAllChunks(ctx context.Context, cb func(chunk chunks.Chunk)) (err error) {
	sources, end, err := nbs.beginIteration(ctx, journalChunkSource.streamSnapshot)
	if err != nil {
		return err
	}
	defer func() {
		if cerr := end(); err == nil {
			err = cerr
		}
	}()
	for _, v := range sources {
		err := v.iterateAllChunks(ctx, cb, nbs.stats)
		if err != nil {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	return nil
}

func (nbs *NomsBlockStore) TolerantIterateAllChunks(ctx context.Context, cb func(chunks.Chunk), errCb func(sourceFile string, err error)) (err error) {
	sources, end, err := nbs.beginIteration(ctx, journalChunkSource.tolerantSnapshot)
	if err != nil {
		return err
	}
	defer func() {
		if cerr := end(); err == nil {
			err = cerr
		}
	}()
	for _, v := range sources {
		fileName := v.hash().String() + v.suffix()
		v.tolerantIterateAllChunks(ctx, cb, func(err error) { errCb(fileName, err) }, nbs.stats)
		if ctx.Err() != nil {
			return nil
		}
	}
	return nil
}

func (nbs *NomsBlockStore) swapTables(ctx context.Context, specs []tableSpec, mode chunks.GCMode, srcs chunkSourceSet) (err error) {
	if nbs.isActiveReadOrPaired(ctx) {
		return chunks.ErrGCGenerationExpired
	}
	var deferred []*tableSet
	var cleanupErr error
	var retireID uint64
	var admitted bool
	defer func() {
		if admitted {
			nbs.mu.Lock()
			nbs.activePrunes--
			if nbs.activePrunes == 0 {
				nbs.conjoinOpCond.Broadcast()
			}
			nbs.mu.Unlock()
		}
	}()

	err = func() error {
		nbs.swapMu.Lock()
		defer nbs.swapMu.Unlock()
		nbs.mu.Lock()
		defer nbs.mu.Unlock()
		if nbs.closed {
			return chunks.ErrStoreClosed
		}
		nbs.activePrunes++
		admitted = true
		if nbs.hasPendingRecoveryLocked() {
			rootBefore := nbs.upstream.root
			if err := nbs.reconcileBeforeMaintenanceLocked(ctx, &deferred); err != nil {
				return err
			}
			if nbs.upstream.root != rootBefore {
				return errors.New("uncertain manifest recovery moved root during GC swap")
			}
		}
		if nbs.gcRootMovedByRecovery {
			return errors.New("uncertain manifest recovery moved root during GC")
		}
		if err := nbs.ensurePreservableV5AppendixLocked(); err != nil {
			return err
		}

		// Pre-open chunk sources for the new specs before updating the
		// manifest. This validates that the table files are on disk and
		// readable, and provides sources for rebase to clone from.
		files := make(map[hash.Hash]uint32, len(specs))
		for _, s := range specs {
			files[s.name] = s.chunkCount
		}
		// These are the table files GC just wrote, and they are about to become
		// the whole store, so deep-validate them before the manifest points at
		// them and the files they were copied from become collectable.
		opened, err := nbs.tables.openForAdd(ctx, files, srcs, openOpts{deepValidate: true}, nbs.stats)
		if err != nil {
			return fmt.Errorf("swapTables, openForAdd: %w", err)
		}
		defer opened.close()

		newLock := generateLockHash(nbs.upstream.root, specs, []tableSpec{}, nil)
		var extra []byte
		if mode == chunks.GCMode_Full {
			extra = []byte("full")
		}
		newGCGen := generateLockHash(nbs.upstream.root, specs, []tableSpec{}, extra)

		newContents := manifestContents{
			nbfVers: nbs.upstream.nbfVers,
			root:    nbs.upstream.root,
			lock:    newLock,
			gcGen:   newGCGen,
			specs:   specs,
		}

		var upstream manifestContents
		var retireJournal func(context.Context) error
		gcSwapAttempted := true
		cj := nbs.chunkJournal()
		if cj != nil {
			upstream, retireJournal, gcSwapAttempted, err = cj.updateGCGenDeferDrop(ctx, nbs.fatalBehavior, nbs.upstream.lock, newContents, nbs.stats, nbs._testSwapTablesWriteHook)
		} else {
			upstream, err = nbs.manifest.UpdateGCGen(ctx, nbs.fatalBehavior, nbs.upstream.lock, newContents, nbs.stats, nbs._testSwapTablesWriteHook)
		}
		if err != nil {
			nbs.noteManifestUpdateErrorLocked(err)
			if gcSwapAttempted && (nbs.dirSyncUncertain || nbs.needsReconcile || (cj != nil && cj.hasPendingReconcile())) {
				nbs.gcSwapCount++
				nbs.pendingGCSwap = true
			}
			return err
		}

		if upstream.lock != newContents.lock {
			return errors.New("concurrent manifest edit during GC, before swapTables. GC failed.")
		}
		nbs.gcSwapCount++

		// We purge the hasCache here, since |swapTables| is the only place where
		// chunks can actually be removed from the block store. Other times when
		// we update the table set, we are appending new table files to it, or
		// replacing table files in it with a file into which they were conjoined.
		nbs.hasCache.Purge()

		// replace nbs.tables.upstream with gc compacted tables
		ts, err := nbs.rebaseTablesLocked(ctx, upstream.specs, opened, false)
		if err != nil {
			nbs.notePostPublishRebaseFailureLocked(nbs.upstream, upstream)
			nbs.pendingGCSwap = true
			if retireJournal != nil {
				nbs.setPendingJournalRetireLocked(retireJournal, true)
			}
			return fmt.Errorf("swapTables, rebase: %w", err)
		}
		oldTables := nbs.tables
		nbs.tables, nbs.upstream = ts, upstream
		nbs.deferCloseTableSetLocked(&deferred, oldTables)

		// When this is called, we are at a safepoint in the GC process.
		// Install a clean tableSet without novel tables (draining any reader via
		// deferred close) rather than mutating nbs.tables.novel in place.
		novelDropped := true
		if len(nbs.tables.novel) > 0 {
			cleanTables, nerr := nbs.withoutNovelLocked()
			if nerr != nil {
				novelDropped = false
				nbs.pendingGCSwap = true
				if retireJournal != nil {
					nbs.setPendingJournalRetireLocked(retireJournal, true)
				}
				cleanupErr = errors.Join(cleanupErr, fmt.Errorf("swapTables, withoutNovel(): %w", nerr))
			} else {
				prev := nbs.tables
				nbs.tables = cleanTables
				nbs.deferCloseTableSetLocked(&deferred, prev)
			}
		}
		nbs.memtable = nil

		if retireJournal != nil && novelDropped {
			retireID = nbs.setPendingJournalRetireLocked(retireJournal, true)
		}
		return nil
	}()
	if cerr := nbs.finishDeferredCloses(deferred); cerr != nil {
		cleanupErr = errors.Join(cleanupErr, fmt.Errorf("swapTables, oldTables.close(): %w", cerr))
	}
	if err != nil {
		return errors.Join(err, cleanupErr)
	}
	nbs.pendingTableSetCloses.Wait()
	if retireID != 0 {
		nbs.mu.Lock()
		rerr := nbs.drainAndRetirePendingJournalLocked(ctx, retireID)
		nbs.mu.Unlock()
		if rerr != nil {
			if errors.Is(rerr, context.Canceled) || errors.Is(rerr, context.DeadlineExceeded) {
				cleanupErr = errors.Join(cleanupErr, rerr)
			} else {
				cleanupErr = errors.Join(cleanupErr, dherrors.Fatalf(nbs.fatalBehavior, "%w: error dropping journal writer during UpdateGCGen", rerr))
			}
		}
	}
	return cleanupErr
}

// CalcReads computes the number of IO operations necessary to fetch |hashes|.
func CalcReads(nbs *NomsBlockStore, hashes hash.HashSet, blockSize uint64, keeper keeperF) (int, bool, gcBehavior, error) {
	if err := nbs.ensureLoad(context.TODO()); err != nil {
		return 0, false, gcBehavior_Continue, err
	}
	reqs := toGetRecords(hashes)
	tables := func() *tableSet {
		nbs.mu.RLock()
		defer nbs.mu.RUnlock()
		if nbs.closed {
			return nil
		}
		nbs.tables.acquire()
		return nbs.tables
	}()
	if tables == nil {
		return 0, false, gcBehavior_Continue, chunks.ErrStoreClosed
	}
	defer tables.release()

	reads, split, remaining, gcb, err := tableSetCalcReads(tables, reqs, blockSize, keeper)
	if err != nil {
		return 0, false, gcb, err
	}
	if gcb != gcBehavior_Continue {
		return 0, false, gcb, nil
	}

	if remaining {
		return 0, false, gcBehavior_Continue, errors.New("failed to find all chunks")
	}

	return reads, split, gcb, err
}

// ConjoinTableFiles conjoins the specified table files into a single new table file.
// The storageIds slice contains the hash IDs of the table files to conjoin. If the slice is empty, then all
// files in oldgen are conjoined together.
// Returns the hash of the newly created conjoined table file.
func (nbs *NomsBlockStore) ConjoinTableFiles(ctx context.Context, storageIds []hash.Hash) (conjoined hash.Hash, err error) {
	if err := nbs.ensureLoad(ctx); err != nil {
		return hash.Hash{}, err
	}
	if nbs.isActiveReadOrPaired(ctx) {
		return hash.Hash{}, chunks.ErrGCGenerationExpired
	}
	nbs.mu.Lock()
	defer nbs.mu.Unlock()
	if nbs.closed {
		return hash.Hash{}, chunks.ErrStoreClosed
	}
	nbs.activePrunes++
	defer func() {
		nbs.activePrunes--
		if nbs.activePrunes == 0 {
			nbs.conjoinOpCond.Broadcast()
		}
	}()

	for nbs.hasPendingRecoveryLocked() {
		var recDeferred []*tableSet
		recErr := nbs.reconcileBeforeMaintenanceLocked(ctx, &recDeferred)
		if len(recDeferred) > 0 {
			nbs.mu.Unlock()
			cerr := nbs.finishDeferredCloses(recDeferred)
			nbs.mu.Lock()
			recErr = errors.Join(recErr, cerr)
		}
		if recErr != nil {
			return hash.Hash{}, recErr
		}
		if nbs.closed {
			return hash.Hash{}, chunks.ErrStoreClosed
		}
	}

	// If no storageIds provided, collect all table files from the current table set
	if len(storageIds) == 0 {
		for _, tf := range nbs.tables.upstream {
			storageIds = append(storageIds, tf.hash())
		}

		if len(storageIds) == 0 {
			return hash.Hash{}, errors.New("no table files to conjoin")
		}
	} else {
		// Validate user input
		for _, storageId := range storageIds {
			if !nbs.hasUpstreamTable(storageId) {
				return hash.Hash{}, errors.New("storage file not found: " + storageId.String())
			}
		}
	}

	nbs.logger.Info("ConjoinTableFiles was called")
	strategy := &specificFilesConjoiner{targetStorageIds: storageIds}
	var op conjoinOperation
	if err := op.prepareConjoin(ctx, strategy, nbs.upstream, nbs.tables); err != nil {
		nbs.recordConjoinFailure("conjoin", err)
		return hash.Hash{}, err
	}
	if len(op.conjoinees) == 0 {
		return hash.Hash{}, errors.New("no table files to conjoin")
	}
	if err := op.conjoin(ctx, nbs.fatalBehavior, nbs.persister, nbs.stats); err != nil {
		nbs.recordConjoinFailure("conjoin", err)
		return hash.Hash{}, err
	}
	conjoinedSrc := op.conjoinedSrc
	// Pass the conjoinedSrc as an available chunk source to rebase so it
	// can clone it rather than re-opening the file.
	defer conjoinedSrc.close()
	if op.conjoined.name.IsEmpty() || op.conjoined.chunkCount == 0 {
		return hash.Hash{}, errors.New("no table files to conjoin")
	}

	newUpstream, finalCleanup, landed, err := op.updateManifest(ctx, nbs.fatalBehavior, nbs.upstream, nbs.manifest, nbs.stats)
	if err != nil {
		nbs.noteManifestUpdateErrorLocked(err)
		var postPubErr *manifestPostPublishError
		if (nbs.dirSyncUncertain || errors.As(err, &postPubErr)) && !op.conjoined.name.IsEmpty() {
			nbs.pendingConjoin = &pendingConjoinExempt{
				conjoined: op.conjoined.name,
				sources:   conjoinExemptSet(op.conjoinees),
			}
		}
		nbs.recordConjoinFailure("update_manifest", err)
		return hash.Hash{}, err
	}

	srcs := chunkSourceSet{conjoinedSrc.hash(): conjoinedSrc}

	// Update the in-memory state
	var exempt hash.HashSet
	if landed {
		exempt = conjoinExemptSet(op.conjoinees)
	}
	newTables, err := nbs.rebaseTablesLocked(ctx, newUpstream.specs, srcs, isExternalTableCollectionExcept(nbs.upstream, newUpstream, exempt))
	if err != nil {
		nbs.notePostPublishRebaseFailureLocked(nbs.upstream, newUpstream)
		if landed {
			nbs.pendingConjoin = &pendingConjoinExempt{
				conjoined: op.conjoined.name,
				sources:   exempt,
			}
		}
		nbs.recordConjoinFailure("rebase", err)
		return hash.Hash{}, err
	}
	oldTables := nbs.installUpstreamLocked(newUpstream, newTables, exempt)
	nbs.pendingConjoin = nil

	var closeBatch []*tableSet
	nbs.deferCloseTableSetLocked(&closeBatch, oldTables)
	nbs.mu.Unlock()
	err = nbs.finishDeferredCloses(closeBatch)
	nbs.pendingTableSetCloses.Wait()
	nbs.mu.Lock()
	if err != nil {
		nbs.recordConjoinFailure("rebase", err)
		return hash.Hash{}, err
	}

	if landed {
		nbs.recordConjoinSuccess()
		if nbs._testConjoinBeforeCleanupHook != nil {
			nbs._testConjoinBeforeCleanupHook()
		}
		if cerr := nbs.cleanupConjoinedSourcesLocked(ctx, op.sourceFiles, finalCleanup); cerr != nil {
			return hash.Hash{}, cerr
		}
		return conjoinedSrc.hash(), nil
	}

	// Conjoin did not land because a concurrent manifest update already
	// removed at least one target source. Only return conjoinedSrc.hash() if
	// the reconciled manifest actually references it.
	for _, spec := range newUpstream.specs {
		if spec.name == conjoinedSrc.hash() {
			return conjoinedSrc.hash(), nil
		}
	}
	return hash.Hash{}, errors.New("conjoin superseded by concurrent manifest update")
}

// hasUpstreamTable returns whether the current manifest has a table file with the given hash. This will ignore novel
// tables, as it's not needed currently.
func (nbs *NomsBlockStore) hasUpstreamTable(storageId hash.Hash) bool {
	for _, spec := range nbs.upstream.specs {
		if spec.name == storageId {
			return true
		}
	}
	for _, tf := range nbs.tables.upstream {
		if tf.hash() == storageId {
			return true
		}
	}
	return false
}

func (nbs *NomsBlockStore) DisableConjoin() {
	atomic.AddInt32(&nbs.conjoinBlockCnt, 1)
}

func (nbs *NomsBlockStore) RestoreDefaultConjoinBehavior() {
	atomic.AddInt32(&nbs.conjoinBlockCnt, -1)
}

func (nbs *NomsBlockStore) conjoinDynamicallyDisabled() bool {
	return atomic.LoadInt32(&nbs.conjoinBlockCnt) != 0
}

type DynamicConjoin interface {
	DisableConjoin()
	RestoreDefaultConjoinBehavior()
}

var _ DynamicConjoin = (*NomsBlockStore)(nil)
var _ DynamicConjoin = NBSMetricWrapper{}
var _ DynamicConjoin = (*GenerationalNBS)(nil)
