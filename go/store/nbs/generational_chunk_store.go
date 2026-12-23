// Copyright 2021 Dolthub, Inc.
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
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/sirupsen/logrus"

	dherrors "github.com/nustiueudinastea/dolt/go/libraries/utils/errors"
	"github.com/nustiueudinastea/dolt/go/store/chunks"
	"github.com/nustiueudinastea/dolt/go/store/hash"
)

var _ chunks.ChunkStore = (*GenerationalNBS)(nil)
var _ chunks.GenerationalCS = (*GenerationalNBS)(nil)
var _ chunks.TableFileStore = (*GenerationalNBS)(nil)
var _ chunks.GenerationalCS = (*GenerationalNBS)(nil)
var _ chunks.ChunkStoreGarbageCollector = (*GenerationalNBS)(nil)
var _ NBSCompressedChunkStore = (*GenerationalNBS)(nil)

type GenerationalNBS struct {
	oldGen   *NomsBlockStore
	newGen   *NomsBlockStore
	ghostGen *GhostBlockStore

	// seenOldGenSwapCount tracks the last oldGen.gcSwapCount for which newGen
	// (hasCache, memtable presence, novel spills, and uncommitted journal tail)
	// has been invalidated. Guarded by newGen.mu.
	seenOldGenSwapCount uint64
}

var ErrGhostChunkRequested = errors.New("requested chunk which is expected to be a ghost chunk")

func (gcs *GenerationalNBS) PersistGhostHashes(ctx context.Context, refs hash.HashSet) error {
	if gcs.ghostGen == nil {
		return fmt.Errorf("runtime error. ghostGen is nil but an attempt to persist ghost hashes was made")
	}
	return gcs.ghostGen.PersistGhostHashes(ctx, refs)
}

func (gcs *GenerationalNBS) GhostGen() chunks.GhostChunkStore {
	return gcs.ghostGen
}

func NewGenerationalCS(oldGen, newGen *NomsBlockStore, ghostGen *GhostBlockStore) *GenerationalNBS {
	if oldGen.Version() != "" && oldGen.Version() != newGen.Version() {
		panic("oldgen and newgen chunkstore versions vary")
	}

	oldGen.AppendLoggerFields(logrus.Fields{"generation": "old"})
	newGen.AppendLoggerFields(logrus.Fields{"generation": "new"})

	oldGen.mu.RLock()
	initialOldSwap := oldGen.gcSwapCount
	oldGen.mu.RUnlock()

	gcs := &GenerationalNBS{
		oldGen:              oldGen,
		newGen:              newGen,
		ghostGen:            ghostGen,
		seenOldGenSwapCount: initialOldSwap,
	}
	newGen.mu.Lock()
	newGen.checkOldGenLocked = gcs.checkOldGenWatermarkLocked
	newGen.oldGenSwapMu = &oldGen.swapMu
	newGen.pairedGenStore = oldGen
	newGen.mu.Unlock()
	oldGen.mu.Lock()
	oldGen.pairedGenStore = newGen
	oldGen.mu.Unlock()
	return gcs
}

func (gcs *GenerationalNBS) AppendLoggerFields(fields logrus.Fields) {
	gcs.oldGen.AppendLoggerFields(fields)
	gcs.newGen.AppendLoggerFields(fields)
}

func (gcs *GenerationalNBS) NewGen() chunks.ChunkStoreGarbageCollector {
	return gcs.newGen
}

func (gcs *GenerationalNBS) OldGen() chunks.ChunkStoreGarbageCollector {
	return gcs.oldGen
}

// Get the Chunk for the value of the hash in the store. If the hash is absent from the store EmptyChunk is returned.
//
// We read new gen and then old gen. A GC publishes promoted chunks
// into the old gen before it drops them from the new gen. Reading new
// gen first guarantees that if we miss the chunk in new gen, it has
// definitely already been published to old gen by the time we check
// it.
func (gcs *GenerationalNBS) Get(ctx context.Context, h hash.Hash) (chunks.Chunk, error) {
	c, err := gcs.newGen.Get(ctx, h)

	if err != nil {
		return chunks.EmptyChunk, err
	}

	if c.IsEmpty() {
		c, err = gcs.oldGen.Get(ctx, h)
	}
	if err != nil {
		return chunks.EmptyChunk, err
	}

	if c.IsEmpty() && gcs.ghostGen != nil {
		c, err = gcs.ghostGen.Get(ctx, h)
		if err != nil {
			return chunks.EmptyChunk, err
		}
	}

	return c, nil
}

// GetMany gets the Chunks with |hashes| from the store. On return, |foundChunks| will have been fully sent all chunks
// which have been found. Any non-present chunks will silently be ignored.
//
// The generations are read new-then-old; see |Get| for why the order matters.
func (gcs *GenerationalNBS) GetMany(ctx context.Context, hashes hash.HashSet, found func(context.Context, *chunks.Chunk)) error {
	mu := &sync.Mutex{}
	notFound := hashes.Copy()
	err := gcs.newGen.GetMany(ctx, hashes, func(ctx context.Context, chunk *chunks.Chunk) {
		func() {
			mu.Lock()
			defer mu.Unlock()
			delete(notFound, chunk.Hash())
		}()

		found(ctx, chunk)
	})
	if err != nil {
		return err
	}
	if len(notFound) == 0 {
		return nil
	}

	hashes = notFound
	notFound = hashes.Copy()
	err = gcs.oldGen.GetMany(ctx, hashes, func(ctx context.Context, chunk *chunks.Chunk) {
		func() {
			mu.Lock()
			defer mu.Unlock()
			delete(notFound, chunk.Hash())
		}()

		found(ctx, chunk)
	})
	if err != nil {
		return err
	}
	if len(notFound) == 0 {
		return nil
	}

	// Last ditch effort to see if the requested objects are commits we've decided to ignore. Note the function spec
	// considers non-present chunks to be silently ignored, so we don't need to return an error here
	if gcs.ghostGen == nil {
		return nil
	}
	return gcs.ghostGen.GetMany(ctx, notFound, found)
}

func (gcs *GenerationalNBS) GetManyCompressed(ctx context.Context, hashes hash.HashSet, found func(context.Context, ToChunker)) error {
	return gcs.getManyCompressed(ctx, hashes, found, gcDependencyMode_TakeDependency)
}

func (gcs *GenerationalNBS) getManyCompressed(ctx context.Context, hashes hash.HashSet, found func(context.Context, ToChunker), gcDepMode gcDependencyMode) error {
	var mu sync.Mutex
	// The generations are read new-then-old; see |Get| for why the order matters.
	notInNewGen := hashes.Copy()
	err := gcs.newGen.getManyCompressed(ctx, hashes, func(ctx context.Context, chunk ToChunker) {
		mu.Lock()
		delete(notInNewGen, chunk.Hash())
		mu.Unlock()
		found(ctx, chunk)
	}, gcDepMode)
	if err != nil {
		return err
	}
	if len(notInNewGen) == 0 {
		return nil
	}

	// Look at the ghosts only once, so that deciding whether to keep track of
	// what is missing and then looking for it agree with each other.
	ghosts := gcs.ghostGen.snapshot()
	if len(ghosts) == 0 {
		// Nothing is left to ask about whatever oldGen does not have, so there
		// is no need to keep track of it.
		return gcs.oldGen.getManyCompressed(ctx, notInNewGen, found, gcDepMode)
	}

	notFound := notInNewGen.Copy()
	err = gcs.oldGen.getManyCompressed(ctx, notInNewGen, func(ctx context.Context, chunk ToChunker) {
		mu.Lock()
		delete(notFound, chunk.Hash())
		mu.Unlock()
		found(ctx, chunk)
	}, gcDepMode)
	if err != nil {
		return err
	}
	if len(notFound) == 0 {
		return nil
	}

	// The missing chunks may be ghost chunks.
	getManyCompressedGhosts(ctx, ghosts, notFound, found)
	return nil
}

// Has returns true iff the value at the address |h| is contained in the store
//
// The generations are read new-then-old; see |Get| for why the order matters.
func (gcs *GenerationalNBS) Has(ctx context.Context, h hash.Hash) (bool, error) {
	has, err := gcs.newGen.Has(ctx, h)
	if err != nil || has {
		return has, err
	}

	has, err = gcs.oldGen.Has(ctx, h)
	if err != nil || has {
		return has, err
	}

	// Possibly a truncated commit.
	if gcs.ghostGen != nil {
		has, err = gcs.ghostGen.Has(ctx, h)
		if err != nil {
			return has, err
		}
	}
	return has, nil
}

// HasMany returns a new HashSet containing any members of |hashes| that are absent from the store.
func (gcs *GenerationalNBS) HasMany(ctx context.Context, hashes hash.HashSet) (hash.HashSet, error) {
	absent, err := gcs.newGen.HasMany(ctx, hashes)
	if err != nil {
		return nil, err
	}
	if len(absent) == 0 {
		return nil, err
	}

	absent, err = gcs.oldGen.HasMany(ctx, absent)
	if err != nil {
		return nil, err
	}
	if len(absent) == 0 {
		return nil, nil
	}
	if gcs.ghostGen == nil {
		return absent, nil
	}

	return gcs.ghostGen.HasMany(ctx, absent)
}

var errOldGenReconcilePending = errors.New("old generation manifest reconciliation pending")

// checkOldGenWatermarkLocked verifies that oldGen has no pending recovery or
// unseen swap watermark. Caller must hold gcs.newGen.mu.
func (gcs *GenerationalNBS) checkOldGenWatermarkLocked() error {
	gcs.oldGen.mu.RLock()
	oldStale := gcs.oldGen.hasPendingRecoveryLocked() || gcs.oldGen.gcSwapCount != gcs.seenOldGenSwapCount
	gcs.oldGen.mu.RUnlock()
	if oldStale {
		return errOldGenReconcilePending
	}
	return nil
}

// reconcileOldGenIfNeeded reconciles any pending newGen and oldGen recovery
// and ensures newGen has applied invalidation (hasCache purge, memtable
// presence reset, novel table discard, and uncommitted chunk-journal
// truncation) for every observed oldGen.gcSwapCount before newGen accepts
// writes or root commits.
func (gcs *GenerationalNBS) reconcileOldGenIfNeeded(ctx context.Context, failIfReadersActive bool) error {
	if err := gcs.oldGen.ensureLoad(ctx); err != nil {
		return err
	}
	if err := gcs.newGen.ensureLoad(ctx); err != nil {
		return err
	}
	for {
		// Reconcile pending newGen uncertainty BEFORE checking oldGen swaps so
		// an already-published newGen commit is adopted into upstream before
		// oldGen invalidation inspects uncommitted spills.
		var newDeferred []*tableSet
		gcs.newGen.mu.Lock()
		var newRecErr error
		if gcs.newGen.hasPendingRecoveryLocked() {
			newRecErr = gcs.newGen.reconcileLocked(ctx, &newDeferred, failIfReadersActive || gcs.newGen.isActiveReadOrPaired(ctx), false)
		}
		gcs.newGen.mu.Unlock()
		newRecErr = errors.Join(newRecErr, gcs.newGen.finishDeferredCloses(newDeferred))
		if newRecErr != nil {
			return newRecErr
		}

		gcs.oldGen.mu.RLock()
		oldNeedsRec := gcs.oldGen.hasPendingRecoveryLocked()
		oldReaders := gcs.oldGen.outstandingReads
		gcs.oldGen.mu.RUnlock()
		if oldNeedsRec {
			// Do not synchronously rebase oldGen while an oldGen reader is
			// active, avoiding self-deadlock if this generational write was
			// invoked from inside an oldGen GetMany callback (including while
			// oldGen.BeginGC is draining readers).
			if oldReaders > 0 {
				return chunks.ErrGCGenerationExpired
			}
			var oldDeferred []*tableSet
			gcs.oldGen.swapMu.Lock()
			gcs.oldGen.mu.Lock()
			var recErr error
			if gcs.oldGen.hasPendingRecoveryLocked() {
				if gcs.oldGen.outstandingReads > 0 {
					recErr = chunks.ErrGCGenerationExpired
				} else {
					recErr = gcs.oldGen.reconcileLocked(ctx, &oldDeferred, failIfReadersActive || gcs.oldGen.isActiveReadOrPaired(ctx), false)
				}
			}
			gcs.oldGen.mu.Unlock()
			gcs.oldGen.swapMu.Unlock()
			recErr = errors.Join(recErr, gcs.oldGen.finishDeferredCloses(oldDeferred))
			if recErr != nil {
				return recErr
			}
		}

		gcs.newGen.mu.Lock()
		if gcs.newGen.hasPendingRecoveryLocked() {
			gcs.newGen.mu.Unlock()
			continue
		}
		gcs.oldGen.mu.RLock()
		if gcs.oldGen.hasPendingRecoveryLocked() {
			gcs.oldGen.mu.RUnlock()
			gcs.newGen.mu.Unlock()
			continue
		}
		curOldSwap := gcs.oldGen.gcSwapCount
		gcs.oldGen.mu.RUnlock()

		if curOldSwap == gcs.seenOldGenSwapCount {
			gcs.newGen.mu.Unlock()
			return nil
		}

		cj := gcs.newGen.chunkJournal()
		needsNovelDetach := len(gcs.newGen.tables.novel) > 0
		needsJournalDiscard := cj != nil && cj.hasUncommitted()
		if ((failIfReadersActive && gcs.newGen.outstandingReads > 0) || gcs.newGen.isActiveReadOrPaired(ctx)) && (needsNovelDetach || needsJournalDiscard) {
			// Return retryable ErrGCGenerationExpired BEFORE detaching novel
			// tables or draining readers so a newGen GetMany callback never
			// deadlocks on its own read registration or tableSet reference,
			// leaving seenOldGenSwapCount pending for the retry.
			gcs.newGen.mu.Unlock()
			return chunks.ErrGCGenerationExpired
		}

		gcs.newGen.gcSwapCount++
		gcs.newGen.hasCache.Purge()
		if gcs.newGen.memtable != nil {
			gcs.newGen.memtable.resetPresence()
		}
		var novelDeferred []*tableSet
		if needsNovelDetach {
			cleanTables, err := gcs.newGen.withoutNovelLocked()
			if err != nil {
				gcs.newGen.mu.Unlock()
				return err
			}
			oldTables := gcs.newGen.tables
			gcs.newGen.tables = cleanTables
			gcs.newGen.expiredNovelWrites = true
			gcs.newGen.deferCloseTableSetLocked(&novelDeferred, oldTables)
		}
		if needsJournalDiscard {
			if gcs.newGen.outstandingReads > 0 {
				setPending := !gcs.newGen.gcInstallPending
				if setPending {
					gcs.newGen.gcInstallPending = true
				}
				err := gcs.newGen.drainOutstandingReads(ctx)
				if setPending {
					gcs.newGen.gcInstallPending = false
					gcs.newGen.gcCond.Broadcast()
				}
				gcs.newGen.mu.Unlock()
				err = errors.Join(err, gcs.newGen.finishDeferredCloses(novelDeferred))
				if err != nil {
					return err
				}
				// drainOutstandingReads released newGen.mu; loop so we re-verify
				// oldGen and any concurrent spills before advancing the watermark.
				continue
			}
			if err := cj.discardUncommitted(); err != nil {
				gcs.newGen.mu.Unlock()
				return errors.Join(err, gcs.newGen.finishDeferredCloses(novelDeferred))
			}
			gcs.newGen.expiredNovelWrites = true
		}
		gcs.seenOldGenSwapCount = curOldSwap
		gcs.newGen.mu.Unlock()
		return gcs.newGen.finishDeferredCloses(novelDeferred)
	}
}

// |refCheck| is called from write processes in newGen, so it is called with
// newGen.mu held. oldGen.mu is not held however.
func (gcs *GenerationalNBS) refCheck(recs []hasRecord) (hash.HashSet, error) {
	// Check oldGen pending recovery and swap watermark BEFORE consulting
	// newGen.hasCache so a concurrent oldGen swap or prune can never allow
	// a cached reference to a collected oldGen chunk to pass.
	gcs.oldGen.mu.RLock()
	oldStale := gcs.oldGen.hasPendingRecoveryLocked() || gcs.oldGen.gcSwapCount != gcs.seenOldGenSwapCount
	gcs.oldGen.mu.RUnlock()
	if oldStale {
		return nil, errOldGenReconcilePending
	}

	absent, err := gcs.newGen.refCheck(recs)
	if err != nil {
		return nil, err
	} else if len(absent) == 0 {
		return absent, nil
	}

	absent, err = func() (hash.HashSet, error) {
		gcs.oldGen.mu.RLock()
		defer gcs.oldGen.mu.RUnlock()
		if gcs.oldGen.hasPendingRecoveryLocked() || gcs.oldGen.gcSwapCount != gcs.seenOldGenSwapCount {
			return nil, errOldGenReconcilePending
		}
		return gcs.oldGen.refCheck(recs)
	}()
	if err != nil {
		return nil, err
	}
	if len(absent) == 0 || gcs.ghostGen == nil {
		return absent, nil
	}

	return gcs.ghostGen.refCheck(recs)
}

// Put caches c in the ChunkSource. Upon return, c must be visible to
// subsequent Get and Has calls, but must not be persistent until a call
// to Flush(). Put may be called concurrently with other calls to Put(),
// Get(), GetMany(), Has() and HasMany().
func (gcs *GenerationalNBS) Put(ctx context.Context, c chunks.Chunk, getAddrs chunks.InsertAddrsCurry) error {
	for {
		if err := gcs.reconcileOldGenIfNeeded(ctx, true); err != nil {
			return err
		}
		err := gcs.newGen.putChunk(ctx, c, getAddrs, gcs.refCheck)
		if errors.Is(err, errOldGenReconcilePending) {
			continue
		}
		return err
	}
}

// Returns the NomsBinFormat with which this ChunkSource is compatible.
func (gcs *GenerationalNBS) Version() string {
	return gcs.newGen.Version()
}

func (gcs *GenerationalNBS) AccessMode() chunks.ExclusiveAccessMode {
	newGenMode := gcs.newGen.AccessMode()
	oldGenMode := gcs.oldGen.AccessMode()
	return max(oldGenMode, newGenMode)
}

func (gcs *GenerationalNBS) SetFatalBehavior(behavior dherrors.FatalBehavior) {
	gcs.newGen.SetFatalBehavior(behavior)
	gcs.oldGen.SetFatalBehavior(behavior)
}

// Rebase brings this ChunkStore into sync with the persistent storage's
// current root.
func (gcs *GenerationalNBS) Rebase(ctx context.Context) error {
	if gcs.newGen.isActiveRead(ctx) || gcs.oldGen.isActiveRead(ctx) {
		return chunks.ErrGCGenerationExpired
	}
	oErr := gcs.oldGen.Rebase(ctx)
	if oErr == nil {
		oErr = gcs.reconcileOldGenIfNeeded(ctx, false)
	}
	nErr := gcs.newGen.Rebase(ctx)

	if oErr != nil {
		return oErr
	}

	return nErr
}

// Root returns the root of the database as of the time the ChunkStore
// was opened or the most recent call to Rebase.
func (gcs *GenerationalNBS) Root(ctx context.Context) (hash.Hash, error) {
	return gcs.newGen.Root(ctx)
}

// Commit atomically attempts to persist all novel Chunks and update the
// persisted root hash from last to current (or keeps it the same).
// If last doesn't match the root in persistent storage, returns false.
func (gcs *GenerationalNBS) Commit(ctx context.Context, current, last hash.Hash) (bool, error) {
	for {
		if err := gcs.reconcileOldGenIfNeeded(ctx, true); err != nil {
			return false, err
		}
		ok, err := gcs.newGen.commit(ctx, current, last, gcs.refCheck)
		if errors.Is(err, errOldGenReconcilePending) {
			continue
		}
		return ok, err
	}
}

// Stats may return some kind of struct that reports statistics about the
// ChunkStore instance. The type is implementation-dependent, and impls
// may return nil
func (gcs *GenerationalNBS) Stats() interface{} {
	return nil
}

// StatsSummary may return a string containing summarized statistics for
// this ChunkStore. It must return "Unsupported" if this operation is not
// supported.
func (gcs *GenerationalNBS) StatsSummary() string {
	var sb strings.Builder
	sb.WriteString("New Gen: \n\t")
	sb.WriteString(gcs.newGen.StatsSummary())
	sb.WriteString("\nOld Gen: \n\t")
	sb.WriteString(gcs.oldGen.StatsSummary())
	return sb.String()
}

// Close tears down any resources in use by the implementation. After
// Close(), the ChunkStore may not be used again. It is NOT SAFE to call
// Close() concurrently with any other ChunkStore method; behavior is
// undefined and probably crashy.
func (gcs *GenerationalNBS) Close() error {
	oErr := gcs.oldGen.Close()
	nErr := gcs.newGen.Close()

	if oErr != nil {
		return oErr
	}

	return nErr
}

func (gcs *GenerationalNBS) Teardown(ctx context.Context) error {
	oErr := gcs.oldGen.Teardown(ctx)
	nErr := gcs.newGen.Teardown(ctx)
	if oErr != nil {
		return oErr
	}
	return nErr
}

func (gcs *GenerationalNBS) copyToOldGen(ctx context.Context, hashes hash.HashSet) error {
	notInOldGen, err := gcs.oldGen.HasMany(ctx, hashes)

	if err != nil {
		return err
	}

	var putErr error
	err = gcs.newGen.GetMany(ctx, notInOldGen, func(ctx context.Context, chunk *chunks.Chunk) {
		if putErr == nil {
			putErr = gcs.oldGen.Put(ctx, *chunk, func(c chunks.Chunk) chunks.InsertAddrsCb {
				return func(ctx context.Context, addrs hash.HashSet, _ chunks.PendingRefExists) error { return nil }
			})
		}
	})

	if putErr != nil {
		return putErr
	}

	return err
}

type prefixedTableFile struct {
	chunks.TableFile
	prefix string
}

func (p prefixedTableFile) LocationPrefix() string {
	return p.prefix + "/"
}

// Sources retrieves the current root hash, a list of all the table files (which may include appendix table files),
// and a second list containing only appendix table files for both the old gen and new gen stores.
func (gcs *GenerationalNBS) Sources(ctx context.Context) (chunks.TableFileSources, error) {
	newgensources, err := gcs.newGen.Sources(ctx)
	if err != nil {
		return chunks.TableFileSources{}, err
	}
	oldgensources, err := gcs.oldGen.Sources(ctx)
	if err != nil {
		return chunks.TableFileSources{}, err
	}

	var ret chunks.TableFileSources
	ret.Root = newgensources.Root
	ret.TableFiles = append([]chunks.TableFile{}, newgensources.TableFiles...)
	ret.AppendixTableFiles = append([]chunks.TableFile{}, newgensources.AppendixTableFiles...)
	prefix, err := gcs.RelativeOldGenPath(ctx)
	if err != nil {
		return chunks.TableFileSources{}, err
	}
	for _, tf := range oldgensources.TableFiles {
		ret.TableFiles = append(ret.TableFiles, prefixedTableFile{tf, prefix})
	}
	for _, tf := range oldgensources.AppendixTableFiles {
		ret.AppendixTableFiles = append(ret.AppendixTableFiles, prefixedTableFile{tf, prefix})
	}
	return ret, nil
}

// Size  returns the total size, in bytes, of the table files in the new and old gen stores combined
func (gcs *GenerationalNBS) Size(ctx context.Context) (uint64, error) {
	oldSize, err := gcs.oldGen.Size(ctx)

	if err != nil {
		return 0, err
	}

	newSize, err := gcs.newGen.Size(ctx)

	if err != nil {
		return 0, err
	}

	return oldSize + newSize, nil
}

// WriteTableFile will read a table file from the provided reader and write it to the new gen TableFileStore
func (gcs *GenerationalNBS) WriteTableFile(ctx context.Context, fileId string, splitOffset uint64, numChunks int, contentHash []byte, getRd func() (io.ReadCloser, uint64, error)) (io.Closer, error) {
	return gcs.newGen.WriteTableFile(ctx, fileId, splitOffset, numChunks, contentHash, getRd)
}

// durableTablesRefCheckWithSpecs checks only durable upstream tables (never
// uncommitted memtable/novel chunks) across newGen and oldGen, recording any
// oldGen table specs observed under oldGen.mu.RLock into |recordOldGen|.
func (gcs *GenerationalNBS) durableTablesRefCheckWithSpecs(recordOldGen func([]tableSpec)) func([]hasRecord) (hash.HashSet, error) {
	return func(recs []hasRecord) (hash.HashSet, error) {
		absent, err := gcs.newGen.durableTablesRefCheck(recs)
		if err != nil {
			return nil, err
		} else if len(absent) == 0 {
			return absent, nil
		}

		absent, err = func() (hash.HashSet, error) {
			gcs.oldGen.mu.RLock()
			defer gcs.oldGen.mu.RUnlock()
			if gcs.oldGen.hasPendingRecoveryLocked() {
				return nil, errOldGenReconcilePending
			}
			if recordOldGen != nil {
				recordOldGen(gcs.oldGen.upstream.specs)
			}
			return gcs.oldGen.durableTablesRefCheck(recs)
		}()
		if err != nil {
			return nil, err
		}
		if len(absent) == 0 || gcs.ghostGen == nil {
			return absent, nil
		}

		return gcs.ghostGen.refCheck(recs)
	}
}

func (gcs *GenerationalNBS) AddTableFilesToManifest(ctx context.Context, fileIdToNumChunks map[string]int, getAddrs chunks.InsertAddrsCurry) error {
	if err := gcs.reconcileOldGenIfNeeded(ctx, true); err != nil {
		return err
	}
	if err := gcs.newGen.ensureLoad(ctx); err != nil {
		return err
	}
	return gcs.newGen.addTableFilesToManifest(ctx, fileIdToNumChunks, getAddrs, gcs.durableTablesRefCheckWithSpecs, nil, gcs.oldGen)
}

// PruneTableFiles deletes old table files that are no longer referenced in the manifest of the new or old gen chunkstores
func (gcs *GenerationalNBS) PruneTableFiles(ctx context.Context) error {
	err := gcs.oldGen.pruneTableFiles(ctx)
	if err != nil {
		return err
	}
	if rerr := gcs.reconcileOldGenIfNeeded(ctx, false); rerr != nil {
		return rerr
	}

	return gcs.newGen.pruneTableFiles(ctx)
}

// PruneUnreferencedWithGrace implements [GracePruner] over both generations.
// Each directory is judged against its own manifest and its own quiescence,
// so one busy generation does not veto the other.
func (gcs *GenerationalNBS) PruneUnreferencedWithGrace(ctx context.Context, grace time.Duration) (PruneStats, error) {
	var stats PruneStats

	newGenStats, err := gcs.newGen.PruneUnreferencedWithGrace(ctx, grace)
	stats.add(newGenStats)
	if err != nil {
		return stats, err
	}

	oldGenStats, err := gcs.oldGen.PruneUnreferencedWithGrace(ctx, grace)
	stats.add(oldGenStats)
	return stats, err
}

// SupportedOperations returns a description of the support TableFile operations. Some stores only support reading table files, not writing.
func (gcs *GenerationalNBS) SupportedOperations(ctx context.Context) (chunks.TableFileStoreOps, error) {
	return gcs.newGen.SupportedOperations(ctx)
}

func (gcs *GenerationalNBS) GetChunkLocationsWithPaths(ctx context.Context, hashes hash.HashSet) (map[string]map[hash.Hash]Range, error) {
	res, err := gcs.newGen.GetChunkLocationsWithPaths(ctx, hashes)
	if err != nil {
		return nil, err
	}
	if len(hashes) > 0 {
		prefix, err := gcs.RelativeOldGenPath(ctx)
		if err != nil {
			return nil, err
		}
		toadd, err := gcs.oldGen.GetChunkLocationsWithPaths(ctx, hashes)
		if err != nil {
			return nil, err
		}
		for k, v := range toadd {
			res[filepath.ToSlash(filepath.Join(prefix, k))] = v
		}
	}
	return res, nil
}

func (gcs *GenerationalNBS) GetChunkLocations(ctx context.Context, hashes hash.HashSet) (map[hash.Hash]map[hash.Hash]Range, error) {
	res, err := gcs.newGen.GetChunkLocations(ctx, hashes)
	if err != nil {
		return nil, err
	}
	if len(hashes) > 0 {
		toadd, err := gcs.oldGen.GetChunkLocations(ctx, hashes)
		if err != nil {
			return nil, err
		}
		for k, v := range toadd {
			res[k] = v
		}
	}
	return res, nil
}

func (gcs *GenerationalNBS) RelativeOldGenPath(ctx context.Context) (string, error) {
	newgenpath, ngpok, err := gcs.newGen.Path(ctx)
	if err != nil {
		return "", err
	}
	oldgenpath, ogpok, err := gcs.oldGen.Path(ctx)
	if err != nil {
		return "", err
	}
	if ngpok && ogpok {
		if p, err := filepath.Rel(newgenpath, oldgenpath); err == nil {
			return filepath.ToSlash(p), nil
		}
	}
	return "oldgen", nil
}

func (gcs *GenerationalNBS) Path(ctx context.Context) (string, bool, error) {
	return gcs.newGen.Path(ctx)
}

func (gcs *GenerationalNBS) UpdateManifest(ctx context.Context, updates map[hash.Hash]uint32) (mi ManifestInfo, err error) {
	return gcs.newGen.UpdateManifest(ctx, updates)
}

func (gcs *GenerationalNBS) OldGenGCFilter() chunks.HasManyFunc {
	return func(ctx context.Context, hashes hash.HashSet) (hash.HashSet, error) {
		return gcs.oldGen.hasManyDep(ctx, hashes, gcDependencyMode_NoDependency)
	}
}

func (gcs *GenerationalNBS) BeginGC(ctx context.Context, keeper func(hash.Hash) bool, mode chunks.GCMode) error {
	if gcs.newGen.isActiveRead(ctx) || gcs.oldGen.isActiveRead(ctx) {
		return chunks.ErrGCGenerationExpired
	}
	err := gcs.newGen.BeginGC(ctx, keeper, mode)
	if err != nil {
		return err
	}
	// In GCMode_Full, the OldGen is also being collected. In normal
	// operation, the OldGen is not being collected because it is
	// still growing monotonically and nothing in it is at risk of
	// going away. In Full mode, we want to take read dependencies
	// from the OldGen as well.
	if mode == chunks.GCMode_Full {
		err = gcs.oldGen.BeginGC(ctx, keeper, mode)
		if err != nil {
			gcs.newGen.EndGC(mode)
			return err
		}
	}
	return nil
}

func (gcs *GenerationalNBS) EndGC(mode chunks.GCMode) {
	if mode == chunks.GCMode_Full {
		gcs.oldGen.EndGC(mode)
	}
	gcs.newGen.EndGC(mode)
}

func (gcs *GenerationalNBS) MarkAndSweepChunks(ctx context.Context, getAddrs chunks.GetAddrs, filter chunks.HasManyFunc, dest chunks.ChunkStore, gcConfig chunks.GCConfig, incrementalUpdateManifest bool) (chunks.MarkAndSweeper, error) {
	return markAndSweepChunks(ctx, gcs.newGen, gcs, dest, getAddrs, filter, gcConfig, incrementalUpdateManifest)
}

func (gcs *GenerationalNBS) IterateAllChunks(ctx context.Context, cb func(chunk chunks.Chunk)) error {
	err := gcs.newGen.IterateAllChunks(ctx, cb)
	if err != nil {
		return err
	}
	err = gcs.oldGen.IterateAllChunks(ctx, cb)
	if err != nil {
		return err
	}
	return nil
}

func (gcs *GenerationalNBS) TolerantIterateAllChunks(ctx context.Context, cb func(chunks.Chunk), errCb func(sourceFile string, err error)) error {
	err := gcs.newGen.TolerantIterateAllChunks(ctx, cb, errCb)
	if err != nil {
		return err
	}
	if ctx.Err() != nil {
		return nil
	}
	err = gcs.oldGen.TolerantIterateAllChunks(ctx, cb, errCb)
	if err != nil {
		return err
	}
	return nil
}

func (gcs *GenerationalNBS) Count(ctx context.Context) (uint32, error) {
	newGenCnt, err := gcs.newGen.Count(ctx)
	if err != nil {
		return 0, err
	}
	oldGenCnt, err := gcs.oldGen.Count(ctx)
	if err != nil {
		return 0, err
	}
	return checkedChunkCount(uint64(newGenCnt) + uint64(oldGenCnt))
}

func (gcs *GenerationalNBS) DisableConjoin() {
	gcs.newGen.DisableConjoin()
	gcs.oldGen.DisableConjoin()
}

func (gcs *GenerationalNBS) RestoreDefaultConjoinBehavior() {
	gcs.newGen.RestoreDefaultConjoinBehavior()
	gcs.oldGen.RestoreDefaultConjoinBehavior()
}
