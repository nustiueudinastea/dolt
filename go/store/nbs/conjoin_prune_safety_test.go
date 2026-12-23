// Copyright 2026 Dolthub, Inc.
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
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	dherrors "github.com/dolthub/dolt/go/libraries/utils/errors"
	"github.com/dolthub/dolt/go/store/chunks"
	"github.com/dolthub/dolt/go/store/constants"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/types"
)

func setTestSyncManifestDir(t *testing.T, fn func(dir, reason string) error) {
	t.Helper()
	if fn == nil {
		_testSyncManifestDir.Store(nil)
		return
	}
	f := fn
	_testSyncManifestDir.Store(&f)
	t.Cleanup(func() {
		_testSyncManifestDir.Store(nil)
	})
}

func makeInitializedLocalDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	fm, err := getFileManifest(context.Background(), dir)
	require.NoError(t, err)
	defer func() { _ = fm.Close() }()
	_, err = fm.Update(context.Background(), dherrors.FatalBehaviorError, hash.Hash{}, manifestContents{
		nbfVers: constants.FormatDoltString,
		lock:    journalAddr,
	}, &Stats{}, nil)
	require.NoError(t, err)
	return dir
}

func addSingleTableWithChunks(t *testing.T, ctx context.Context, st *NomsBlockStore, tag string, count int) (tableID hash.Hash, written map[hash.Hash][]byte) {
	t.Helper()
	written = make(map[hash.Hash][]byte, count)
	payloads := make([][]byte, 0, count)
	for i := 0; i < count; i++ {
		data := []byte(fmt.Sprintf("chunk-%s-%d", tag, i))
		c := chunks.NewChunk(data)
		written[c.Hash()] = data
		payloads = append(payloads, data)
	}
	tableBytes, addr, err := buildTable(payloads)
	require.NoError(t, err)
	pending, err := st.WriteTableFile(ctx, addr.String(), 0, count, nil, func() (io.ReadCloser, uint64, error) {
		return io.NopCloser(bytes.NewReader(tableBytes)), uint64(len(tableBytes)), nil
	})
	require.NoError(t, err)
	defer func() { _ = pending.Close() }()

	err = st.AddTableFilesToManifest(ctx, map[string]int{addr.String(): count}, noopGetAddrs)
	require.NoError(t, err)
	return addr, written
}

func mergeChunkMaps(dst, src map[hash.Hash][]byte) {
	for h, b := range src {
		dst[h] = b
	}
}

func waitConjoinIdle(t *testing.T, st *NomsBlockStore) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		st.mu.Lock()
		for st.conjoinOp != nil {
			st.conjoinOpCond.Wait()
		}
		st.mu.Unlock()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Fatal("timed out waiting for background conjoin to become idle")
	}
}

func verifyAllChunksReadable(t *testing.T, ctx context.Context, dir string, expected map[hash.Hash][]byte) {
	t.Helper()
	q := NewUnlimitedMemQuotaProvider()
	reopened, err := NewLocalStore(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, q, false)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, reopened.Close())
		require.Equal(t, uint64(0), q.Usage())
	}()

	for h, want := range expected {
		c, err := reopened.Get(ctx, h)
		require.NoError(t, err, "missing chunk %s after reopen", h)
		require.Equal(t, want, c.Data(), "corrupt chunk %s after reopen", h)
	}
}

func readManifestSpecs(t *testing.T, ctx context.Context, dir string) []tableSpec {
	t.Helper()
	exists, mc, err := parseIfExists(ctx, dir, nil)
	require.NoError(t, err)
	require.True(t, exists)
	return mc.specs
}

func assertLiveHandleMatchesDiskManifest(t *testing.T, ctx context.Context, st *NomsBlockStore, dir string) {
	t.Helper()
	diskSpecs := readManifestSpecs(t, ctx, dir)
	diskSet := make(hash.HashSet, len(diskSpecs))
	for _, s := range diskSpecs {
		diskSet.Insert(s.name)
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	require.False(t, st.dirSyncUncertain, "dirSyncUncertain should be cleared after recovery")
	require.False(t, st.needsReconcile, "needsReconcile should be cleared after recovery")
	require.False(t, st.pendingGCSwap, "pendingGCSwap should be cleared after recovery")
	require.Nil(t, st.pendingJournalRetire, "pendingJournalRetire should be cleared after recovery")
	require.Empty(t, st.retainedTableHashes, "retainedTableHashes should be cleared after recovery")
	require.Equal(t, len(diskSpecs), len(st.upstream.specs), "live upstream specs should match disk manifest")
	require.Equal(t, len(diskSpecs), len(st.tables.upstream), "live tableSet.upstream should match disk manifest")
	for _, s := range st.upstream.specs {
		require.True(t, diskSet.Has(s.name), "live upstream spec %s missing from disk manifest", s.name)
		_, ok := st.tables.upstream[s.name]
		require.True(t, ok, "disk manifest spec %s missing from live tableSet.upstream", s.name)
	}
}

type testSafepointController struct {
	vs *types.ValueStore
}

func (testSafepointController) BeginGC(context.Context, func(hash.Hash) bool) error { return nil }
func (c testSafepointController) EstablishPreFinalizeSafepoint(context.Context) error {
	c.vs.PurgeCaches()
	return nil
}
func (testSafepointController) EstablishPostFinalizeSafepoint(context.Context) error { return nil }
func (testSafepointController) CancelSafepoint()                                     {}

func assertProtectedEmpty(t *testing.T, ftp *fsTablePersister) {
	t.Helper()
	ftp.mu.Lock()
	defer ftp.mu.Unlock()
	require.Empty(t, ftp.protected, "expected zero remaining protected table handles")
	require.Empty(t, ftp.activeTemps, "expected zero remaining active temp entries")
}

func TestNewLocalStoreWithMaxTablesAndRepeatedConjoin(t *testing.T) {
	ctx := context.Background()
	dir := makeInitializedLocalDir(t)
	q := NewUnlimitedMemQuotaProvider()

	for _, bad := range []int{-5, 0, 1} {
		_, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, bad, q, false)
		require.Error(t, err, "expected maxTables=%d to be rejected", bad)
	}

	st, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, 4, q, false)
	require.NoError(t, err)
	ftp := st.persister.(*fsTablePersister)

	allChunks := make(map[hash.Hash][]byte)
	for i := 0; i < 16; i++ {
		_, ch := addSingleTableWithChunks(t, ctx, st, fmt.Sprintf("rep-%02d", i), 2)
		mergeChunkMaps(allChunks, ch)
		waitConjoinIdle(t, st)
	}

	stats := st.ConjoinStats()
	require.GreaterOrEqual(t, stats.Completed, uint64(2), "expected repeated background conjoins at maxTables=4")
	require.Equal(t, uint64(0), stats.Failed)
	require.Empty(t, stats.LastFailureStage)
	require.Empty(t, stats.LastFailureErr)

	// NBS checks Size() > maxTables before adding the incoming table, so an
	// idle store after draining conjoins stays strictly bounded at <= maxTables+1.
	specs := readManifestSpecs(t, ctx, dir)
	require.LessOrEqual(t, len(specs), 5, "expected completed merges to keep table count bounded")

	require.NoError(t, st.Close())
	assertProtectedEmpty(t, ftp)
	require.Equal(t, uint64(0), q.Usage())

	verifyAllChunksReadable(t, ctx, dir, allChunks)
}

func TestNewLocalStoreWithConjoinLimitsMaxChunks(t *testing.T) {
	ctx := context.Background()
	_, err := NewLocalStoreWithConjoinLimits(ctx, types.Format_DOLT.VersionString(), makeInitializedLocalDir(t), defaultMemTableSize, 1, 10, NewUnlimitedMemQuotaProvider(), false)
	require.Error(t, err)

	// Two large tables, then enough small ones to outweigh them.
	run := func(t *testing.T, maxChunks uint64) (largeLeft int, sizes []uint32) {
		dir := makeInitializedLocalDir(t)
		q := NewUnlimitedMemQuotaProvider()
		st, err := NewLocalStoreWithConjoinLimits(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, 6, maxChunks, q, false)
		require.NoError(t, err)
		require.Equal(t, inlineConjoiner{maxTables: 6, maxChunks: maxChunks}, st.conjoiner)

		allChunks := make(map[hash.Hash][]byte)
		large := make(hash.HashSet)
		for i := 0; i < 2; i++ {
			id, ch := addSingleTableWithChunks(t, ctx, st, fmt.Sprintf("large-%d", i), 8)
			large.Insert(id)
			mergeChunkMaps(allChunks, ch)
		}
		for i := 0; i < 18; i++ {
			_, ch := addSingleTableWithChunks(t, ctx, st, fmt.Sprintf("small-%02d", i), 1)
			mergeChunkMaps(allChunks, ch)
			waitConjoinIdle(t, st)
		}
		stats := st.ConjoinStats()
		require.NotZero(t, stats.Completed)
		require.Zero(t, stats.Failed)
		require.NoError(t, st.Close())
		require.Zero(t, q.Usage())
		verifyAllChunksReadable(t, ctx, dir, allChunks)
		for _, spec := range readManifestSpecs(t, ctx, dir) {
			sizes = append(sizes, spec.chunkCount)
			if large.Has(spec.name) {
				largeLeft++
			}
		}
		require.LessOrEqual(t, len(sizes), 7)
		return largeLeft, sizes
	}

	t.Run("Limited", func(t *testing.T) {
		left, sizes := run(t, 10)
		require.Equal(t, 2, left, "conjoin rewrote a large table: %v", sizes)
		for _, sz := range sizes {
			require.LessOrEqual(t, sz, uint32(10))
		}
	})
	t.Run("Unlimited", func(t *testing.T) {
		left, sizes := run(t, 0)
		require.Less(t, left, 2, "expected a conjoin to have reached the large tables: %v", sizes)
	})
}

func TestBlockedConjoinDoesNotStallPruneOrDeleteActiveTemp(t *testing.T) {
	ctx := context.Background()

	t.Run("plain_local_both_prune_paths", func(t *testing.T) {
		dir := makeInitializedLocalDir(t)
		q := NewUnlimitedMemQuotaProvider()

		st, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, 2, q, false)
		require.NoError(t, err)
		ftp := st.persister.(*fsTablePersister)

		allChunks := make(map[hash.Hash][]byte)
		for i := 0; i < 3; i++ {
			_, ch := addSingleTableWithChunks(t, ctx, st, fmt.Sprintf("init-%d", i), 2)
			mergeChunkMaps(allChunks, ch)
		}
		waitConjoinIdle(t, st)
		require.Equal(t, uint64(0), st.ConjoinStats().Completed)

		entered := make(chan string, 1)
		release := make(chan struct{})
		t.Cleanup(func() {
			select {
			case <-release:
			default:
				close(release)
			}
		})
		var hookOnce sync.Once
		ftp._testFtpConjoinWriteHook = func(tempPath string) {
			hookOnce.Do(func() {
				entered <- tempPath
				<-release
			})
		}

		_, ch := addSingleTableWithChunks(t, ctx, st, "trigger", 2)
		mergeChunkMaps(allChunks, ch)

		var activeTempPath string
		select {
		case activeTempPath = <-entered:
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for background conjoin to enter writeFn")
		}
		require.True(t, exists(t, activeTempPath), "active temp file should exist on disk")

		// Pass 1: PruneTableFiles must not stall behind the blocked copy, must
		// delete fresh orphans, and must preserve the active temp file.
		orphanTable1 := writeAgedFile(t, dir, computeAddr([]byte("orphan-table-1")).String(), 32, 2*testGrace)
		orphanTemp1 := writeAgedFile(t, dir, tempTablePrefix+"orphan1", 32, 2*testGrace)

		pruneDone := make(chan error, 1)
		go func() {
			pruneDone <- st.PruneTableFiles(ctx)
		}()
		select {
		case err := <-pruneDone:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("PruneTableFiles stalled behind blocked conjoin copy")
		}
		require.False(t, exists(t, orphanTable1), "PruneTableFiles should remove orphan table")
		require.False(t, exists(t, orphanTemp1), "PruneTableFiles should remove orphan temp")
		require.True(t, exists(t, activeTempPath), "PruneTableFiles must preserve active temp file")

		// Pass 2: PruneUnreferencedWithGrace with a positive non-zero grace period.
		// Plant fresh orphans and backdate EVERY non-probe entry (manifest, live
		// tables, fresh orphans, and the active temp) past cutoff so quiescence
		// does not veto the pass.
		orphanTable2 := writeAgedFile(t, dir, computeAddr([]byte("orphan-table-2")).String(), 32, 2*testGrace)
		orphanTemp2 := writeAgedFile(t, dir, tempTablePrefix+"orphan2", 32, 2*testGrace)
		backdateDir(t, dir)

		type graceResult struct {
			stats PruneStats
			err   error
		}
		graceDone := make(chan graceResult, 1)
		go func() {
			s, gerr := st.PruneUnreferencedWithGrace(ctx, testGrace)
			graceDone <- graceResult{s, gerr}
		}()
		select {
		case res := <-graceDone:
			require.NoError(t, res.err)
			require.Empty(t, res.stats.Skipped, "grace prune should not skip when all non-probe entries are aged")
			require.GreaterOrEqual(t, res.stats.FilesDeleted, 2, "grace prune should delete both planted orphans")
		case <-time.After(5 * time.Second):
			t.Fatal("PruneUnreferencedWithGrace stalled behind blocked conjoin copy")
		}
		require.False(t, exists(t, orphanTable2), "grace prune should remove orphan table")
		require.False(t, exists(t, orphanTemp2), "grace prune should remove orphan temp")
		require.True(t, exists(t, activeTempPath), "grace prune must preserve active temp file")

		close(release)
		waitConjoinIdle(t, st)
		require.GreaterOrEqual(t, st.ConjoinStats().Completed, uint64(1))
		require.Equal(t, uint64(0), st.ConjoinStats().Failed)

		require.NoError(t, st.Close())
		assertProtectedEmpty(t, ftp)
		require.Equal(t, uint64(0), q.Usage())

		verifyAllChunksReadable(t, ctx, dir, allChunks)
	})

	t.Run("ordinary_generational_gc_during_blocked_oldgen_conjoin", func(t *testing.T) {
		nomsDir := t.TempDir()
		oldgenDir := filepath.Join(nomsDir, "oldgen")
		require.NoError(t, os.MkdirAll(oldgenDir, os.ModePerm))
		q := NewUnlimitedMemQuotaProvider()

		newGen, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, nomsDir, q, false, JournalParserLoggingWarningsCb)
		require.NoError(t, err)
		oldGen, err := NewLocalStoreWithMaxTables(ctx, constants.FormatDoltString, oldgenDir, defaultMemTableSize, 2, q, false)
		require.NoError(t, err)
		ghostGen, err := NewGhostBlockStore(nomsDir)
		require.NoError(t, err)
		gcs := NewGenerationalCS(oldGen, newGen, ghostGen)
		_, err = gcs.Root(ctx)
		require.NoError(t, err)

		oldFTP := oldGen.persister.(*fsTablePersister)
		oldChunks := make(map[hash.Hash][]byte)
		for i := 0; i < 3; i++ {
			_, ch := addSingleTableWithChunks(t, ctx, oldGen, fmt.Sprintf("genc-old-%d", i), 2)
			mergeChunkMaps(oldChunks, ch)
		}
		waitConjoinIdle(t, oldGen)

		// Commit a live value and write an unreferenced value into newGen via ValueStore.
		vs := types.NewValueStore(gcs)
		liveRef, err := vs.WriteValue(ctx, types.String("generational-live-value"))
		require.NoError(t, err)
		deadRef, err := vs.WriteValue(ctx, types.String("generational-dead-value"))
		require.NoError(t, err)
		ok, err := vs.Commit(ctx, liveRef.TargetHash(), hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)

		// Block oldGen background conjoin inside writeFn, then trigger it.
		entered := make(chan string, 1)
		release := make(chan struct{})
		t.Cleanup(func() {
			select {
			case <-release:
			default:
				close(release)
			}
		})
		var once sync.Once
		oldFTP._testFtpConjoinWriteHook = func(tempPath string) {
			once.Do(func() {
				entered <- tempPath
				<-release
			})
		}

		_, ch := addSingleTableWithChunks(t, ctx, oldGen, "genc-trigger", 2)
		mergeChunkMaps(oldChunks, ch)

		var activeTempPath string
		select {
		case activeTempPath = <-entered:
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for oldGen conjoin to enter writeFn")
		}

		// Run a real ordinary generational ValueStore.GC (which promotes live
		// chunks to oldGen, swaps newGen, and calls oldGen.PruneTableFiles +
		// newGen.PruneTableFiles) while oldGen conjoin is paused in writeFn.
		// It must complete without stalling and without deleting oldGen's active temp.
		gcDone := make(chan error, 1)
		go func() {
			gcConfig := chunks.GCConfig{
				Mode:                chunks.GCMode_Default,
				ArchiveLevel:        chunks.NoArchive,
				IncrementalFileSize: chunks.IncrementalGCTablesDisabled,
			}
			gcDone <- vs.GC(ctx, gcConfig, hash.HashSet{}, hash.HashSet{}, testSafepointController{vs})
		}()

		select {
		case err := <-gcDone:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("ordinary generational GC stalled behind blocked oldGen conjoin copy")
		}
		require.True(t, exists(t, activeTempPath), "generational GC must preserve oldGen active temp file")

		close(release)
		waitConjoinIdle(t, oldGen)
		require.GreaterOrEqual(t, oldGen.ConjoinStats().Completed, uint64(1))
		require.Equal(t, uint64(0), oldGen.ConjoinStats().Failed)

		// Live value survived promotion to oldGen; dead value was collected.
		liveVal, err := vs.ReadValue(ctx, liveRef.TargetHash())
		require.NoError(t, err)
		require.Equal(t, types.String("generational-live-value"), liveVal)
		deadVal, err := vs.ReadValue(ctx, deadRef.TargetHash())
		require.NoError(t, err)
		require.Nil(t, deadVal)

		require.NoError(t, vs.Close())
		assertProtectedEmpty(t, oldFTP)
		require.Equal(t, uint64(0), q.Usage())
	})
}

func TestWriteAndProtectClearsActiveTempOnErrors(t *testing.T) {
	dir := t.TempDir()
	q := NewUnlimitedMemQuotaProvider()
	ftp := newFSTablePersister(dir, q, false).(*fsTablePersister)

	target := computeAddr([]byte("err-target")).String()
	errBoom := errors.New("injected writeFn failure")
	_, err := ftp.writeAndProtect(target, func(temp *os.File) error {
		require.True(t, ftp.isActiveTemp(filepath.Base(temp.Name())))
		return errBoom
	})
	require.ErrorIs(t, err, errBoom)
	assertProtectedEmpty(t, ftp)

	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Empty(t, entries, "failed temp file must be removed on writeFn error")

	// Also verify panic inside writeFn clears activeTemps and removes temp file.
	func() {
		defer func() {
			r := recover()
			require.Equal(t, "injected panic", r)
		}()
		_, _ = ftp.writeAndProtect(target, func(temp *os.File) error {
			require.True(t, ftp.isActiveTemp(filepath.Base(temp.Name())))
			panic("injected panic")
		})
	}()
	assertProtectedEmpty(t, ftp)

	entries, err = os.ReadDir(dir)
	require.NoError(t, err)
	require.Empty(t, entries, "failed temp file must be removed on writeFn panic")
}

func TestTableRenameDirSyncFailurePreventsPublication(t *testing.T) {
	ctx := context.Background()
	dir := makeInitializedLocalDir(t)
	q := NewUnlimitedMemQuotaProvider()

	st, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, 64, q, false)
	require.NoError(t, err)
	ftp := st.persister.(*fsTablePersister)

	errTableSync := errors.New("injected table rename dir sync failure")
	setTestSyncManifestDir(t, func(d, reason string) error {
		if d == dir && reason == "table_rename" {
			return errTableSync
		}
		return nil
	})

	tableBytes, addr, err := buildTable([][]byte{[]byte("unsynced-table-chunk")})
	require.NoError(t, err)
	_, err = st.WriteTableFile(ctx, addr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
		return io.NopCloser(bytes.NewReader(tableBytes)), uint64(len(tableBytes)), nil
	})
	require.ErrorIs(t, err, errTableSync)
	require.False(t, ftp.isProtected(addr), "failed table_rename sync must release pending protection")

	// While table_rename dir-sync still fails, Exists must not bypass the
	// durability barrier and return the unsynced file for publication.
	ex, closer, err := ftp.Exists(ctx, addr.String(), 1, &Stats{})
	require.ErrorIs(t, err, errTableSync)
	require.False(t, ex)
	require.Nil(t, closer)
	require.False(t, ftp.isProtected(addr))

	// Restore sync: Exists succeeds, then closing pending + PruneTableFiles cleans it.
	setTestSyncManifestDir(t, nil)
	ex, closer, err = ftp.Exists(ctx, addr.String(), 1, &Stats{})
	require.NoError(t, err)
	require.True(t, ex)
	require.NoError(t, closer.Close())
	require.NoError(t, st.PruneTableFiles(ctx))
	require.False(t, exists(t, filepath.Join(dir, addr.String())))

	require.NoError(t, st.Close())
	assertProtectedEmpty(t, ftp)
	require.Equal(t, uint64(0), q.Usage())
}

func triggerConjoinViaMode(t *testing.T, ctx context.Context, st *NomsBlockStore, mode string, allChunks map[hash.Hash][]byte) (triggerTable hash.Hash, err error) {
	t.Helper()
	switch mode {
	case "finalizeConjoin":
		// Store already has 3 tables with maxTables=2; adding a 4th triggers background conjoin.
		h, ch := addSingleTableWithChunks(t, ctx, st, "trigger-bg", 2)
		mergeChunkMaps(allChunks, ch)
		waitConjoinIdle(t, st)
		return h, nil
	case "ConjoinTableFiles":
		_, err := st.ConjoinTableFiles(ctx, nil)
		return hash.Hash{}, err
	default:
		t.Fatalf("unknown conjoin mode %q", mode)
		return hash.Hash{}, nil
	}
}

func TestConjoinDirSyncFailureSameProcessAndRestart(t *testing.T) {
	ctx := context.Background()
	errInjectedDirSync := errors.New("injected manifest dir fsync failure")

	for _, mode := range []string{"finalizeConjoin", "ConjoinTableFiles"} {
		t.Run(mode+"_same_process", func(t *testing.T) {
			dir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()

			maxTables := 2
			if mode == "ConjoinTableFiles" {
				maxTables = 64
			}
			st, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, maxTables, q, false)
			require.NoError(t, err)
			ftp := st.persister.(*fsTablePersister)

			allChunks := make(map[hash.Hash][]byte)
			preConjoinTables := make([]hash.Hash, 0, 3)
			for i := 0; i < 3; i++ {
				h, ch := addSingleTableWithChunks(t, ctx, st, fmt.Sprintf("pre-%d", i), 2)
				mergeChunkMaps(allChunks, ch)
				preConjoinTables = append(preConjoinTables, h)
			}
			waitConjoinIdle(t, st)

			// For finalizeConjoin, allow the trigger AddTableFilesToManifest's own
			// manifest_rename to sync cleanly, then fail manifest_rename and prune.
			var manifestSyncCalls atomic.Int32
			failFrom := int32(1)
			if mode == "finalizeConjoin" {
				failFrom = 2
			}
			setTestSyncManifestDir(t, func(d, reason string) error {
				if d != dir {
					return nil
				}
				if reason == "prune" {
					return errInjectedDirSync
				}
				if reason == "manifest_rename" && manifestSyncCalls.Add(1) >= failFrom {
					return errInjectedDirSync
				}
				return nil
			})

			_, conjoinErr := triggerConjoinViaMode(t, ctx, st, mode, allChunks)
			if mode == "ConjoinTableFiles" {
				require.ErrorIs(t, conjoinErr, errInjectedDirSync)
			}

			stats := st.ConjoinStats()
			require.GreaterOrEqual(t, stats.Failed, uint64(1))
			require.Equal(t, "update_manifest", stats.LastFailureStage)

			postSpecs := readManifestSpecs(t, ctx, dir)
			require.NotEmpty(t, postSpecs)
			postHashes := make(hash.HashSet, len(postSpecs))
			for _, s := range postSpecs {
				postHashes.Insert(s.name)
			}

			// While dir-sync still fails, PruneTableFiles must fail closed and
			// preserve BOTH the pre-rename table set AND the post-rename table set.
			require.ErrorIs(t, st.PruneTableFiles(ctx), errInjectedDirSync)
			for _, h := range preConjoinTables {
				require.True(t, exists(t, filepath.Join(dir, h.String())), "pre-rename table %s must survive while dir-sync fails", h)
			}
			for h := range postHashes {
				require.True(t, exists(t, filepath.Join(dir, h.String())), "post-rename table %s must survive while dir-sync fails", h)
			}

			// Restore dir-sync; PruneTableFiles reconciles live handle to disk
			// manifest, clears retained pins, keeps published tables, and removes
			// superseded pre-conjoin inputs.
			setTestSyncManifestDir(t, nil)
			require.NoError(t, st.PruneTableFiles(ctx))
			assertLiveHandleMatchesDiskManifest(t, ctx, st, dir)
			for h := range postHashes {
				require.True(t, exists(t, filepath.Join(dir, h.String())), "published table %s must survive recovery prune", h)
			}
			supersededRemoved := 0
			for _, h := range preConjoinTables {
				if !postHashes.Has(h) {
					require.False(t, exists(t, filepath.Join(dir, h.String())), "superseded source %s should be removed after recovery prune", h)
					supersededRemoved++
				}
			}
			require.GreaterOrEqual(t, supersededRemoved, 2, "expected superseded conjoin inputs to be reclaimed")

			require.NoError(t, st.Close())
			assertProtectedEmpty(t, ftp)
			require.Equal(t, uint64(0), q.Usage())
			verifyAllChunksReadable(t, ctx, dir, allChunks)
		})

		t.Run(mode+"_restart_while_sync_fails", func(t *testing.T) {
			dir := makeInitializedLocalDir(t)
			q1 := NewUnlimitedMemQuotaProvider()

			maxTables := 2
			if mode == "ConjoinTableFiles" {
				maxTables = 64
			}
			st1, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, maxTables, q1, false)
			require.NoError(t, err)

			allChunks := make(map[hash.Hash][]byte)
			preConjoinTables := make([]hash.Hash, 0, 3)
			for i := 0; i < 3; i++ {
				h, ch := addSingleTableWithChunks(t, ctx, st1, fmt.Sprintf("pre-r-%d", i), 2)
				mergeChunkMaps(allChunks, ch)
				preConjoinTables = append(preConjoinTables, h)
			}
			waitConjoinIdle(t, st1)

			var manifestSyncCalls atomic.Int32
			failFrom := int32(1)
			if mode == "finalizeConjoin" {
				failFrom = 2
			}
			setTestSyncManifestDir(t, func(d, reason string) error {
				if d != dir {
					return nil
				}
				if reason == "prune" {
					return errInjectedDirSync
				}
				if reason == "manifest_rename" && manifestSyncCalls.Add(1) >= failFrom {
					return errInjectedDirSync
				}
				return nil
			})

			_, conjoinErr := triggerConjoinViaMode(t, ctx, st1, mode, allChunks)
			if mode == "ConjoinTableFiles" {
				require.ErrorIs(t, conjoinErr, errInjectedDirSync)
			}

			postSpecs := readManifestSpecs(t, ctx, dir)
			postHashes := make(hash.HashSet, len(postSpecs))
			for _, s := range postSpecs {
				postHashes.Insert(s.name)
			}

			// Simulate process restart while dir-sync is still failing: close st1
			// (dropping all in-memory uncertainty flags/retained sets) and open st2.
			require.NoError(t, st1.Close())
			require.Equal(t, uint64(0), q1.Usage())

			q2 := NewUnlimitedMemQuotaProvider()
			st2, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, 64, q2, false)
			require.NoError(t, err)
			ftp2 := st2.persister.(*fsTablePersister)

			// Reopened store has no in-memory flags; both PruneTableFiles and
			// PruneUnreferencedWithGrace MUST fail closed while dir-sync fails,
			// preserving BOTH pre-rename and post-rename table sets.
			require.ErrorIs(t, st2.PruneTableFiles(ctx), errInjectedDirSync)
			for _, h := range preConjoinTables {
				require.True(t, exists(t, filepath.Join(dir, h.String())), "reopened PruneTableFiles must keep pre-rename table %s while dir-sync fails", h)
			}
			for h := range postHashes {
				require.True(t, exists(t, filepath.Join(dir, h.String())), "reopened PruneTableFiles must keep post-rename table %s while dir-sync fails", h)
			}

			backdateDir(t, dir)
			_, gerr := st2.PruneUnreferencedWithGrace(ctx, testGrace)
			require.ErrorIs(t, gerr, errInjectedDirSync)
			for _, h := range preConjoinTables {
				require.True(t, exists(t, filepath.Join(dir, h.String())), "reopened grace prune must keep pre-rename table %s while dir-sync fails", h)
			}
			for h := range postHashes {
				require.True(t, exists(t, filepath.Join(dir, h.String())), "reopened grace prune must keep post-rename table %s while dir-sync fails", h)
			}

			// Restore dir-sync and verify superseded tables are reclaimed while
			// published tables and full chunk closure survive.
			setTestSyncManifestDir(t, nil)
			require.NoError(t, st2.PruneTableFiles(ctx))
			assertLiveHandleMatchesDiskManifest(t, ctx, st2, dir)
			for h := range postHashes {
				require.True(t, exists(t, filepath.Join(dir, h.String())))
			}
			supersededRemoved := 0
			for _, h := range preConjoinTables {
				if !postHashes.Has(h) {
					require.False(t, exists(t, filepath.Join(dir, h.String())))
					supersededRemoved++
				}
			}
			require.GreaterOrEqual(t, supersededRemoved, 2)

			require.NoError(t, st2.Close())
			assertProtectedEmpty(t, ftp2)
			require.Equal(t, uint64(0), q2.Usage())

			verifyAllChunksReadable(t, ctx, dir, allChunks)
		})
	}
}

func TestConjoinPostManifestRebaseFailurePreservesPublishedTable(t *testing.T) {
	ctx := context.Background()
	errInjectedRebase := errors.New("injected post-manifest rebase failure")

	for _, mode := range []string{"finalizeConjoin", "ConjoinTableFiles"} {
		t.Run(mode, func(t *testing.T) {
			dir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()

			maxTables := 2
			if mode == "ConjoinTableFiles" {
				maxTables = 64
			}
			st, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, maxTables, q, false)
			require.NoError(t, err)
			ftp := st.persister.(*fsTablePersister)

			allChunks := make(map[hash.Hash][]byte)
			knownNonConjoined := make(hash.HashSet)
			preConjoinTables := make([]hash.Hash, 0, 3)
			for i := 0; i < 3; i++ {
				h, ch := addSingleTableWithChunks(t, ctx, st, fmt.Sprintf("rb-%d", i), 2)
				mergeChunkMaps(allChunks, ch)
				knownNonConjoined.Insert(h)
				preConjoinTables = append(preConjoinTables, h)
			}
			waitConjoinIdle(t, st)

			// Stage an independent spilled novel chunk before the local conjoin
			// hits a post-publish rebase failure: recovery must recognize that
			// this handle's own conjoin landed and keep the staged write committable.
			stagedChunk := chunks.NewChunk([]byte("rb-staged-novel-" + mode))
			require.NoError(t, st.Put(ctx, stagedChunk, noopGetAddrs))
			st.mu.Lock()
			ts, _, err := st.tables.append(ctx, st.fatalBehavior, st.memtable, st.refCheck, nil, st.hasCache, st.stats)
			require.NoError(t, err)
			st.tables = ts
			st.memtable = nil
			st.mu.Unlock()

			var failRebase atomic.Bool
			var rebaseCalls atomic.Int32
			failFrom := int32(1)
			if mode == "finalizeConjoin" {
				failFrom = 2
			}
			failRebase.Store(true)
			st._testRebaseHook = func(specs []tableSpec) error {
				if failRebase.Load() && rebaseCalls.Add(1) >= failFrom {
					return errInjectedRebase
				}
				return nil
			}

			triggerTable, conjoinErr := triggerConjoinViaMode(t, ctx, st, mode, allChunks)
			if !triggerTable.IsEmpty() {
				knownNonConjoined.Insert(triggerTable)
			}
			if mode == "ConjoinTableFiles" {
				require.ErrorIs(t, conjoinErr, errInjectedRebase)
			}

			stats := st.ConjoinStats()
			require.GreaterOrEqual(t, stats.Failed, uint64(1))
			require.Equal(t, "rebase", stats.LastFailureStage)

			// Identify the exact newly published conjoined table H (excluding both
			// the pre-conjoin tables and the 4th trigger table).
			postSpecs := readManifestSpecs(t, ctx, dir)
			postHashes := make(hash.HashSet, len(postSpecs))
			var newlyPublished []hash.Hash
			for _, s := range postSpecs {
				postHashes.Insert(s.name)
				if !knownNonConjoined.Has(s.name) {
					newlyPublished = append(newlyPublished, s.name)
				}
			}
			require.Len(t, newlyPublished, 1, "expected exactly one newly published conjoined table")
			publishedConjoined := newlyPublished[0]

			// conjoinedSrc was closed on the rebase-failure return path, so
			// ftp.protected[H] is 0 — the exact condition where legacy PruneTableFiles
			// deleted H.
			require.False(t, ftp.isProtected(publishedConjoined))

			// While rebase still fails, PruneTableFiles fails closed and preserves H.
			require.ErrorIs(t, st.PruneTableFiles(ctx), errInjectedRebase)
			require.True(t, exists(t, filepath.Join(dir, publishedConjoined.String())))

			// Clear the transient rebase error; PruneTableFiles reconciles outside
			// pruneMu without deadlocking, keeps H, clears retained pins, and removes
			// superseded pre-conjoin sources.
			failRebase.Store(false)
			require.NoError(t, st.PruneTableFiles(ctx))
			assertLiveHandleMatchesDiskManifest(t, ctx, st, dir)
			require.True(t, exists(t, filepath.Join(dir, publishedConjoined.String())), "published conjoined table must not be deleted by PruneTableFiles")
			supersededRemoved := 0
			for _, h := range preConjoinTables {
				if !postHashes.Has(h) {
					require.False(t, exists(t, filepath.Join(dir, h.String())))
					supersededRemoved++
				}
			}
			require.GreaterOrEqual(t, supersededRemoved, 2)

			// The independent spilled novel chunk staged prior to the local conjoin's
			// post-publish rebase failure must survive recovery and remain committable.
			curRoot, err := st.Root(ctx)
			require.NoError(t, err)
			ok, err := st.Commit(ctx, stagedChunk.Hash(), curRoot)
			require.NoError(t, err, "recovering from a local conjoin rebase failure must not expire valid staged writes")
			require.True(t, ok)
			allChunks[stagedChunk.Hash()] = stagedChunk.Data()
			waitConjoinIdle(t, st)

			require.NoError(t, st.Close())
			assertProtectedEmpty(t, ftp)
			require.Equal(t, uint64(0), q.Usage())
			verifyAllChunksReadable(t, ctx, dir, allChunks)
		})
	}
}

func TestConjoinSourceCleanupRespectsRepublishedManifestEntry(t *testing.T) {
	ctx := context.Background()

	republishSpec := func(dir string, spec tableSpec) error {
		fm, ferr := getFileManifest(ctx, dir)
		if ferr != nil {
			return ferr
		}
		defer func() { _ = fm.Close() }()
		ok, cur, ferr := fm.ParseIfExists(ctx, &Stats{}, nil)
		if ferr != nil {
			return ferr
		}
		if !ok {
			return errors.New("expected manifest to exist")
		}

		updatedSpecs := append([]tableSpec(nil), cur.specs...)
		updatedSpecs = append(updatedSpecs, spec)
		next := manifestContents{
			nbfVers:  cur.nbfVers,
			root:     cur.root,
			gcGen:    cur.gcGen,
			specs:    updatedSpecs,
			appendix: cur.appendix,
			lock:     generateLockHash(cur.root, updatedSpecs, cur.appendix, nil),
		}
		res, ferr := fm.Update(ctx, dherrors.FatalBehaviorError, cur.lock, next, &Stats{}, nil)
		if ferr != nil {
			return ferr
		}
		if next.lock != res.lock {
			return errors.New("republish optimistic lock failed")
		}
		return nil
	}

	t.Run("ConjoinTableFiles", func(t *testing.T) {
		dir := makeInitializedLocalDir(t)
		q := NewUnlimitedMemQuotaProvider()

		st, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, 64, q, false)
		require.NoError(t, err)
		ftp := st.persister.(*fsTablePersister)

		allChunks := make(map[hash.Hash][]byte)
		h0, ch0 := addSingleTableWithChunks(t, ctx, st, "clean-0", 2)
		mergeChunkMaps(allChunks, ch0)
		h1, ch1 := addSingleTableWithChunks(t, ctx, st, "clean-1", 2)
		mergeChunkMaps(allChunks, ch1)
		h2, ch2 := addSingleTableWithChunks(t, ctx, st, "clean-2", 2)
		mergeChunkMaps(allChunks, ch2)

		var hookErr error
		st._testConjoinBeforeCleanupHook = func() {
			hookErr = republishSpec(dir, tableSpec{name: h0, chunkCount: 2})
		}

		conjoinedHash, err := st.ConjoinTableFiles(ctx, []hash.Hash{h0, h1})
		require.NoError(t, err)
		require.NoError(t, hookErr)
		require.False(t, conjoinedHash.IsEmpty())
		require.True(t, exists(t, filepath.Join(dir, conjoinedHash.String())))
		require.True(t, exists(t, filepath.Join(dir, h2.String())))
		require.True(t, exists(t, filepath.Join(dir, h0.String())), "republished source table h0 must not be unlinked by conjoin cleanup")
		require.False(t, exists(t, filepath.Join(dir, h1.String())), "unreferenced conjoined source h1 should be unlinked")

		require.NoError(t, st.Close())
		assertProtectedEmpty(t, ftp)
		require.Equal(t, uint64(0), q.Usage())
		verifyAllChunksReadable(t, ctx, dir, allChunks)
	})

	t.Run("finalizeConjoin", func(t *testing.T) {
		dir := makeInitializedLocalDir(t)
		q := NewUnlimitedMemQuotaProvider()

		st, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, 2, q, false)
		require.NoError(t, err)
		ftp := st.persister.(*fsTablePersister)

		allChunks := make(map[hash.Hash][]byte)
		h0, ch0 := addSingleTableWithChunks(t, ctx, st, "bgclean-0", 2)
		mergeChunkMaps(allChunks, ch0)
		h1, ch1 := addSingleTableWithChunks(t, ctx, st, "bgclean-1", 2)
		mergeChunkMaps(allChunks, ch1)
		_, ch2 := addSingleTableWithChunks(t, ctx, st, "bgclean-2", 5)
		mergeChunkMaps(allChunks, ch2)
		waitConjoinIdle(t, st)

		// The 2 smallest tables (h0, h1) will be selected by inlineConjoiner{2}.
		hookErrCh := make(chan error, 1)
		var republishOnce sync.Once
		st._testConjoinBeforeCleanupHook = func() {
			republishOnce.Do(func() {
				hookErrCh <- republishSpec(dir, tableSpec{name: h0, chunkCount: 2})
			})
		}

		_, ch3 := addSingleTableWithChunks(t, ctx, st, "bgclean-3", 6)
		mergeChunkMaps(allChunks, ch3)
		waitConjoinIdle(t, st)

		select {
		case herr := <-hookErrCh:
			require.NoError(t, herr)
		default:
			t.Fatal("expected finalizeConjoin before-cleanup hook to run")
		}

		require.GreaterOrEqual(t, st.ConjoinStats().Completed, uint64(1))
		require.True(t, exists(t, filepath.Join(dir, h0.String())), "republished source table h0 must not be unlinked by finalizeConjoin cleanup")
		require.False(t, exists(t, filepath.Join(dir, h1.String())), "unreferenced conjoined source h1 should be unlinked")

		require.NoError(t, st.Close())
		assertProtectedEmpty(t, ftp)
		require.Equal(t, uint64(0), q.Usage())
		verifyAllChunksReadable(t, ctx, dir, allChunks)
	})
}

func TestUncertainPlainCommitRecoveryPreservesRootAndQuota(t *testing.T) {
	ctx := context.Background()
	dir := makeInitializedLocalDir(t)
	q := NewUnlimitedMemQuotaProvider()

	st, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, 64, q, false)
	require.NoError(t, err)
	ftp := st.persister.(*fsTablePersister)

	// Commit root A cleanly.
	chunkA := chunks.NewChunk([]byte("plain-commit-A"))
	require.NoError(t, st.Put(ctx, chunkA, noopGetAddrs))
	ok, err := st.Commit(ctx, chunkA.Hash(), hash.Hash{})
	require.NoError(t, err)
	require.True(t, ok)

	// Commit root B with manifest_rename dir-sync failure: manifest on disk now
	// points at B (and novel table H_B), while memory still thinks root is A.
	errDirSync := errors.New("injected commit dir sync failure")
	setTestSyncManifestDir(t, func(d, reason string) error {
		if d == dir && reason == "manifest_rename" {
			return errDirSync
		}
		return nil
	})
	chunkB := chunks.NewChunk([]byte("plain-commit-B"))
	require.NoError(t, st.Put(ctx, chunkB, noopGetAddrs))
	ok, err = st.Commit(ctx, chunkB.Hash(), chunkA.Hash())
	require.ErrorIs(t, err, errDirSync)
	require.False(t, ok)

	// Restore dir-sync. A stale no-op Commit(A, A) MUST reconcile to B first and
	// return (false, nil) because persistent root is B, not A!
	setTestSyncManifestDir(t, nil)
	ok, err = st.Commit(ctx, chunkA.Hash(), chunkA.Hash())
	require.NoError(t, err)
	require.False(t, ok, "stale no-op Commit(A, A) must return false when persistent root is B")

	// A stale Commit(C, A) with novel data must also return (false, nil).
	chunkC := chunks.NewChunk([]byte("plain-commit-C"))
	require.NoError(t, st.Put(ctx, chunkC, noopGetAddrs))
	ok, err = st.Commit(ctx, chunkC.Hash(), chunkA.Hash())
	require.NoError(t, err)
	require.False(t, ok, "stale Commit(C, A) must not overwrite reconciled root B")

	curRoot, err := st.Root(ctx)
	require.NoError(t, err)
	require.Equal(t, chunkB.Hash(), curRoot)

	// Run PruneTableFiles, then commit C cleanly on top of B, then Close.
	// Neither reader protection nor index quota may leak across rebase+flatten.
	require.NoError(t, st.PruneTableFiles(ctx))
	assertLiveHandleMatchesDiskManifest(t, ctx, st, dir)

	ok, err = st.Commit(ctx, chunkC.Hash(), chunkB.Hash())
	require.NoError(t, err)
	require.True(t, ok)

	require.NoError(t, st.Close())
	assertProtectedEmpty(t, ftp)
	require.Equal(t, uint64(0), q.Usage())

	// Reopen and verify root C plus all three chunks.
	verifyAllChunksReadable(t, ctx, dir, map[hash.Hash][]byte{
		chunkA.Hash(): chunkA.Data(),
		chunkB.Hash(): chunkB.Data(),
		chunkC.Hash(): chunkC.Data(),
	})
	q2 := NewUnlimitedMemQuotaProvider()
	reopened, err := NewLocalStore(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, q2, false)
	require.NoError(t, err)
	gotRoot, err := reopened.Root(ctx)
	require.NoError(t, err)
	require.Equal(t, chunkC.Hash(), gotRoot)
	require.NoError(t, reopened.Close())
	require.Equal(t, uint64(0), q2.Usage())
}

func TestUncertainJournalRecoveryAndGCSwapState(t *testing.T) {
	ctx := context.Background()
	errDirSync := errors.New("injected dir sync failure")

	t.Run("journal_backing_manifest_reconciles_after_dir_sync_failure", func(t *testing.T) {
		nomsDir := t.TempDir()
		q := NewUnlimitedMemQuotaProvider()

		st, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, nomsDir, q, false, JournalParserLoggingWarningsCb)
		require.NoError(t, err)

		// Seed journal writer with an initial committed root.
		c0 := chunks.NewChunk([]byte("journal-reconcile-root-0"))
		require.NoError(t, st.Put(ctx, c0, noopGetAddrs))
		ok, err := st.Commit(ctx, c0.Hash(), hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)

		// Add a table file to the journaled store, failing backing manifest_rename dir-sync.
		tableBytes, tableAddr, err := buildTable([][]byte{[]byte("journal-reconcile-table-chunk")})
		require.NoError(t, err)
		pending, err := st.WriteTableFile(ctx, tableAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
			return io.NopCloser(bytes.NewReader(tableBytes)), uint64(len(tableBytes)), nil
		})
		require.NoError(t, err)
		defer func() { _ = pending.Close() }()

		setTestSyncManifestDir(t, func(d, reason string) error {
			if d == nomsDir && (reason == "manifest_rename" || reason == "prune") {
				return errDirSync
			}
			return nil
		})
		err = st.AddTableFilesToManifest(ctx, map[string]int{tableAddr.String(): 1}, noopGetAddrs)
		require.ErrorIs(t, err, errDirSync)

		// While sync fails, PruneTableFiles fails closed and preserves tableAddr.
		require.ErrorIs(t, st.PruneTableFiles(ctx), errDirSync)
		require.True(t, exists(t, filepath.Join(nomsDir, tableAddr.String())))

		// Restore sync; PruneTableFiles must reconcile ChunkJournal.contents AND
		// nbs.upstream/tables against the durable backing manifest so Close() does
		// not overwrite the backing manifest with stale j.contents.
		setTestSyncManifestDir(t, nil)
		require.NoError(t, st.PruneTableFiles(ctx))
		assertLiveHandleMatchesDiskManifest(t, ctx, st, nomsDir)
		require.True(t, exists(t, filepath.Join(nomsDir, tableAddr.String())))

		require.NoError(t, st.Close())
		require.Equal(t, uint64(0), q.Usage())

		// Reopen and verify both the backing manifest table and root survived Close().
		reopened, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, nomsDir, q, false, JournalParserLoggingWarningsCb)
		require.NoError(t, err)
		gotRoot, err := reopened.Root(ctx)
		require.NoError(t, err)
		require.Equal(t, c0.Hash(), gotRoot)
		tblChunk := chunks.NewChunk([]byte("journal-reconcile-table-chunk"))
		gotTbl, err := reopened.Get(ctx, tblChunk.Hash())
		require.NoError(t, err)
		require.Equal(t, tblChunk.Data(), gotTbl.Data())
		require.NoError(t, reopened.Close())
		require.Equal(t, uint64(0), q.Usage())
	})

	t.Run("journal_immediate_close_does_not_overwrite_uncertain_manifest", func(t *testing.T) {
		nomsDir := t.TempDir()
		q := NewUnlimitedMemQuotaProvider()

		st, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, nomsDir, q, false, JournalParserLoggingWarningsCb)
		require.NoError(t, err)

		c0 := chunks.NewChunk([]byte("journal-imm-close-root-0"))
		require.NoError(t, st.Put(ctx, c0, noopGetAddrs))
		ok, err := st.Commit(ctx, c0.Hash(), hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)

		tableBytes, tableAddr, err := buildTable([][]byte{[]byte("journal-imm-close-table-chunk")})
		require.NoError(t, err)
		pending, err := st.WriteTableFile(ctx, tableAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
			return io.NopCloser(bytes.NewReader(tableBytes)), uint64(len(tableBytes)), nil
		})
		require.NoError(t, err)
		defer func() { _ = pending.Close() }()

		setTestSyncManifestDir(t, func(d, reason string) error {
			if d == nomsDir && reason == "manifest_rename" {
				return errDirSync
			}
			return nil
		})
		err = st.AddTableFilesToManifest(ctx, map[string]int{tableAddr.String(): 1}, noopGetAddrs)
		require.ErrorIs(t, err, errDirSync)

		// Restore sync and close IMMEDIATELY without running PruneTableFiles.
		// Close() must NOT flush stale j.contents over the renamed backing manifest.
		setTestSyncManifestDir(t, nil)
		require.NoError(t, pending.Close())
		require.NoError(t, st.Close())
		require.Equal(t, uint64(0), q.Usage())

		reopened, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, nomsDir, q, false, JournalParserLoggingWarningsCb)
		require.NoError(t, err)
		tblChunk := chunks.NewChunk([]byte("journal-imm-close-table-chunk"))
		gotTbl, err := reopened.Get(ctx, tblChunk.Hash())
		require.NoError(t, err, "immediate Close must not overwrite renamed backing manifest")
		require.Equal(t, tblChunk.Data(), gotTbl.Data())
		require.NoError(t, reopened.Close())
		require.Equal(t, uint64(0), q.Usage())
	})

	t.Run("journal_swap_rebase_failure_keeps_writer_readable_and_unchanged_specs_gcgen", func(t *testing.T) {
		nomsDir := t.TempDir()
		q := NewUnlimitedMemQuotaProvider()

		st, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, nomsDir, q, false, JournalParserLoggingWarningsCb)
		require.NoError(t, err)

		c0 := chunks.NewChunk([]byte("journal-swap-chunk-0"))
		require.NoError(t, st.Put(ctx, c0, noopGetAddrs))
		ok, err := st.Commit(ctx, c0.Hash(), hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)

		// Build compacted table with c0 (no journalAddr).
		compactedBytes, compactedAddr, err := buildTable([][]byte{c0.Data()})
		require.NoError(t, err)
		pending, err := st.WriteTableFile(ctx, compactedAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
			return io.NopCloser(bytes.NewReader(compactedBytes)), uint64(len(compactedBytes)), nil
		})
		require.NoError(t, err)

		// Inject a post-UpdateGCGen rebase failure on swapTables.
		errRebase := errors.New("injected journal swap rebase failure")
		var failRebase atomic.Bool
		failRebase.Store(true)
		st._testRebaseHook = func([]tableSpec) error {
			if failRebase.Load() {
				return errRebase
			}
			return nil
		}

		err = st.swapTables(ctx, []tableSpec{{name: compactedAddr, chunkCount: 1}}, chunks.GCMode_Full, nil)
		require.ErrorIs(t, err, errRebase)
		require.NoError(t, pending.Close())

		// Reading c0 through the still-unrebased journalChunkSource MUST NOT panic.
		got, err := st.Get(ctx, c0.Hash())
		require.NoError(t, err)
		require.Equal(t, c0.Data(), got.Data())

		// Clear rebase error and reconcile via PruneTableFiles: retires journal writer cleanly.
		failRebase.Store(false)
		require.NoError(t, st.PruneTableFiles(ctx))
		assertLiveHandleMatchesDiskManifest(t, ctx, st, nomsDir)
		require.False(t, exists(t, filepath.Join(nomsDir, chunkJournalName)), "retired journal should be deleted after reconciliation")

		// Now exercise an unchanged-specs GCMode_Full swap (same lock, different
		// gcGen) with manifest_rename dir-sync failure to verify equal locks do
		// not hide the changed gcGen during reconciliation!
		origLock := st.upstream.lock
		origGCGen := st.upstream.gcGen
		setTestSyncManifestDir(t, func(d, reason string) error {
			if d == nomsDir && reason == "manifest_rename" {
				return errDirSync
			}
			return nil
		})
		err = st.swapTables(ctx, []tableSpec{{name: compactedAddr, chunkCount: 1}}, chunks.GCMode_Default, nil)
		require.ErrorIs(t, err, errDirSync)

		setTestSyncManifestDir(t, nil)
		require.NoError(t, st.PruneTableFiles(ctx))
		assertLiveHandleMatchesDiskManifest(t, ctx, st, nomsDir)
		require.Equal(t, origLock, st.upstream.lock, "lock hash stayed identical with unchanged specs")
		require.NotEqual(t, origGCGen, st.upstream.gcGen, "reconciliation must advance gcGen even when lock is unchanged")

		require.NoError(t, st.Close())
		require.Equal(t, uint64(0), q.Usage())
	})

	t.Run("journal_same_root_commit_flushes_chunks_and_leftover_journal_not_replayed", func(t *testing.T) {
		nomsDir := t.TempDir()
		q := NewUnlimitedMemQuotaProvider()

		st, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, nomsDir, q, false, JournalParserLoggingWarningsCb)
		require.NoError(t, err)

		// Commit root A and compact it into a table without journalAddr so the
		// store starts with root A and no active journal.
		cA := chunks.NewChunk([]byte("same-root-A"))
		cCollected := chunks.NewChunk([]byte("collected-old-journal-chunk"))
		require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
		require.NoError(t, st.Put(ctx, cCollected, noopGetAddrs))
		ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)

		compactedBytes, compactedAddr, err := buildTable([][]byte{cA.Data()})
		require.NoError(t, err)
		pending, err := st.WriteTableFile(ctx, compactedAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
			return io.NopCloser(bytes.NewReader(compactedBytes)), uint64(len(compactedBytes)), nil
		})
		require.NoError(t, err)
		require.NoError(t, st.swapTables(ctx, []tableSpec{{name: compactedAddr, chunkCount: 1}}, chunks.GCMode_Full, nil))
		require.NoError(t, pending.Close())

		// Now put chunk X and do a same-root Commit(A, A) that fails manifest_rename
		// dir-sync when backing first adds journalAddr (before commitRootHash).
		cX := chunks.NewChunk([]byte("same-root-spilled-X"))
		require.NoError(t, st.Put(ctx, cX, noopGetAddrs))
		setTestSyncManifestDir(t, func(d, reason string) error {
			if d == nomsDir && reason == "manifest_rename" {
				return errDirSync
			}
			return nil
		})
		ok, err = st.Commit(ctx, cA.Hash(), cA.Hash())
		require.ErrorIs(t, err, errDirSync)
		require.False(t, ok)

		// Restore sync, retry same-root Commit(A, A): verify the retry actually
		// flushed and synced wr.buf / wr.unsyncd BEFORE Close() runs!
		setTestSyncManifestDir(t, nil)
		ok, err = st.Commit(ctx, cA.Hash(), cA.Hash())
		require.NoError(t, err)
		require.True(t, ok)

		cj := st.chunkJournal()
		require.NotNil(t, cj)
		cj.manifestMu.Lock()
		wr := cj.wr
		cj.manifestMu.Unlock()
		require.NotNil(t, wr)
		wr.lock.RLock()
		bufLen := len(wr.buf)
		unsyncd := wr.unsyncd
		wr.lock.RUnlock()
		require.Equal(t, 0, bufLen, "same-root commit recovery must drain journal write buffer before Close")
		require.Equal(t, uint64(0), unsyncd, "same-root commit recovery must sync journal before Close")

		require.NoError(t, st.Close())
		require.Equal(t, uint64(0), q.Usage())

		reopened, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, nomsDir, q, false, JournalParserLoggingWarningsCb)
		require.NoError(t, err)
		gotX, err := reopened.Get(ctx, cX.Hash())
		require.NoError(t, err, "same-root commit recovery must flush journal chunks before promoting")
		require.Equal(t, cX.Data(), gotX.Data())

		// Now run a GCMode_Full swap while "prune" dir-sync fails so journal
		// retirement cannot unlink chunk_journal; close immediately and verify
		// reopen deletes/ignores the leftover journal instead of reintroducing X!
		compactedBytes2, compactedAddr2, err := buildTable([][]byte{cA.Data()})
		require.NoError(t, err)
		pending2, err := reopened.WriteTableFile(ctx, compactedAddr2.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
			return io.NopCloser(bytes.NewReader(compactedBytes2)), uint64(len(compactedBytes2)), nil
		})
		require.NoError(t, err)

		setTestSyncManifestDir(t, func(d, reason string) error {
			if d == nomsDir && reason == "prune" {
				return errDirSync
			}
			return nil
		})
		err = reopened.swapTables(ctx, []tableSpec{{name: compactedAddr2, chunkCount: 1}}, chunks.GCMode_Full, nil)
		require.ErrorIs(t, err, errDirSync, "journal retirement must honor prune durability barrier")
		require.NoError(t, pending2.Close())
		require.NoError(t, reopened.Close())
		require.True(t, exists(t, filepath.Join(nomsDir, chunkJournalName)), "leftover journal remains when prune sync failed")
		require.Equal(t, uint64(0), q.Usage())

		// Restore sync and reopen: newChunkJournal must drop the obsolete
		// leftover journal rather than replaying collected chunk X!
		setTestSyncManifestDir(t, nil)
		reopened2, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, nomsDir, q, false, JournalParserLoggingWarningsCb)
		require.NoError(t, err)
		hasX, err := reopened2.Has(ctx, cX.Hash())
		require.NoError(t, err)
		require.False(t, hasX, "reopen must not reintroduce collected chunk from leftover journal")
		require.False(t, exists(t, filepath.Join(nomsDir, chunkJournalName)))
		require.NoError(t, reopened2.Close())
		require.Equal(t, uint64(0), q.Usage())
	})

	t.Run("journal_table_add_recovery_preserves_novel_spilled_journal", func(t *testing.T) {
		nomsDir := t.TempDir()
		q := NewUnlimitedMemQuotaProvider()

		st, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, nomsDir, q, false, JournalParserLoggingWarningsCb)
		require.NoError(t, err)

		// Establish root A in a compacted table with no journal yet.
		cA := chunks.NewChunk([]byte("novel-journal-root-A"))
		require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
		ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)

		compactedBytes, compactedAddr, err := buildTable([][]byte{cA.Data()})
		require.NoError(t, err)
		pending, err := st.WriteTableFile(ctx, compactedAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
			return io.NopCloser(bytes.NewReader(compactedBytes)), uint64(len(compactedBytes)), nil
		})
		require.NoError(t, err)
		require.NoError(t, st.swapTables(ctx, []tableSpec{{name: compactedAddr, chunkCount: 1}}, chunks.GCMode_Full, nil))
		require.NoError(t, pending.Close())

		// Spill a chunk into a fresh novel journal (not yet in manifest specs).
		cSpill := chunks.NewChunk([]byte("novel-spilled-chunk"))
		require.NoError(t, st.Put(ctx, cSpill, noopGetAddrs))
		st.mu.Lock()
		ts, _, err := st.tables.append(ctx, st.fatalBehavior, st.memtable, st.refCheck, nil, st.hasCache, st.stats)
		require.NoError(t, err)
		st.tables = ts
		st.memtable = nil
		st.mu.Unlock()

		// Now perform an unrelated AddTableFilesToManifest that fails manifest_rename dir-sync.
		extraBytes, extraAddr, err := buildTable([][]byte{[]byte("unrelated-table-chunk")})
		require.NoError(t, err)
		pendingExtra, err := st.WriteTableFile(ctx, extraAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
			return io.NopCloser(bytes.NewReader(extraBytes)), uint64(len(extraBytes)), nil
		})
		require.NoError(t, err)

		setTestSyncManifestDir(t, func(d, reason string) error {
			if d == nomsDir && reason == "manifest_rename" {
				return errDirSync
			}
			return nil
		})
		err = st.AddTableFilesToManifest(ctx, map[string]int{extraAddr.String(): 1}, noopGetAddrs)
		require.ErrorIs(t, err, errDirSync)
		require.NoError(t, pendingExtra.Close())

		// Restore sync and run PruneTableFiles: recovery MUST NOT retire/unlink
		// the live novel journal writer, and Get(cSpill) must still succeed!
		setTestSyncManifestDir(t, nil)
		require.NoError(t, st.PruneTableFiles(ctx))
		gotSpill, err := st.Get(ctx, cSpill.Hash())
		require.NoError(t, err)
		require.Equal(t, cSpill.Data(), gotSpill.Data())

		require.NoError(t, st.Close())
		require.Equal(t, uint64(0), q.Usage())
	})

	t.Run("journal_first_commit_durable_before_manifest_rename_without_close", func(t *testing.T) {
		nomsDir := t.TempDir()
		q := NewUnlimitedMemQuotaProvider()

		st, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, nomsDir, q, false, JournalParserLoggingWarningsCb)
		require.NoError(t, err)

		// Put X and commit(X, zero) failing manifest_rename dir-sync (before commitRootHash).
		// Chunk X MUST already be flushed & synced to chunk_journal on disk BEFORE
		// backing manifest rename, so a crash snapshot taken WITHOUT Close() recovers X!
		cX := chunks.NewChunk([]byte("first-commit-crash-X"))
		require.NoError(t, st.Put(ctx, cX, noopGetAddrs))
		setTestSyncManifestDir(t, func(d, reason string) error {
			if d == nomsDir && reason == "manifest_rename" {
				return errDirSync
			}
			return nil
		})
		ok, err := st.Commit(ctx, cX.Hash(), hash.Hash{})
		require.ErrorIs(t, err, errDirSync)
		require.False(t, ok)

		// Copy nomsDir WITHOUT calling st.Close() to simulate abrupt process crash!
		crashDir := t.TempDir()
		entries, err := os.ReadDir(nomsDir)
		require.NoError(t, err)
		for _, e := range entries {
			if e.IsDir() || e.Name() == lockFileName {
				continue
			}
			raw, rerr := os.ReadFile(filepath.Join(nomsDir, e.Name()))
			require.NoError(t, rerr)
			require.NoError(t, os.WriteFile(filepath.Join(crashDir, e.Name()), raw, 0666))
		}

		setTestSyncManifestDir(t, nil)
		qCrash := NewUnlimitedMemQuotaProvider()
		reopened, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, crashDir, qCrash, false, JournalParserLoggingWarningsCb)
		require.NoError(t, err)
		gotRoot, err := reopened.Root(ctx)
		require.NoError(t, err)
		require.Equal(t, cX.Hash(), gotRoot)
		gotX, err := reopened.Get(ctx, cX.Hash())
		require.NoError(t, err, "first-commit chunk must be durable on disk before manifest rename")
		require.Equal(t, cX.Data(), gotX.Data())
		require.NoError(t, reopened.Close())
		require.Equal(t, uint64(0), qCrash.Usage())

		require.NoError(t, st.Close())
		require.Equal(t, uint64(0), q.Usage())
	})

	t.Run("journal_empty_root_commit_and_repeated_gc_retire_and_overwrite_conflict", func(t *testing.T) {
		nomsDir := t.TempDir()
		q := NewUnlimitedMemQuotaProvider()

		st, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, nomsDir, q, false, JournalParserLoggingWarningsCb)
		require.NoError(t, err)

		// Empty-root Commit(zero, zero) failing manifest_rename dir-sync.
		cEmpty := chunks.NewChunk([]byte("empty-root-chunk"))
		require.NoError(t, st.Put(ctx, cEmpty, noopGetAddrs))
		setTestSyncManifestDir(t, func(d, reason string) error {
			if d == nomsDir && reason == "manifest_rename" {
				return errDirSync
			}
			return nil
		})
		ok, err := st.Commit(ctx, hash.Hash{}, hash.Hash{})
		require.ErrorIs(t, err, errDirSync)
		require.False(t, ok)

		setTestSyncManifestDir(t, nil)
		ok, err = st.Commit(ctx, hash.Hash{}, hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)
		cj := st.chunkJournal()
		cj.manifestMu.Lock()
		wr := cj.wr
		cj.manifestMu.Unlock()
		require.NotNil(t, wr)
		wr.lock.RLock()
		require.Equal(t, 0, len(wr.buf))
		require.Equal(t, uint64(0), wr.unsyncd)
		wr.lock.RUnlock()

		// Commit root A, compact to a single table (no journal), then spill X into
		// novel journal and repeat GC with identical root/specs/mode failing
		// manifest_rename on backing.UpdateGCGen -> recovery MUST retire j.wr even
		// though lock and gcGen are unchanged!
		cA := chunks.NewChunk([]byte("repeat-gc-root-A"))
		require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
		ok, err = st.Commit(ctx, cA.Hash(), hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)

		compactedBytes, compactedAddr, err := buildTable([][]byte{cA.Data()})
		require.NoError(t, err)
		pending, err := st.WriteTableFile(ctx, compactedAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
			return io.NopCloser(bytes.NewReader(compactedBytes)), uint64(len(compactedBytes)), nil
		})
		require.NoError(t, err)
		require.NoError(t, st.swapTables(ctx, []tableSpec{{name: compactedAddr, chunkCount: 1}}, chunks.GCMode_Full, nil))
		require.NoError(t, pending.Close())

		// Spill X into fresh novel journal.
		cX := chunks.NewChunk([]byte("repeat-gc-collected-X"))
		require.NoError(t, st.Put(ctx, cX, noopGetAddrs))
		st.mu.Lock()
		ts, _, err := st.tables.append(ctx, st.fatalBehavior, st.memtable, st.refCheck, nil, st.hasCache, st.stats)
		require.NoError(t, err)
		st.tables = ts
		st.memtable = nil
		st.mu.Unlock()

		// Fail manifest_rename on the 2nd rename (backing.UpdateGCGen) after
		// preparatory flush succeeds (or on the 1st if preparatory flush is no-op).
		var renameCalls atomic.Int32
		setTestSyncManifestDir(t, func(d, reason string) error {
			if d == nomsDir && reason == "manifest_rename" {
				// Preparatory flush does not write if j.contents matches backing;
				// fail when UpdateGCGen runs (2nd call if prep flushed, else 1st).
				if renameCalls.Add(1) >= 2 {
					return errDirSync
				}
			}
			return nil
		})
		err = st.swapTables(ctx, []tableSpec{{name: compactedAddr, chunkCount: 1}}, chunks.GCMode_Full, nil)
		require.ErrorIs(t, err, errDirSync)

		setTestSyncManifestDir(t, nil)
		require.NoError(t, st.PruneTableFiles(ctx))
		assertLiveHandleMatchesDiskManifest(t, ctx, st, nomsDir)
		cj.manifestMu.Lock()
		require.Nil(t, cj.wr, "repeated identical-lock GC recovery must retire novel journal writer")
		cj.manifestMu.Unlock()
		require.False(t, exists(t, filepath.Join(nomsDir, chunkJournalName)))

		// Also verify OverwriteStoreManifest returns ErrConcurrentManifestWriteDuringOverwrite
		// instead of overwriting an unrecovered table add!
		extraBytes, extraAddr, err := buildTable([][]byte{[]byte("overwrite-keep-chunk")})
		require.NoError(t, err)
		pendingExtra, err := st.WriteTableFile(ctx, extraAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
			return io.NopCloser(bytes.NewReader(extraBytes)), uint64(len(extraBytes)), nil
		})
		require.NoError(t, err)
		setTestSyncManifestDir(t, func(d, reason string) error {
			if d == nomsDir && reason == "manifest_rename" {
				return errDirSync
			}
			return nil
		})
		err = st.AddTableFilesToManifest(ctx, map[string]int{extraAddr.String(): 1}, noopGetAddrs)
		require.ErrorIs(t, err, errDirSync)
		require.NoError(t, pendingExtra.Close())

		setTestSyncManifestDir(t, nil)
		err = OverwriteStoreManifest(ctx, st, cA.Hash(), map[hash.Hash]uint32{compactedAddr: 1}, nil)
		require.ErrorIs(t, err, ErrConcurrentManifestWriteDuringOverwrite)
		assertLiveHandleMatchesDiskManifest(t, ctx, st, nomsDir)

		require.NoError(t, st.Close())
		require.Equal(t, uint64(0), q.Usage())
	})

	t.Run("delete_journal_and_index_files_idempotent_on_partial_unlink", func(t *testing.T) {
		dir := t.TempDir()
		jPath := filepath.Join(dir, chunkJournalName)
		idxPath := filepath.Join(dir, journalIndexFileName)
		require.NoError(t, os.WriteFile(jPath, []byte("j"), 0666))
		// Place a non-empty directory at idxPath so removing jPath succeeds
		// while removing idxPath fails, then clean the blocker and retry.
		require.NoError(t, os.Mkdir(idxPath, 0755))
		require.NoError(t, os.WriteFile(filepath.Join(idxPath, "blocker"), []byte("b"), 0666))

		err := deleteJournalAndIndexFiles(ctx, jPath)
		require.Error(t, err)
		require.False(t, exists(t, jPath))
		require.True(t, exists(t, idxPath))

		// Clear blocker and retry: must NOT fail with ENOENT on missing jPath!
		require.NoError(t, os.Remove(filepath.Join(idxPath, "blocker")))
		require.NoError(t, deleteJournalAndIndexFiles(ctx, jPath))
		require.False(t, exists(t, idxPath))
	})

	t.Run("uncertain_gc_swap_purges_hasCache_and_preserves_subsequent_puts", func(t *testing.T) {
		dir := makeInitializedLocalDir(t)
		q := NewUnlimitedMemQuotaProvider()

		st, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, 64, q, false)
		require.NoError(t, err)
		ftp := st.persister.(*fsTablePersister)

		// Commit chunkDead first, then commit chunkKeep referencing chunkDead via
		// getAddrs so chunkDead is genuinely populated in st.hasCache!
		chunkDead := chunks.NewChunk([]byte("gc-swap-dead"))
		require.NoError(t, st.Put(ctx, chunkDead, noopGetAddrs))
		ok, err := st.Commit(ctx, chunkDead.Hash(), hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)

		chunkKeep := chunks.NewChunk([]byte("gc-swap-keep"))
		require.NoError(t, st.Put(ctx, chunkKeep, func(chunks.Chunk) chunks.InsertAddrsCb {
			return func(ctx context.Context, addrs hash.HashSet, _ chunks.PendingRefExists) error {
				addrs.Insert(chunkDead.Hash())
				return nil
			}
		}))
		ok, err = st.Commit(ctx, chunkKeep.Hash(), chunkDead.Hash())
		require.NoError(t, err)
		require.True(t, ok)

		// Verify chunkDead is actually cached in st.hasCache before swapTables.
		require.True(t, st.hasCache.Contains(chunkDead.Hash()), "chunkDead must be in hasCache before swap")

		// Build a compacted table containing ONLY chunkKeep.
		compactedBytes, compactedAddr, err := buildTable([][]byte{chunkKeep.Data()})
		require.NoError(t, err)
		pending, err := st.WriteTableFile(ctx, compactedAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
			return io.NopCloser(bytes.NewReader(compactedBytes)), uint64(len(compactedBytes)), nil
		})
		require.NoError(t, err)

		// Put a pre-swap novel chunk in memtable so we verify swap recovery clears it.
		chunkPreSwapNovel := chunks.NewChunk([]byte("gc-swap-pre-novel-memtable"))
		require.NoError(t, st.Put(ctx, chunkPreSwapNovel, noopGetAddrs))

		// Fail manifest_rename dir-sync inside swapTables.
		setTestSyncManifestDir(t, func(d, reason string) error {
			if d == dir && reason == "manifest_rename" {
				return errDirSync
			}
			return nil
		})
		err = st.swapTables(ctx, []tableSpec{{name: compactedAddr, chunkCount: 1}}, chunks.GCMode_Full, nil)
		require.ErrorIs(t, err, errDirSync)
		require.NoError(t, pending.Close())

		// Restore sync. A subsequent Put(chunkPostSwap) MUST reconcile first (purging
		// hasCache and clearing pre-swap memtable) so chunkPostSwap is NOT wiped by
		// the next Commit!
		setTestSyncManifestDir(t, nil)
		chunkPostSwap := chunks.NewChunk([]byte("gc-swap-post-put"))
		require.NoError(t, st.Put(ctx, chunkPostSwap, noopGetAddrs))
		require.False(t, st.hasCache.Contains(chunkDead.Hash()), "hasCache must be purged after GC swap reconciliation")

		// Pre-swap novel chunk was discarded, collected chunkDead is rejected,
		// while post-swap Put(chunkPostSwap) survives and commits cleanly!
		hasPreNovel, err := st.Has(ctx, chunkPreSwapNovel.Hash())
		require.NoError(t, err)
		require.False(t, hasPreNovel, "pre-swap memtable chunk must be cleared by GC swap reconciliation")

		ok, err = st.Commit(ctx, chunkDead.Hash(), chunkKeep.Hash())
		require.Error(t, err, "Commit referencing collected chunkDead must fail after GC swap reconciliation")
		require.False(t, ok)

		ok, err = st.Commit(ctx, chunkPostSwap.Hash(), chunkKeep.Hash())
		require.NoError(t, err, "Put accepted after failed GC swap must survive and commit cleanly")
		require.True(t, ok)

		require.NoError(t, st.PruneTableFiles(ctx))
		assertLiveHandleMatchesDiskManifest(t, ctx, st, dir)

		hasDeadAfter, err := st.Has(ctx, chunkDead.Hash())
		require.NoError(t, err)
		require.False(t, hasDeadAfter, "collected chunkDead must no longer report Has==true")

		require.NoError(t, st.Close())
		assertProtectedEmpty(t, ftp)
		require.Equal(t, uint64(0), q.Usage())
	})
}

func TestCloseDrainsActivePruneAndSameHandleManifestContention(t *testing.T) {
	ctx := context.Background()

	t.Run("close_drains_active_prune", func(t *testing.T) {
		dir := makeInitializedLocalDir(t)
		q := NewUnlimitedMemQuotaProvider()

		st, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, 64, q, false)
		require.NoError(t, err)
		ftp := st.persister.(*fsTablePersister)

		_, ch := addSingleTableWithChunks(t, ctx, st, "close-drain-0", 2)
		orphan := writeAgedFile(t, dir, computeAddr([]byte("close-drain-orphan")).String(), 32, 2*testGrace)
		backdateDir(t, dir)

		enteredPrune := make(chan struct{})
		releasePrune := make(chan struct{})
		t.Cleanup(func() {
			_testPruneUnderLockHook = nil
			select {
			case <-releasePrune:
			default:
				close(releasePrune)
			}
		})
		var pruneOnce sync.Once
		_testPruneUnderLockHook = func() {
			pruneOnce.Do(func() {
				close(enteredPrune)
				<-releasePrune
			})
		}

		pruneDone := make(chan error, 1)
		go func() {
			_, perr := st.PruneUnreferencedWithGrace(ctx, testGrace)
			pruneDone <- perr
		}()

		select {
		case <-enteredPrune:
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for grace prune to enter manifest lock")
		}

		closeWaiting := make(chan struct{})
		var waitOnce sync.Once
		st._testDrainWaitHook = func() {
			waitOnce.Do(func() { close(closeWaiting) })
		}

		closeDone := make(chan error, 1)
		go func() {
			closeDone <- st.Close()
		}()

		select {
		case <-closeWaiting:
		case err := <-closeDone:
			t.Fatalf("Close returned before active prune completed: %v", err)
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for Close to park on active prune")
		}

		close(releasePrune)
		require.NoError(t, <-pruneDone)
		require.NoError(t, <-closeDone)
		require.False(t, exists(t, orphan))
		assertProtectedEmpty(t, ftp)
		require.Equal(t, uint64(0), q.Usage())
		verifyAllChunksReadable(t, ctx, dir, ch)
	})

	t.Run("same_handle_prune_and_manifest_update_contention", func(t *testing.T) {
		dir := makeInitializedLocalDir(t)
		q := NewUnlimitedMemQuotaProvider()

		st, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, 4, q, false)
		require.NoError(t, err)
		ftp := st.persister.(*fsTablePersister)

		stopPrune := make(chan struct{})
		var pruneCount atomic.Int64
		pruneErrCh := make(chan error, 1)
		go func() {
			for {
				select {
				case <-stopPrune:
					pruneErrCh <- nil
					return
				default:
					if perr := st.PruneTableFiles(ctx); perr != nil {
						pruneErrCh <- perr
						return
					}
					pruneCount.Add(1)
				}
			}
		}()

		allChunks := make(map[hash.Hash][]byte)
		for i := 0; i < 16; i++ {
			_, ch := addSingleTableWithChunks(t, ctx, st, fmt.Sprintf("contend-%02d", i), 2)
			mergeChunkMaps(allChunks, ch)
		}
		require.Eventually(t, func() bool {
			return pruneCount.Load() >= 5
		}, 5*time.Second, 5*time.Millisecond)

		close(stopPrune)
		require.NoError(t, <-pruneErrCh)
		waitConjoinIdle(t, st)
		require.NoError(t, st.Close())
		assertProtectedEmpty(t, ftp)
		require.Equal(t, uint64(0), q.Usage())
		verifyAllChunksReadable(t, ctx, dir, allChunks)
	})
}

func TestConjoinTableFilesPropagatesCleanupErrorAndSuperseded(t *testing.T) {
	ctx := context.Background()

	t.Run("cleanup_dir_sync_error_propagates", func(t *testing.T) {
		dir := makeInitializedLocalDir(t)
		q := NewUnlimitedMemQuotaProvider()
		st, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, 64, q, false)
		require.NoError(t, err)

		h0, _ := addSingleTableWithChunks(t, ctx, st, "cerr-0", 2)
		h1, _ := addSingleTableWithChunks(t, ctx, st, "cerr-1", 2)

		errPruneSync := errors.New("injected cleanup dir sync error")
		setTestSyncManifestDir(t, func(d, reason string) error {
			if d == dir && reason == "prune" {
				return errPruneSync
			}
			return nil
		})

		_, err = st.ConjoinTableFiles(ctx, []hash.Hash{h0, h1})
		require.ErrorIs(t, err, errPruneSync)
		require.True(t, exists(t, filepath.Join(dir, h0.String())))
		require.True(t, exists(t, filepath.Join(dir, h1.String())))

		setTestSyncManifestDir(t, nil)
		require.NoError(t, st.Close())
		require.Equal(t, uint64(0), q.Usage())
	})

	t.Run("superseded_conjoin_does_not_return_unpublished_hash", func(t *testing.T) {
		dir := makeInitializedLocalDir(t)
		q := NewUnlimitedMemQuotaProvider()
		st, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, 64, q, false)
		require.NoError(t, err)
		ftp := st.persister.(*fsTablePersister)

		h0, _ := addSingleTableWithChunks(t, ctx, st, "sup-0", 2)
		h1, _ := addSingleTableWithChunks(t, ctx, st, "sup-1", 2)
		h2, _ := addSingleTableWithChunks(t, ctx, st, "sup-2", 2)

		// Simulate a concurrent handle conjoining h0+h1 out from under st while
		// st is inside ConjoinAll's writeFn.
		var hookErr error
		var once sync.Once
		ftp._testFtpConjoinWriteHook = func(string) {
			once.Do(func() {
				qOther := NewUnlimitedMemQuotaProvider()
				stOther, oerr := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, 64, qOther, false)
				if oerr != nil {
					hookErr = oerr
					return
				}
				_, hookErr = stOther.ConjoinTableFiles(ctx, []hash.Hash{h0, h1, h2})
				if cerr := stOther.Close(); hookErr == nil {
					hookErr = cerr
				}
			})
		}

		// ConjoinTableFiles on [h0, h1] loses the manifest race to [h0, h1, h2]
		// and must return an error rather than an unpublished hash.
		gotHash, err := st.ConjoinTableFiles(ctx, []hash.Hash{h0, h1})
		require.NoError(t, hookErr)
		require.Error(t, err)
		require.True(t, gotHash.IsEmpty())

		require.NoError(t, st.Close())
		require.Equal(t, uint64(0), q.Usage())
	})

	t.Run("conjoin_stats_consistent_under_concurrent_polling", func(t *testing.T) {
		dir := makeInitializedLocalDir(t)
		q := NewUnlimitedMemQuotaProvider()
		st, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, 64, q, false)
		require.NoError(t, err)

		stop := make(chan struct{})
		pollErrCh := make(chan error, 1)
		go func() {
			for {
				select {
				case <-stop:
					pollErrCh <- nil
					return
				default:
					snap := st.ConjoinStats()
					if snap.Failed > 0 && (snap.LastFailureStage == "" || snap.LastFailureErr == "") {
						pollErrCh <- fmt.Errorf("torn ConjoinStats snapshot: %+v", snap)
						return
					}
				}
			}
		}()

		for i := 0; i < 200; i++ {
			st.recordConjoinFailure("rebase", fmt.Errorf("err-%d", i))
		}
		close(stop)
		require.NoError(t, <-pollErrCh)
		require.NoError(t, st.Close())
		require.Equal(t, uint64(0), q.Usage())
	})
}

func TestGenerationalPruneJournalRaceAndDrain(t *testing.T) {
	ctx := context.Background()

	t.Run("generational_prune_and_grace_unsupported_on_journal", func(t *testing.T) {
		nomsDir := t.TempDir()
		oldgenDir := filepath.Join(nomsDir, "oldgen")
		require.NoError(t, os.MkdirAll(oldgenDir, os.ModePerm))
		q := NewUnlimitedMemQuotaProvider()

		newGen, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, nomsDir, q, false, JournalParserLoggingWarningsCb)
		require.NoError(t, err)
		oldGen, err := NewLocalStoreWithMaxTables(ctx, constants.FormatDoltString, oldgenDir, defaultMemTableSize, 4, q, false)
		require.NoError(t, err)
		ghostGen, err := NewGhostBlockStore(nomsDir)
		require.NoError(t, err)
		gcs := NewGenerationalCS(oldGen, newGen, ghostGen)
		_, err = gcs.Root(ctx)
		require.NoError(t, err)

		c1 := chunks.NewChunk([]byte("gen-new-chunk-1"))
		require.NoError(t, newGen.Put(ctx, c1, noopGetAddrs))
		ok, err := newGen.Commit(ctx, c1.Hash(), hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)

		_, oldChunks := addSingleTableWithChunks(t, ctx, oldGen, "gen-old-0", 2)

		oldOrphan := writeAgedFile(t, oldgenDir, computeAddr([]byte("old-orphan")).String(), 16, 2*testGrace)
		newOrphan := writeAgedFile(t, nomsDir, computeAddr([]byte("new-orphan")).String(), 16, 2*testGrace)

		require.NoError(t, gcs.PruneTableFiles(ctx))
		require.False(t, exists(t, oldOrphan))
		require.False(t, exists(t, newOrphan))

		// PruneUnreferencedWithGrace stays plain-local only; journaled newGen
		// keeps returning ErrGracePruneUnsupported.
		_, err = newGen.PruneUnreferencedWithGrace(ctx, testGrace)
		require.ErrorIs(t, err, ErrGracePruneUnsupported)

		require.NoError(t, gcs.Close())
		require.Equal(t, uint64(0), q.Usage())
		verifyAllChunksReadable(t, ctx, oldgenDir, oldChunks)
	})

	t.Run("journal_concurrent_update_gcgen_and_prune_race", func(t *testing.T) {
		nomsDir := t.TempDir()
		q := NewUnlimitedMemQuotaProvider()

		st, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, nomsDir, q, false, JournalParserLoggingWarningsCb)
		require.NoError(t, err)

		c0 := chunks.NewChunk([]byte("journal-race-seed"))
		require.NoError(t, st.Put(ctx, c0, noopGetAddrs))
		ok, err := st.Commit(ctx, c0.Hash(), hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)

		allChunks := map[hash.Hash][]byte{c0.Hash(): c0.Data()}

		var prunePasses atomic.Int64
		firstPruneDone := make(chan struct{})
		var firstPruneOnce sync.Once
		stopPrune := make(chan struct{})
		pruneErrCh := make(chan error, 1)
		go func() {
			for {
				select {
				case <-stopPrune:
					pruneErrCh <- nil
					return
				default:
					if perr := st.PruneTableFiles(ctx); perr != nil {
						pruneErrCh <- perr
						return
					}
					prunePasses.Add(1)
					firstPruneOnce.Do(func() { close(firstPruneDone) })
				}
			}
		}()

		select {
		case <-firstPruneDone:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for prune goroutine to complete a pass")
		}

		lastRoot := c0.Hash()
		for i := 0; i < 24; i++ {
			if i%4 == 0 {
				_, ch := addSingleTableWithChunks(t, ctx, st, fmt.Sprintf("jrace-tbl-%02d", i), 2)
				mergeChunkMaps(allChunks, ch)
			}
			c := chunks.NewChunk([]byte(fmt.Sprintf("journal-race-commit-%02d", i)))
			require.NoError(t, st.Put(ctx, c, noopGetAddrs))
			committed, cerr := st.Commit(ctx, c.Hash(), lastRoot)
			require.NoError(t, cerr)
			require.True(t, committed)
			lastRoot = c.Hash()
			allChunks[c.Hash()] = c.Data()
		}

		// Drive an UpdateGCGen that retires the journal writer (swapTables without
		// journalAddr) while the prune goroutine is actively running under -race!
		payloads := make([][]byte, 0, len(allChunks))
		for _, b := range allChunks {
			payloads = append(payloads, b)
		}
		compactedBytes, compactedAddr, err := buildTable(payloads)
		require.NoError(t, err)
		pending, err := st.WriteTableFile(ctx, compactedAddr.String(), 0, len(payloads), nil, func() (io.ReadCloser, uint64, error) {
			return io.NopCloser(bytes.NewReader(compactedBytes)), uint64(len(compactedBytes)), nil
		})
		require.NoError(t, err)
		defer func() { _ = pending.Close() }()

		require.NoError(t, st.swapTables(ctx, []tableSpec{{name: compactedAddr, chunkCount: uint32(len(payloads))}}, chunks.GCMode_Full, nil))

		// Commit one more chunk after journal writer retirement (re-bootstrapping
		// journal cleanly while prune still runs).
		cFinal := chunks.NewChunk([]byte("journal-race-after-gcgen"))
		require.NoError(t, st.Put(ctx, cFinal, noopGetAddrs))
		committed, err := st.Commit(ctx, cFinal.Hash(), lastRoot)
		require.NoError(t, err)
		require.True(t, committed)
		lastRoot = cFinal.Hash()
		allChunks[cFinal.Hash()] = cFinal.Data()

		require.Eventually(t, func() bool {
			return prunePasses.Load() >= 5
		}, 5*time.Second, 5*time.Millisecond)

		close(stopPrune)
		require.NoError(t, <-pruneErrCh)
		require.NoError(t, st.Close())
		require.Equal(t, uint64(0), q.Usage())

		reopened, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, nomsDir, q, false, JournalParserLoggingWarningsCb)
		require.NoError(t, err)
		gotRoot, err := reopened.Root(ctx)
		require.NoError(t, err)
		require.Equal(t, lastRoot, gotRoot, "reopened root must match final committed root")
		for h, want := range allChunks {
			got, gerr := reopened.Get(ctx, h)
			require.NoError(t, gerr, "missing journal chunk %s after concurrent update+gcgen+prune", h)
			require.Equal(t, want, got.Data())
		}
		require.NoError(t, reopened.Close())
		require.Equal(t, uint64(0), q.Usage())
	})

	t.Run("begin_gc_and_close_drain_active_conjoin", func(t *testing.T) {
		for _, action := range []string{"BeginGC", "Close"} {
			t.Run(action, func(t *testing.T) {
				dir := makeInitializedLocalDir(t)
				q := NewUnlimitedMemQuotaProvider()
				st, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, 2, q, false)
				require.NoError(t, err)
				ftp := st.persister.(*fsTablePersister)

				allChunks := make(map[hash.Hash][]byte)
				for i := 0; i < 3; i++ {
					_, ch := addSingleTableWithChunks(t, ctx, st, fmt.Sprintf("drain-%s-%d", action, i), 2)
					mergeChunkMaps(allChunks, ch)
				}
				waitConjoinIdle(t, st)

				entered := make(chan struct{})
				release := make(chan struct{})
				t.Cleanup(func() {
					select {
					case <-release:
					default:
						close(release)
					}
				})
				var once sync.Once
				ftp._testFtpConjoinWriteHook = func(string) {
					once.Do(func() {
						close(entered)
						<-release
					})
				}

				_, ch := addSingleTableWithChunks(t, ctx, st, "drain-trigger", 2)
				mergeChunkMaps(allChunks, ch)

				select {
				case <-entered:
				case <-time.After(10 * time.Second):
					t.Fatal("timed out waiting for background conjoin")
				}

				actionWaiting := make(chan struct{})
				var waitOnce sync.Once
				st._testDrainWaitHook = func() {
					waitOnce.Do(func() { close(actionWaiting) })
				}

				actionDone := make(chan error, 1)
				go func() {
					if action == "BeginGC" {
						actionDone <- st.BeginGC(ctx, func(hash.Hash) bool { return false }, chunks.GCMode_Full)
					} else {
						actionDone <- st.Close()
					}
				}()

				// Deterministically prove action reached conjoinOpCond.Wait().
				select {
				case <-actionWaiting:
				case err := <-actionDone:
					t.Fatalf("%s returned before active conjoin finished: %v", action, err)
				case <-time.After(5 * time.Second):
					t.Fatalf("timed out waiting for %s to enter drain wait", action)
				}

				close(release)
				select {
				case err := <-actionDone:
					require.NoError(t, err)
				case <-time.After(10 * time.Second):
					t.Fatalf("%s timed out draining active conjoin", action)
				}

				require.GreaterOrEqual(t, st.ConjoinStats().Completed, uint64(1))
				if action == "BeginGC" {
					st.EndGC(chunks.GCMode_Full)
					require.NoError(t, st.Close())
				}
				assertProtectedEmpty(t, ftp)
				require.Equal(t, uint64(0), q.Usage())
				verifyAllChunksReadable(t, ctx, dir, allChunks)
			})
		}
	})
}

func copyStoreSnapshotWithoutClose(t *testing.T, srcDir string) string {
	t.Helper()
	dstDir := t.TempDir()
	entries, err := os.ReadDir(srcDir)
	require.NoError(t, err)
	for _, e := range entries {
		if e.IsDir() || e.Name() == lockFileName {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(srcDir, e.Name()))
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dstDir, e.Name()), raw, 0666))
	}
	return dstDir
}

func TestJournalDurabilityAndRecoveryEdgeCases(t *testing.T) {
	ctx := context.Background()
	errDirSync := errors.New("injected dir sync failure")

	t.Run("zero_chunk_journal_duplicate_put_preserves_root_across_crash", func(t *testing.T) {
		nomsDir := t.TempDir()
		q := NewUnlimitedMemQuotaProvider()

		st, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, nomsDir, q, false, JournalParserLoggingWarningsCb)
		require.NoError(t, err)

		cA := chunks.NewChunk([]byte("zero-journal-chunk-A"))
		cB := chunks.NewChunk([]byte("zero-journal-chunk-B"))
		require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
		require.NoError(t, st.Put(ctx, cB, noopGetAddrs))
		ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)

		// Compact both chunks into a single table and retire the journal.
		compactedBytes, compactedAddr, err := buildTable([][]byte{cA.Data(), cB.Data()})
		require.NoError(t, err)
		pending, err := st.WriteTableFile(ctx, compactedAddr.String(), 0, 2, nil, func() (io.ReadCloser, uint64, error) {
			return io.NopCloser(bytes.NewReader(compactedBytes)), uint64(len(compactedBytes)), nil
		})
		require.NoError(t, err)
		require.NoError(t, st.swapTables(ctx, []tableSpec{{name: compactedAddr, chunkCount: 2}}, chunks.GCMode_Full, nil))
		require.NoError(t, pending.Close())
		require.False(t, exists(t, filepath.Join(nomsDir, chunkJournalName)))

		// Duplicate Put(A) creates a fresh 0-chunk journal (deduped against the
		// compacted table), then Commit(B, A) advances root without journalAddr in specs.
		require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
		ok, err = st.Commit(ctx, cB.Hash(), cA.Hash())
		require.NoError(t, err)
		require.True(t, ok)

		// Simulate abrupt exit without Close(): reopen must preserve acknowledged root B.
		crashDir := copyStoreSnapshotWithoutClose(t, nomsDir)
		qCrash := NewUnlimitedMemQuotaProvider()
		reopened, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, crashDir, qCrash, false, JournalParserLoggingWarningsCb)
		require.NoError(t, err)
		gotRoot, err := reopened.Root(ctx)
		require.NoError(t, err)
		require.Equal(t, cB.Hash(), gotRoot, "acknowledged root after 0-chunk journal commit must survive crash")
		gotB, err := reopened.Get(ctx, cB.Hash())
		require.NoError(t, err)
		require.Equal(t, cB.Data(), gotB.Data())
		require.NoError(t, reopened.Close())
		require.Equal(t, uint64(0), qCrash.Usage())

		require.NoError(t, st.Close())
		require.Equal(t, uint64(0), q.Usage())
	})

	t.Run("empty_root_recovery_from_nonzero_root_does_not_resurrect_previous_root", func(t *testing.T) {
		nomsDir := t.TempDir()
		q := NewUnlimitedMemQuotaProvider()

		st, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, nomsDir, q, false, JournalParserLoggingWarningsCb)
		require.NoError(t, err)

		// Establish compacted non-empty root A with no journal file.
		cA := chunks.NewChunk([]byte("empty-root-prev-A"))
		require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
		ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)

		compactedBytes, compactedAddr, err := buildTable([][]byte{cA.Data()})
		require.NoError(t, err)
		pending, err := st.WriteTableFile(ctx, compactedAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
			return io.NopCloser(bytes.NewReader(compactedBytes)), uint64(len(compactedBytes)), nil
		})
		require.NoError(t, err)
		require.NoError(t, st.swapTables(ctx, []tableSpec{{name: compactedAddr, chunkCount: 1}}, chunks.GCMode_Full, nil))
		require.NoError(t, pending.Close())

		// Put X (fresh journal is seeded with root A) and fail manifest_rename dir-sync
		// during Commit(zero, A).
		cX := chunks.NewChunk([]byte("empty-root-new-X"))
		require.NoError(t, st.Put(ctx, cX, noopGetAddrs))
		setTestSyncManifestDir(t, func(d, reason string) error {
			if d == nomsDir && reason == "manifest_rename" {
				return errDirSync
			}
			return nil
		})
		ok, err = st.Commit(ctx, hash.Hash{}, cA.Hash())
		require.ErrorIs(t, err, errDirSync)
		require.False(t, ok)

		// Restore dir-sync and commit(zero, zero): recovery must record zero root in
		// the journal so reopen never resurrects A.
		setTestSyncManifestDir(t, nil)
		ok, err = st.Commit(ctx, hash.Hash{}, hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)

		crashDir := copyStoreSnapshotWithoutClose(t, nomsDir)
		qCrash := NewUnlimitedMemQuotaProvider()
		reopened, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, crashDir, qCrash, false, JournalParserLoggingWarningsCb)
		require.NoError(t, err)
		gotRoot, err := reopened.Root(ctx)
		require.NoError(t, err)
		require.Equal(t, hash.Hash{}, gotRoot, "reopen must keep recovered empty root instead of resurrecting A")
		gotX, err := reopened.Get(ctx, cX.Hash())
		require.NoError(t, err)
		require.Equal(t, cX.Data(), gotX.Data())
		require.NoError(t, reopened.Close())
		require.Equal(t, uint64(0), qCrash.Usage())

		require.NoError(t, st.Close())
		require.Equal(t, uint64(0), q.Usage())
	})

	t.Run("conflict_rebase_with_buffered_journal_chunk_syncs_on_noop_commit", func(t *testing.T) {
		nomsDir := t.TempDir()
		q := NewUnlimitedMemQuotaProvider()

		st, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, nomsDir, q, false, JournalParserLoggingWarningsCb)
		require.NoError(t, err)

		cA := chunks.NewChunk([]byte("conflict-rebase-A"))
		cB := chunks.NewChunk([]byte("conflict-rebase-B"))
		require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
		require.NoError(t, st.Put(ctx, cB, noopGetAddrs))
		ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)

		// OverwriteStoreManifest moves the manifest root from A to B while leaving
		// st.upstream at A, with journalAddr still in specs.
		st.mu.RLock()
		specsMap := make(map[hash.Hash]uint32, len(st.upstream.specs))
		for _, s := range st.upstream.specs {
			specsMap[s.name] = s.chunkCount
		}
		st.mu.RUnlock()
		require.NoError(t, OverwriteStoreManifest(ctx, st, cB.Hash(), specsMap, nil))

		// Put X and attempt Commit(X, A): spills X into journalWriter.buf, then hits
		// optimistic lock failure and rebases to B, clearing tables.novel.
		cX := chunks.NewChunk([]byte("conflict-rebase-buffered-X"))
		require.NoError(t, st.Put(ctx, cX, noopGetAddrs))
		ok, err = st.Commit(ctx, cX.Hash(), cA.Hash())
		require.NoError(t, err)
		require.False(t, ok)

		cj := st.chunkJournal()
		st.mu.RLock()
		require.Empty(t, st.tables.novel)
		require.Nil(t, st.memtable)
		st.mu.RUnlock()
		require.True(t, cj.hasUnsyncedData(), "spilled chunk X must still be tracked as unsynced")

		// A subsequent Commit(B, B) must flush and sync X rather than taking the no-op path.
		ok, err = st.Commit(ctx, cB.Hash(), cB.Hash())
		require.NoError(t, err)
		require.True(t, ok)
		require.False(t, cj.hasUnsyncedData(), "Commit(B, B) must flush and sync buffered journal chunk X")

		// Crash snapshot without Close() must contain X and root B.
		crashDir := copyStoreSnapshotWithoutClose(t, nomsDir)
		qCrash := NewUnlimitedMemQuotaProvider()
		reopened, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, crashDir, qCrash, false, JournalParserLoggingWarningsCb)
		require.NoError(t, err)
		gotRoot, err := reopened.Root(ctx)
		require.NoError(t, err)
		require.Equal(t, cB.Hash(), gotRoot)
		gotX, err := reopened.Get(ctx, cX.Hash())
		require.NoError(t, err, "spilled chunk X must be durable on disk after Commit(B, B)")
		require.Equal(t, cX.Data(), gotX.Data())
		require.NoError(t, reopened.Close())
		require.Equal(t, uint64(0), qCrash.Usage())

		require.NoError(t, st.Close())
		require.Equal(t, uint64(0), q.Usage())
	})

	t.Run("table_rebase_failure_after_root_only_journal_commit_preserves_journal_root", func(t *testing.T) {
		nomsDir := t.TempDir()
		q := NewUnlimitedMemQuotaProvider()

		st, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, nomsDir, q, false, JournalParserLoggingWarningsCb)
		require.NoError(t, err)

		// Commit A (flushes backing manifest with A and journalAddr), then do a
		// root-only Commit(B, A) leaving backing manifest at A and journal at B.
		cA := chunks.NewChunk([]byte("rebase-preserve-root-A"))
		cB := chunks.NewChunk([]byte("rebase-preserve-root-B"))
		require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
		require.NoError(t, st.Put(ctx, cB, noopGetAddrs))
		ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)

		ok, err = st.Commit(ctx, cB.Hash(), cA.Hash())
		require.NoError(t, err)
		require.True(t, ok)

		// Confirm backing manifest legitimately still has A while journal has B.
		cj := st.chunkJournal()
		existsBacking, backingMC, err := cj.backing.ParseIfExists(ctx, &Stats{}, nil)
		require.NoError(t, err)
		require.True(t, existsBacking)
		require.Equal(t, cA.Hash(), backingMC.root)

		// Setting an already-empty appendix keeps specs unchanged; inject a rebase error
		// right after manifest.Update succeeds.
		errRebase := errors.New("injected table rebase failure")
		st.mu.Lock()
		st._testRebaseHook = func([]tableSpec) error { return errRebase }
		st.mu.Unlock()
		_, err = st.UpdateManifestWithAppendix(ctx, nil, ManifestAppendixOption_Set)
		require.ErrorIs(t, err, errRebase)

		// Clear hook and trigger recovery: must keep authoritative journal root B
		// rather than rolling back to stale backing root A.
		st.mu.Lock()
		st._testRebaseHook = nil
		st.mu.Unlock()
		require.NoError(t, st.Rebase(ctx))
		gotRoot, err := st.Root(ctx)
		require.NoError(t, err)
		require.Equal(t, cB.Hash(), gotRoot)

		crashDir := copyStoreSnapshotWithoutClose(t, nomsDir)
		qCrash := NewUnlimitedMemQuotaProvider()
		reopened, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, crashDir, qCrash, false, JournalParserLoggingWarningsCb)
		require.NoError(t, err)
		reopenedRoot, err := reopened.Root(ctx)
		require.NoError(t, err)
		require.Equal(t, cB.Hash(), reopenedRoot, "table-rebase recovery must not roll back journal root B to A")
		require.NoError(t, reopened.Close())
		require.Equal(t, uint64(0), qCrash.Usage())

		require.NoError(t, st.Close())
		require.Equal(t, uint64(0), q.Usage())
	})

	t.Run("swap_tables_without_novel_failure_defers_journal_retire_and_plain_republish", func(t *testing.T) {
		errWithoutNovel := errors.New("injected withoutNovel failure")

		t.Run("journaled", func(t *testing.T) {
			nomsDir := t.TempDir()
			q := NewUnlimitedMemQuotaProvider()

			st, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, nomsDir, q, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)

			cA := chunks.NewChunk([]byte("without-novel-journal-A"))
			require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
			ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)
			cj := st.chunkJournal()
			require.NotNil(t, cj)

			compactedBytes, compactedAddr, err := buildTable([][]byte{cA.Data()})
			require.NoError(t, err)
			pending, err := st.WriteTableFile(ctx, compactedAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(compactedBytes)), uint64(len(compactedBytes)), nil
			})
			require.NoError(t, err)

			// Spill a dead chunk into novel journal so swapTables enters withoutNovel().
			cDead := chunks.NewChunk([]byte("without-novel-journal-dead"))
			require.NoError(t, st.Put(ctx, cDead, noopGetAddrs))
			st.mu.Lock()
			ts, _, err := st.tables.append(ctx, st.fatalBehavior, st.memtable, st.refCheck, nil, st.hasCache, st.stats)
			require.NoError(t, err)
			st.tables = ts
			st.memtable = nil
			st._testWithoutNovelHook = func() error { return errWithoutNovel }
			st.mu.Unlock()

			err = st.swapTables(ctx, []tableSpec{{name: compactedAddr, chunkCount: 1}}, chunks.GCMode_Full, nil)
			require.ErrorIs(t, err, errWithoutNovel)
			require.NoError(t, pending.Close())

			// Writer retirement must be deferred while tables.novel still holds the
			// journal chunkSource, and pendingGCSwap must remain armed.
			st.mu.RLock()
			require.True(t, st.pendingGCSwap)
			require.NotNil(t, st.pendingJournalRetire)
			require.NotEmpty(t, st.tables.novel)
			st.mu.RUnlock()
			cj.manifestMu.Lock()
			require.NotNil(t, cj.retiringWr, "journal writer must stay open until withoutNovel succeeds")
			cj.manifestMu.Unlock()
			require.True(t, exists(t, filepath.Join(nomsDir, chunkJournalName)))

			// Clear failure and reconcile: novel drops first, then writer retires.
			st.mu.Lock()
			st._testWithoutNovelHook = nil
			st.mu.Unlock()
			require.NoError(t, st.Rebase(ctx))

			st.mu.RLock()
			require.False(t, st.pendingGCSwap)
			require.Nil(t, st.pendingJournalRetire)
			require.Empty(t, st.tables.novel)
			st.mu.RUnlock()
			require.False(t, exists(t, filepath.Join(nomsDir, chunkJournalName)))

			hasDead, err := st.Has(ctx, cDead.Hash())
			require.NoError(t, err)
			require.False(t, hasDead)

			cY := chunks.NewChunk([]byte("without-novel-journal-after-Y"))
			require.NoError(t, st.Put(ctx, cY, noopGetAddrs))
			ok, err = st.Commit(ctx, cY.Hash(), cA.Hash())
			require.NoError(t, err)
			require.True(t, ok)

			require.NoError(t, st.Close())
			assertProtectedEmpty(t, cj.persister)
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("plain", func(t *testing.T) {
			dir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()

			st, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, 64, q, false)
			require.NoError(t, err)
			ftp := st.persister.(*fsTablePersister)

			cA := chunks.NewChunk([]byte("without-novel-plain-A"))
			require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
			ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			compactedBytes, compactedAddr, err := buildTable([][]byte{cA.Data()})
			require.NoError(t, err)
			pending, err := st.WriteTableFile(ctx, compactedAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(compactedBytes)), uint64(len(compactedBytes)), nil
			})
			require.NoError(t, err)

			// Spill a dead chunk into a novel table file before swapTables.
			cDead := chunks.NewChunk([]byte("without-novel-plain-dead"))
			require.NoError(t, st.Put(ctx, cDead, noopGetAddrs))
			st.mu.Lock()
			ts, _, err := st.tables.append(ctx, st.fatalBehavior, st.memtable, st.refCheck, nil, st.hasCache, st.stats)
			require.NoError(t, err)
			st.tables = ts
			st.memtable = nil
			st._testWithoutNovelHook = func() error { return errWithoutNovel }
			st.mu.Unlock()

			err = st.swapTables(ctx, []tableSpec{{name: compactedAddr, chunkCount: 1}}, chunks.GCMode_Full, nil)
			require.ErrorIs(t, err, errWithoutNovel)
			require.NoError(t, pending.Close())

			st.mu.RLock()
			require.True(t, st.pendingGCSwap)
			st.mu.RUnlock()

			// Clear failure and commit a new chunk: recovery must drop the collected
			// novel table before publishing so cDead is never republished.
			st.mu.Lock()
			st._testWithoutNovelHook = nil
			st.mu.Unlock()
			cY := chunks.NewChunk([]byte("without-novel-plain-after-Y"))
			require.NoError(t, st.Put(ctx, cY, noopGetAddrs))
			ok, err = st.Commit(ctx, cY.Hash(), cA.Hash())
			require.NoError(t, err)
			require.True(t, ok)

			hasDead, err := st.Has(ctx, cDead.Hash())
			require.NoError(t, err)
			require.False(t, hasDead, "collected novel table must not be republished after withoutNovel recovery")

			require.NoError(t, st.PruneTableFiles(ctx))
			require.NoError(t, st.Close())
			assertProtectedEmpty(t, ftp)
			require.Equal(t, uint64(0), q.Usage())
		})
	})

	t.Run("windows_unreclaimed_orphan_journal_allows_put_commit_and_reopen", func(t *testing.T) {
		nomsDir := t.TempDir()
		q := NewUnlimitedMemQuotaProvider()

		st, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, nomsDir, q, false, JournalParserLoggingWarningsCb)
		require.NoError(t, err)

		// Write live chunk A and soon-to-be-collected chunk D to the journal.
		cA := chunks.NewChunk([]byte("win-orphan-live-A"))
		cDead := chunks.NewChunk([]byte("win-orphan-collected-D"))
		require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
		require.NoError(t, st.Put(ctx, cDead, noopGetAddrs))
		ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)

		// Capture the journal bytes (containing cDead) before GC retires it.
		orphanJournalBytes, err := os.ReadFile(filepath.Join(nomsDir, chunkJournalName))
		require.NoError(t, err)

		compactedBytes, compactedAddr, err := buildTable([][]byte{cA.Data()})
		require.NoError(t, err)
		pending, err := st.WriteTableFile(ctx, compactedAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
			return io.NopCloser(bytes.NewReader(compactedBytes)), uint64(len(compactedBytes)), nil
		})
		require.NoError(t, err)
		require.NoError(t, st.swapTables(ctx, []tableSpec{{name: compactedAddr, chunkCount: 1}}, chunks.GCMode_Full, nil))
		require.NoError(t, pending.Close())
		require.NoError(t, st.Close())
		require.Equal(t, uint64(0), q.Usage())

		// Restore the obsolete chunk_journal file onto disk while manifest omits journalAddr.
		require.NoError(t, os.WriteFile(filepath.Join(nomsDir, chunkJournalName), orphanJournalBytes, 0666))

		// Simulate Windows where destructive "prune" dir sync returns ErrDirSyncUnsupported.
		setTestSyncManifestDir(t, func(d, reason string) error {
			if d == nomsDir && reason == "prune" {
				return ErrDirSyncUnsupported
			}
			return nil
		})

		qWin1 := NewUnlimitedMemQuotaProvider()
		stWin, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, nomsDir, qWin1, false, JournalParserLoggingWarningsCb)
		require.NoError(t, err)
		hasDead, err := stWin.Has(ctx, cDead.Hash())
		require.NoError(t, err)
		require.False(t, hasDead, "unreclaimed orphan journal must not be replayed")

		// Put and Commit must persist via table files instead of failing with ErrDirSyncUnsupported.
		cX := chunks.NewChunk([]byte("win-orphan-new-X"))
		require.NoError(t, stWin.Put(ctx, cX, noopGetAddrs))
		ok, err = stWin.Commit(ctx, cX.Hash(), cA.Hash())
		require.NoError(t, err)
		require.True(t, ok)

		gotX, err := stWin.Get(ctx, cX.Hash())
		require.NoError(t, err)
		require.Equal(t, cX.Data(), gotX.Data())
		hasDead, err = stWin.Has(ctx, cDead.Hash())
		require.NoError(t, err)
		require.False(t, hasDead)
		require.NoError(t, stWin.Close())
		require.Equal(t, uint64(0), qWin1.Usage())

		// Reopen under the same Windows condition: X and A are readable, D stays absent,
		// and further writes continue to succeed.
		qWin2 := NewUnlimitedMemQuotaProvider()
		reopened, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, nomsDir, qWin2, false, JournalParserLoggingWarningsCb)
		require.NoError(t, err)
		gotRoot, err := reopened.Root(ctx)
		require.NoError(t, err)
		require.Equal(t, cX.Hash(), gotRoot)
		gotA, err := reopened.Get(ctx, cA.Hash())
		require.NoError(t, err)
		require.Equal(t, cA.Data(), gotA.Data())
		gotX, err = reopened.Get(ctx, cX.Hash())
		require.NoError(t, err)
		require.Equal(t, cX.Data(), gotX.Data())
		hasDead, err = reopened.Has(ctx, cDead.Hash())
		require.NoError(t, err)
		require.False(t, hasDead, "collected chunk from orphan journal must stay absent after reopen")

		cY := chunks.NewChunk([]byte("win-orphan-new-Y"))
		require.NoError(t, reopened.Put(ctx, cY, noopGetAddrs))
		ok, err = reopened.Commit(ctx, cY.Hash(), cX.Hash())
		require.NoError(t, err)
		require.True(t, ok)
		require.NoError(t, reopened.Close())
		require.Equal(t, uint64(0), qWin2.Usage())
	})

	t.Run("stale_commit_same_lock_hash_does_not_acknowledge_unsynced_journal_chunk", func(t *testing.T) {
		nomsDir := t.TempDir()
		q := NewUnlimitedMemQuotaProvider()

		st, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, nomsDir, q, false, JournalParserLoggingWarningsCb)
		require.NoError(t, err)

		cA := chunks.NewChunk([]byte("same-lock-A"))
		cB := chunks.NewChunk([]byte("same-lock-B"))
		require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
		require.NoError(t, st.Put(ctx, cB, noopGetAddrs))
		ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)

		// Advance the manifest root to B via OverwriteStoreManifest with identical
		// spec names, leaving st.upstream at A.
		st.mu.RLock()
		specsMap := make(map[hash.Hash]uint32, len(st.upstream.specs))
		for _, s := range st.upstream.specs {
			specsMap[s.name] = s.chunkCount
		}
		st.mu.RUnlock()
		require.NoError(t, OverwriteStoreManifest(ctx, st, cB.Hash(), specsMap, nil))

		// Put X and call Commit(B, A): proposed lock equals current manifest lock
		// (same root B and same table names), but lastLock is stale! Commit must
		// return false instead of acknowledging X without syncing it.
		cX := chunks.NewChunk([]byte("same-lock-buffered-X"))
		require.NoError(t, st.Put(ctx, cX, noopGetAddrs))
		ok, err = st.Commit(ctx, cB.Hash(), cA.Hash())
		require.NoError(t, err)
		require.False(t, ok, "stale Commit(B, A) must not report success when lock was stale")

		cj := st.chunkJournal()
		require.True(t, cj.hasUnsyncedData(), "buffered chunk X must still be tracked for sync")

		// Follow-up Commit(B, B) must flush and sync X durably before returning true.
		ok, err = st.Commit(ctx, cB.Hash(), cB.Hash())
		require.NoError(t, err)
		require.True(t, ok)
		require.False(t, cj.hasUnsyncedData())

		crashDir := copyStoreSnapshotWithoutClose(t, nomsDir)
		qCrash := NewUnlimitedMemQuotaProvider()
		reopened, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, crashDir, qCrash, false, JournalParserLoggingWarningsCb)
		require.NoError(t, err)
		gotX, err := reopened.Get(ctx, cX.Hash())
		require.NoError(t, err)
		require.Equal(t, cX.Data(), gotX.Data())
		require.NoError(t, reopened.Close())
		require.Equal(t, uint64(0), qCrash.Usage())

		require.NoError(t, st.Close())
		require.Equal(t, uint64(0), q.Usage())
	})

	t.Run("empty_journal_root_table_addition_does_not_retry_forever", func(t *testing.T) {
		nomsDir := t.TempDir()
		q := NewUnlimitedMemQuotaProvider()

		st, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, nomsDir, q, false, JournalParserLoggingWarningsCb)
		require.NoError(t, err)

		// Publish journal with empty root.
		c0 := chunks.NewChunk([]byte("empty-root-loop-c0"))
		require.NoError(t, st.Put(ctx, c0, noopGetAddrs))
		ok, err := st.Commit(ctx, hash.Hash{}, hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)

		// Add table T1 so backing manifest has [journal, T1] order.
		t1Bytes, t1Addr, err := buildTable([][]byte{[]byte("empty-root-loop-t1")})
		require.NoError(t, err)
		p1, err := st.WriteTableFile(ctx, t1Addr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
			return io.NopCloser(bytes.NewReader(t1Bytes)), uint64(len(t1Bytes)), nil
		})
		require.NoError(t, err)
		require.NoError(t, st.AddTableFilesToManifest(ctx, map[string]int{t1Addr.String(): 1}, noopGetAddrs))
		require.NoError(t, p1.Close())

		// Put + Commit(zero, zero) re-sorts specs to [T1, journal], changing the
		// order-dependent lock hash in j.contents while keeping root empty.
		c1 := chunks.NewChunk([]byte("empty-root-loop-c1"))
		require.NoError(t, st.Put(ctx, c1, noopGetAddrs))
		ok, err = st.Commit(ctx, hash.Hash{}, hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)

		// Adding table T2 must read j.contents' lock and succeed immediately
		// rather than spinning forever against stale backing manifest lock.
		t2Bytes, t2Addr, err := buildTable([][]byte{[]byte("empty-root-loop-t2")})
		require.NoError(t, err)
		p2, err := st.WriteTableFile(ctx, t2Addr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
			return io.NopCloser(bytes.NewReader(t2Bytes)), uint64(len(t2Bytes)), nil
		})
		require.NoError(t, err)
		done := make(chan error, 1)
		go func() {
			done <- st.AddTableFilesToManifest(ctx, map[string]int{t2Addr.String(): 1}, noopGetAddrs)
		}()
		select {
		case err = <-done:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("AddTableFilesToManifest hung retrying against empty-root journal lock")
		}
		require.NoError(t, p2.Close())

		require.NoError(t, st.Close())
		require.Equal(t, uint64(0), q.Usage())
	})

	t.Run("legacy_zero_chunk_journal_recovers_acknowledged_root_on_open", func(t *testing.T) {
		nomsDir := t.TempDir()
		q := NewUnlimitedMemQuotaProvider()

		st, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, nomsDir, q, false, JournalParserLoggingWarningsCb)
		require.NoError(t, err)

		cA := chunks.NewChunk([]byte("legacy-zero-journal-A"))
		cB := chunks.NewChunk([]byte("legacy-zero-journal-B"))
		require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
		require.NoError(t, st.Put(ctx, cB, noopGetAddrs))
		ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)

		compactedBytes, compactedAddr, err := buildTable([][]byte{cA.Data(), cB.Data()})
		require.NoError(t, err)
		pending, err := st.WriteTableFile(ctx, compactedAddr.String(), 0, 2, nil, func() (io.ReadCloser, uint64, error) {
			return io.NopCloser(bytes.NewReader(compactedBytes)), uint64(len(compactedBytes)), nil
		})
		require.NoError(t, err)
		require.NoError(t, st.swapTables(ctx, []tableSpec{{name: compactedAddr, chunkCount: 2}}, chunks.GCMode_Full, nil))
		require.NoError(t, pending.Close())
		require.NoError(t, st.Close())
		require.Equal(t, uint64(0), q.Usage())

		// Construct a zero-chunk journal file without journalAddr in the backing
		// manifest whose last synced root is B (both A and B live in the compacted
		// table). Under the greenfield policy, zero-chunk journals cannot resurrect
		// collected chunks and bootstrap normally to preserve root B.
		jPath := filepath.Join(nomsDir, chunkJournalName)
		wr, err := createJournalWriter(ctx, jPath)
		require.NoError(t, err)
		_, err = wr.bootstrapJournal(ctx, true, nil, nil)
		require.NoError(t, err)
		require.NoError(t, wr.commitRootHash(ctx, dherrors.FatalBehaviorError, cA.Hash()))
		require.NoError(t, wr.commitRootHash(ctx, dherrors.FatalBehaviorError, cB.Hash()))
		require.NoError(t, wr.Close())

		// Reopen must preserve and true-up the 0-chunk journal root B rather
		// than deleting the 0-chunk journal as an orphan.
		qReopen := NewUnlimitedMemQuotaProvider()
		reopened, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, nomsDir, qReopen, false, JournalParserLoggingWarningsCb)
		require.NoError(t, err)
		gotRoot, err := reopened.Root(ctx)
		require.NoError(t, err)
		require.Equal(t, cB.Hash(), gotRoot, "0-chunk journal root B must be preserved on reopen")
		gotB, err := reopened.Get(ctx, cB.Hash())
		require.NoError(t, err)
		require.Equal(t, cB.Data(), gotB.Data())
		require.NoError(t, reopened.Close())
		require.Equal(t, uint64(0), qReopen.Usage())
	})

	t.Run("max_tables_2_with_appendix_tables_does_not_panic_conjoin", func(t *testing.T) {
		dir := makeInitializedLocalDir(t)
		q := NewUnlimitedMemQuotaProvider()

		st, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, 2, q, false)
		require.NoError(t, err)

		// Install 3 appendix tables so ts.Size() > maxTables(2) while 0 non-appendix
		// tables are eligible for conjoin.
		appendixUpdates := make(map[hash.Hash]uint32, 3)
		for i := 0; i < 3; i++ {
			tb, addr, err := buildTable([][]byte{[]byte(fmt.Sprintf("appendix-only-%d", i))})
			require.NoError(t, err)
			p, err := st.WriteTableFile(ctx, addr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(tb)), uint64(len(tb)), nil
			})
			require.NoError(t, err)
			appendixUpdates[addr] = 1
			require.NoError(t, p.Close())
		}
		_, err = st.UpdateManifestWithAppendix(ctx, appendixUpdates, ManifestAppendixOption_Set)
		require.NoError(t, err)

		// First commit with 0 eligible regular tables must not panic.
		c1 := chunks.NewChunk([]byte("appendix-max2-c1"))
		require.NoError(t, st.Put(ctx, c1, noopGetAddrs))
		ok, err := st.Commit(ctx, c1.Hash(), hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)

		// Second commit with 1 eligible regular table must also not panic.
		c2 := chunks.NewChunk([]byte("appendix-max2-c2"))
		require.NoError(t, st.Put(ctx, c2, noopGetAddrs))
		ok, err = st.Commit(ctx, c2.Hash(), c1.Hash())
		require.NoError(t, err)
		require.True(t, ok)

		// Third commit now has 2 eligible regular tables and can conjoin cleanly.
		c3 := chunks.NewChunk([]byte("appendix-max2-c3"))
		require.NoError(t, st.Put(ctx, c3, noopGetAddrs))
		ok, err = st.Commit(ctx, c3.Hash(), c2.Hash())
		require.NoError(t, err)
		require.True(t, ok)

		require.NoError(t, st.Close())
		require.Equal(t, uint64(0), q.Usage())
	})

	t.Run("plain_store_conflict_retry_purges_hasCache_on_gcgen_change", func(t *testing.T) {
		dir := makeInitializedLocalDir(t)
		q1 := NewUnlimitedMemQuotaProvider()
		q2 := NewUnlimitedMemQuotaProvider()

		st1, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, 64, q1, false)
		require.NoError(t, err)
		st2, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, 64, q2, false)
		require.NoError(t, err)

		// st1 commits B, then commits A referencing B so st1.hasCache contains B.
		cB := chunks.NewChunk([]byte("gcgen-conflict-collected-B"))
		require.NoError(t, st1.Put(ctx, cB, noopGetAddrs))
		ok, err := st1.Commit(ctx, cB.Hash(), hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)

		cA := chunks.NewChunk([]byte("gcgen-conflict-live-A"))
		require.NoError(t, st1.Put(ctx, cA, func(chunks.Chunk) chunks.InsertAddrsCb {
			return func(ctx context.Context, addrs hash.HashSet, _ chunks.PendingRefExists) error {
				addrs.Insert(cB.Hash())
				return nil
			}
		}))
		ok, err = st1.Commit(ctx, cA.Hash(), cB.Hash())
		require.NoError(t, err)
		require.True(t, ok)
		require.True(t, st1.hasCache.Contains(cB.Hash()), "st1.hasCache must hold B before GC")

		// st2 rebases, compacts ONLY A into a new table, and runs GC swap (bumping
		// gcGen while keeping root A and collecting B).
		require.NoError(t, st2.Rebase(ctx))
		compactedBytes, compactedAddr, err := buildTable([][]byte{cA.Data()})
		require.NoError(t, err)
		pending, err := st2.WriteTableFile(ctx, compactedAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
			return io.NopCloser(bytes.NewReader(compactedBytes)), uint64(len(compactedBytes)), nil
		})
		require.NoError(t, err)
		require.NoError(t, st2.swapTables(ctx, []tableSpec{{name: compactedAddr, chunkCount: 1}}, chunks.GCMode_Full, nil))
		require.NoError(t, pending.Close())

		// st1 still sees root A with stale gcGen and B in hasCache. Commit(B, A)
		// hits optimistic conflict, adopts the new gcGen, must purge hasCache, and
		// must reject B as a dangling reference instead of publishing collected root B.
		ok, err = st1.Commit(ctx, cB.Hash(), cA.Hash())
		require.Error(t, err, "Commit(B, A) after another handle's GC must fail dangling check")
		require.False(t, ok)
		require.False(t, st1.hasCache.Contains(cB.Hash()))

		gotRoot, err := st2.Root(ctx)
		require.NoError(t, err)
		require.Equal(t, cA.Hash(), gotRoot)

		require.NoError(t, st1.Close())
		require.NoError(t, st2.Close())
		require.Equal(t, uint64(0), q1.Usage())
		require.Equal(t, uint64(0), q2.Usage())
	})

	t.Run("journal_writer_close_closes_descriptors_on_flush_error", func(t *testing.T) {
		dir := t.TempDir()
		jPath := filepath.Join(dir, chunkJournalName)
		wr, err := createJournalWriter(ctx, jPath)
		require.NoError(t, err)
		_, err = wr.bootstrapJournal(ctx, true, nil, nil)
		require.NoError(t, err)
		require.NotNil(t, wr.index)

		c := chunks.NewChunk([]byte("close-flush-err-chunk"))
		require.NoError(t, wr.writeCompressedChunk(ctx, dherrors.FatalBehaviorError, ChunkToCompressedChunk(c)))
		// Mark the buffered write as committed so Close() attempts wr.flush against
		// the read-only descriptor below rather than discarding an uncommitted spill.
		wr.lock.Lock()
		wr.committedOff = wr.offset()
		clear(wr.ranges.uncommitted)
		wr.uncommittedOrder = nil
		wr.lock.Unlock()

		// Swap wr.journal.f for a read-only descriptor so wr.flush fails with EBADF,
		// verifying Close() still closes both journal and index fds and preserves the flush error.
		origF := wr.journal.f
		roF, err := os.Open(jPath)
		require.NoError(t, err)
		require.NoError(t, origF.Close())
		wr.journal.f = roF

		idxF := wr.index
		err = wr.Close()
		require.Error(t, err, "Close must preserve flush error")
		require.Nil(t, wr.journal, "Close must still close journal fd on flush error")
		require.Nil(t, wr.index, "Close must still close index fd on flush error")
		// Confirm both underlying OS file descriptors are actually closed.
		_, rerr := roF.Stat()
		require.ErrorIs(t, rerr, os.ErrClosed)
		_, ierr := idxF.Stat()
		require.ErrorIs(t, ierr, os.ErrClosed)
	})

	t.Run("unreferenced_chunk_journal_orphan_and_zero_chunk_empty_root", func(t *testing.T) {
		t.Run("gc_retired_chunk_journal_is_deleted_without_replaying_or_rolling_back", func(t *testing.T) {
			nomsDir := t.TempDir()
			q := NewUnlimitedMemQuotaProvider()

			st, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, nomsDir, q, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)

			cA := chunks.NewChunk([]byte("gc-postchunk-A"))
			cB := chunks.NewChunk([]byte("gc-postchunk-B"))
			require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
			require.NoError(t, st.Put(ctx, cB, noopGetAddrs))
			ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			compactedBytes, compactedAddr, err := buildTable([][]byte{cA.Data(), cB.Data()})
			require.NoError(t, err)
			pending, err := st.WriteTableFile(ctx, compactedAddr.String(), 0, 2, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(compactedBytes)), uint64(len(compactedBytes)), nil
			})
			require.NoError(t, err)
			require.NoError(t, st.swapTables(ctx, []tableSpec{{name: compactedAddr, chunkCount: 2}}, chunks.GCMode_Full, nil))
			require.NoError(t, pending.Close())
			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())

			// Simulate a leftover chunk-bearing orphan journal while backing manifest
			// omits journalAddr. Must delete on POSIX without replaying dead chunks
			// or changing backing root A.
			cDead := chunks.NewChunk([]byte("gc-postchunk-dead-D"))
			jPath := filepath.Join(nomsDir, chunkJournalName)
			wr, err := createJournalWriter(ctx, jPath)
			require.NoError(t, err)
			_, err = wr.bootstrapJournal(ctx, true, nil, nil)
			require.NoError(t, err)
			require.NoError(t, wr.commitRootHash(ctx, dherrors.FatalBehaviorError, cA.Hash()))
			require.NoError(t, wr.commitRootHash(ctx, dherrors.FatalBehaviorError, cB.Hash()))
			require.NoError(t, wr.writeCompressedChunk(ctx, dherrors.FatalBehaviorError, ChunkToCompressedChunk(cDead)))
			require.NoError(t, wr.commitRootHash(ctx, dherrors.FatalBehaviorError, cA.Hash()))
			require.NoError(t, wr.Close())

			qReopen := NewUnlimitedMemQuotaProvider()
			reopened, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, nomsDir, qReopen, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)
			gotRoot, err := reopened.Root(ctx)
			require.NoError(t, err)
			require.Equal(t, cA.Hash(), gotRoot, "chunk-bearing orphan journal must not roll back A")
			hasDead, err := reopened.Has(ctx, cDead.Hash())
			require.NoError(t, err)
			require.False(t, hasDead)
			require.False(t, exists(t, jPath))
			require.NoError(t, reopened.Close())
			require.Equal(t, uint64(0), qReopen.Usage())
		})

		t.Run("zero_chunk_journal_explicit_empty_root_does_not_roll_back", func(t *testing.T) {
			nomsDir := t.TempDir()
			q := NewUnlimitedMemQuotaProvider()

			st, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, nomsDir, q, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)

			cA := chunks.NewChunk([]byte("legacy-empty-root-A"))
			require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
			ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			compactedBytes, compactedAddr, err := buildTable([][]byte{cA.Data()})
			require.NoError(t, err)
			pending, err := st.WriteTableFile(ctx, compactedAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(compactedBytes)), uint64(len(compactedBytes)), nil
			})
			require.NoError(t, err)
			require.NoError(t, st.swapTables(ctx, []tableSpec{{name: compactedAddr, chunkCount: 1}}, chunks.GCMode_Full, nil))
			require.NoError(t, pending.Close())
			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())

			// Construct 0-chunk journal whose final synced root is empty hash.Hash{}.
			jPath := filepath.Join(nomsDir, chunkJournalName)
			wr, err := createJournalWriter(ctx, jPath)
			require.NoError(t, err)
			_, err = wr.bootstrapJournal(ctx, true, nil, nil)
			require.NoError(t, err)
			require.NoError(t, wr.commitRootHash(ctx, dherrors.FatalBehaviorError, cA.Hash()))
			require.NoError(t, wr.commitRootHash(ctx, dherrors.FatalBehaviorError, hash.Hash{}))
			require.NoError(t, wr.Close())

			qReopen := NewUnlimitedMemQuotaProvider()
			reopened, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, nomsDir, qReopen, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)
			gotRoot, err := reopened.Root(ctx)
			require.NoError(t, err)
			require.Equal(t, hash.Hash{}, gotRoot, "explicit empty root record in 0-chunk journal must not roll back to A")
			require.NoError(t, reopened.Close())
			require.Equal(t, uint64(0), qReopen.Usage())
		})
	})

	t.Run("plain_store_commit_retry_rejects_parent_whose_child_was_collected", func(t *testing.T) {
		dir := makeInitializedLocalDir(t)
		q1 := NewUnlimitedMemQuotaProvider()
		q2 := NewUnlimitedMemQuotaProvider()

		st1, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, 64, q1, false)
		require.NoError(t, err)
		st2, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, 64, q2, false)
		require.NoError(t, err)

		// st1 commits B, then commits A (leaving B unreferenced in old tables).
		cB := chunks.NewChunk([]byte("child-collected-B"))
		require.NoError(t, st1.Put(ctx, cB, noopGetAddrs))
		ok, err := st1.Commit(ctx, cB.Hash(), hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)

		cA := chunks.NewChunk([]byte("child-collected-root-A"))
		require.NoError(t, st1.Put(ctx, cA, noopGetAddrs))
		ok, err = st1.Commit(ctx, cA.Hash(), cB.Hash())
		require.NoError(t, err)
		require.True(t, ok)

		// st2 rebases and runs GC keeping only A (collecting B and bumping gcGen).
		require.NoError(t, st2.Rebase(ctx))
		compactedBytes, compactedAddr, err := buildTable([][]byte{cA.Data()})
		require.NoError(t, err)
		pending, err := st2.WriteTableFile(ctx, compactedAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
			return io.NopCloser(bytes.NewReader(compactedBytes)), uint64(len(compactedBytes)), nil
		})
		require.NoError(t, err)
		require.NoError(t, st2.swapTables(ctx, []tableSpec{{name: compactedAddr, chunkCount: 1}}, chunks.GCMode_Full, nil))
		require.NoError(t, pending.Close())

		// st1 (stale gcGen, holding B in hasCache and old tables) puts parent C
		// referencing B using Dolt's production node-writer callback (which skips
		// inserting B when exists(B) hits hasCache!) and commits (C, A): attempt 1
		// spills C into a novel table and hits GC-gen conflict, which must drop
		// the expired novel table, purge hasCache, and fail with ErrGCGenerationExpired.
		require.True(t, st1.hasCache.Contains(cB.Hash()), "B must be cached in st1.hasCache")
		cParent := chunks.NewChunk([]byte("child-collected-parent-C"))
		require.NoError(t, st1.Put(ctx, cParent, func(chunks.Chunk) chunks.InsertAddrsCb {
			return func(ctx context.Context, addrs hash.HashSet, exists chunks.PendingRefExists) error {
				if exists != nil && exists(cB.Hash()) {
					return nil
				}
				addrs.Insert(cB.Hash())
				return nil
			}
		}))
		ok, err = st1.Commit(ctx, cParent.Hash(), cA.Hash())
		require.ErrorIs(t, err, chunks.ErrGCGenerationExpired, "spilled novel commit crossing GC generation must fail with ErrGCGenerationExpired")
		require.False(t, ok)

		// Expired novel table containing C must be dropped and hasCache purged so
		// neither C nor B can be published by a subsequent commit.
		hasParent, err := st1.Has(ctx, cParent.Hash())
		require.NoError(t, err)
		require.False(t, hasParent)
		require.False(t, st1.hasCache.Contains(cB.Hash()))
		ok, err = st1.Commit(ctx, cParent.Hash(), cA.Hash())
		require.ErrorIs(t, err, ErrDanglingRef)
		require.False(t, ok)
		gotRoot, err := st2.Root(ctx)
		require.NoError(t, err)
		require.Equal(t, cA.Hash(), gotRoot)

		require.NoError(t, st1.Close())
		require.NoError(t, st2.Close())
		require.Equal(t, uint64(0), q1.Usage())
		require.Equal(t, uint64(0), q2.Usage())
	})

	t.Run("conjoin_paths_purge_hasCache_when_superseded_by_gc", func(t *testing.T) {
		for _, mode := range []string{"finalizeConjoin", "ConjoinTableFiles"} {
			t.Run(mode, func(t *testing.T) {
				dir := makeInitializedLocalDir(t)
				q1 := NewUnlimitedMemQuotaProvider()
				q2 := NewUnlimitedMemQuotaProvider()

				maxTables := 64
				if mode == "finalizeConjoin" {
					maxTables = 2
				}
				st1, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, maxTables, q1, false)
				require.NoError(t, err)
				st2, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, 64, q2, false)
				require.NoError(t, err)
				ftp1 := st1.persister.(*fsTablePersister)

				// Commit B, then commit A referencing B so st1.hasCache contains B and store has 2 tables.
				cB := chunks.NewChunk([]byte("conjoin-gcgen-B-" + mode))
				require.NoError(t, st1.Put(ctx, cB, noopGetAddrs))
				ok, err := st1.Commit(ctx, cB.Hash(), hash.Hash{})
				require.NoError(t, err)
				require.True(t, ok)

				cA := chunks.NewChunk([]byte("conjoin-gcgen-A-" + mode))
				require.NoError(t, st1.Put(ctx, cA, func(chunks.Chunk) chunks.InsertAddrsCb {
					return func(ctx context.Context, addrs hash.HashSet, _ chunks.PendingRefExists) error {
						addrs.Insert(cB.Hash())
						return nil
					}
				}))
				ok, err = st1.Commit(ctx, cA.Hash(), cB.Hash())
				require.NoError(t, err)
				require.True(t, ok)
				require.True(t, st1.hasCache.Contains(cB.Hash()))

				require.NoError(t, st2.Rebase(ctx))
				compactedBytes, compactedAddr, err := buildTable([][]byte{cA.Data()})
				require.NoError(t, err)
				pending, err := st2.WriteTableFile(ctx, compactedAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
					return io.NopCloser(bytes.NewReader(compactedBytes)), uint64(len(compactedBytes)), nil
				})
				require.NoError(t, err)

				if mode == "finalizeConjoin" {
					entered := make(chan struct{})
					release := make(chan struct{})
					var once sync.Once
					ftp1._testFtpConjoinWriteHook = func(string) {
						once.Do(func() {
							close(entered)
							<-release
						})
					}
					// Put a 3rd table chunk (referencing A, keeping root A) to trigger background conjoin.
					c3 := chunks.NewChunk([]byte("conjoin-gcgen-trigger-3"))
					require.NoError(t, st1.Put(ctx, c3, noopGetAddrs))
					ok, err = st1.Commit(ctx, cA.Hash(), cA.Hash())
					require.NoError(t, err)
					require.True(t, ok)

					select {
					case <-entered:
					case <-time.After(10 * time.Second):
						t.Fatal("timed out waiting for background conjoin")
					}

					// While st1's conjoin is in flight, st2 runs GC keeping only A and collecting B!
					require.NoError(t, st2.Rebase(ctx))
					require.NoError(t, st2.swapTables(ctx, []tableSpec{{name: compactedAddr, chunkCount: 1}}, chunks.GCMode_Full, nil))
					require.NoError(t, pending.Close())

					close(release)
					// Wait for finalizeConjoin to finish adopting st2's newer gcGen.
					require.Eventually(t, func() bool {
						st1.mu.RLock()
						defer st1.mu.RUnlock()
						return st1.conjoinOp == nil
					}, 10*time.Second, 10*time.Millisecond)
				} else {
					st1.mu.RLock()
					var ids []hash.Hash
					for _, s := range st1.upstream.specs {
						ids = append(ids, s.name)
					}
					st1.mu.RUnlock()
					var once sync.Once
					var gcErr error
					ftp1._testFtpConjoinWriteHook = func(string) {
						once.Do(func() {
							gcErr = st2.swapTables(ctx, []tableSpec{{name: compactedAddr, chunkCount: 1}}, chunks.GCMode_Full, nil)
						})
					}
					_, cerr := st1.ConjoinTableFiles(ctx, ids)
					require.NoError(t, gcErr)
					require.NoError(t, pending.Close())
					require.Error(t, cerr, "superseded explicit conjoin must return error")
				}

				require.False(t, st1.hasCache.Contains(cB.Hash()), "superseded %s adopting new gcGen must purge hasCache", mode)
				ok, err = st1.Commit(ctx, cB.Hash(), cA.Hash())
				require.ErrorIs(t, err, ErrDanglingRef, "Commit(B, A) after superseded %s must reject collected B", mode)
				require.False(t, ok)

				require.NoError(t, st1.Close())
				require.NoError(t, st2.Close())
				require.Equal(t, uint64(0), q1.Usage())
				require.Equal(t, uint64(0), q2.Usage())
			})
		}
	})

	t.Run("explicit_appendix_only_conjoin_does_not_corrupt_journaled_store", func(t *testing.T) {
		nomsDir := t.TempDir()
		q := NewUnlimitedMemQuotaProvider()

		st, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, nomsDir, q, false, JournalParserLoggingWarningsCb)
		require.NoError(t, err)

		cA := chunks.NewChunk([]byte("appendix-explicit-root-A"))
		require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
		ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)

		// Install two appendix tables.
		appChunk1 := chunks.NewChunk([]byte("appendix-explicit-1"))
		appChunk2 := chunks.NewChunk([]byte("appendix-explicit-2"))
		appBytes1, appAddr1, err := buildTable([][]byte{appChunk1.Data()})
		require.NoError(t, err)
		appBytes2, appAddr2, err := buildTable([][]byte{appChunk2.Data()})
		require.NoError(t, err)
		p1, err := st.WriteTableFile(ctx, appAddr1.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
			return io.NopCloser(bytes.NewReader(appBytes1)), uint64(len(appBytes1)), nil
		})
		require.NoError(t, err)
		p2, err := st.WriteTableFile(ctx, appAddr2.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
			return io.NopCloser(bytes.NewReader(appBytes2)), uint64(len(appBytes2)), nil
		})
		require.NoError(t, err)
		_, err = st.UpdateManifestWithAppendix(ctx, map[hash.Hash]uint32{appAddr1: 1, appAddr2: 1}, ManifestAppendixOption_Set)
		require.NoError(t, err)
		require.NoError(t, p1.Close())
		require.NoError(t, p2.Close())

		// Explicit ConjoinTableFiles targeting only appendix tables must fail cleanly
		// before publication rather than writing a zero-hash table spec.
		_, err = st.ConjoinTableFiles(ctx, []hash.Hash{appAddr1, appAddr2})
		require.Error(t, err)
		require.Contains(t, err.Error(), "no table files to conjoin")

		require.NoError(t, st.Close())
		require.Equal(t, uint64(0), q.Usage())

		// Reopen must succeed with root A and both appendix chunks intact.
		qReopen := NewUnlimitedMemQuotaProvider()
		reopened, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, nomsDir, qReopen, false, JournalParserLoggingWarningsCb)
		require.NoError(t, err)
		gotRoot, err := reopened.Root(ctx)
		require.NoError(t, err)
		require.Equal(t, cA.Hash(), gotRoot)
		gotA, err := reopened.Get(ctx, cA.Hash())
		require.NoError(t, err)
		require.Equal(t, cA.Data(), gotA.Data())
		gotApp1, err := reopened.Get(ctx, appChunk1.Hash())
		require.NoError(t, err)
		require.Equal(t, appChunk1.Data(), gotApp1.Data())
		require.NoError(t, reopened.Close())
		require.Equal(t, uint64(0), qReopen.Usage())
	})

	t.Run("windows_orphan_commit_back_to_prior_root_and_readonly_open", func(t *testing.T) {
		nomsDir := t.TempDir()
		q := NewUnlimitedMemQuotaProvider()

		st, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, nomsDir, q, false, JournalParserLoggingWarningsCb)
		require.NoError(t, err)

		cA := chunks.NewChunk([]byte("win-prior-root-A"))
		cB := chunks.NewChunk([]byte("win-prior-root-B"))
		require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
		require.NoError(t, st.Put(ctx, cB, noopGetAddrs))
		ok, err := st.Commit(ctx, cB.Hash(), hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)

		// Compact both A and B into a single durable table at root B (no journalAddr).
		compactedBytes, compactedAddr, err := buildTable([][]byte{cA.Data(), cB.Data()})
		require.NoError(t, err)
		pending, err := st.WriteTableFile(ctx, compactedAddr.String(), 0, 2, nil, func() (io.ReadCloser, uint64, error) {
			return io.NopCloser(bytes.NewReader(compactedBytes)), uint64(len(compactedBytes)), nil
		})
		require.NoError(t, err)
		require.NoError(t, st.swapTables(ctx, []tableSpec{{name: compactedAddr, chunkCount: 2}}, chunks.GCMode_Full, nil))
		require.NoError(t, pending.Close())
		require.NoError(t, st.Close())
		require.Equal(t, uint64(0), q.Usage())

		// Plant a chunk-bearing orphan whose root history includes A and ends at B.
		cDead := chunks.NewChunk([]byte("win-prior-root-dead-D"))
		jPath := filepath.Join(nomsDir, chunkJournalName)
		wr, err := createJournalWriter(ctx, jPath)
		require.NoError(t, err)
		_, err = wr.bootstrapJournal(ctx, true, nil, nil)
		require.NoError(t, err)
		require.NoError(t, wr.commitRootHash(ctx, dherrors.FatalBehaviorError, cA.Hash()))
		require.NoError(t, wr.commitRootHash(ctx, dherrors.FatalBehaviorError, cB.Hash()))
		require.NoError(t, wr.writeCompressedChunk(ctx, dherrors.FatalBehaviorError, ChunkToCompressedChunk(cDead)))
		require.NoError(t, wr.commitRootHash(ctx, dherrors.FatalBehaviorError, cB.Hash()))
		require.NoError(t, wr.Close())

		// Simulate Windows (ErrDirSyncUnsupported on "prune"): open leaves the
		// orphan untouched, then commits back to A (a root that appeared in the
		// orphan!). Reopen in both writable and read-only mode must see A cleanly
		// without failing or resurrecting B or D.
		setTestSyncManifestDir(t, func(d, reason string) error {
			if d == nomsDir && reason == "prune" {
				return ErrDirSyncUnsupported
			}
			return nil
		})

		q1 := NewUnlimitedMemQuotaProvider()
		st1, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, nomsDir, q1, false, JournalParserLoggingWarningsCb)
		require.NoError(t, err)
		gotRoot, err := st1.Root(ctx)
		require.NoError(t, err)
		require.Equal(t, cB.Hash(), gotRoot)
		ok, err = st1.Commit(ctx, cA.Hash(), cB.Hash())
		require.NoError(t, err)
		require.True(t, ok)
		require.NoError(t, st1.Close())
		require.Equal(t, uint64(0), q1.Usage())

		// Reopen writable on Windows: must succeed at root A (not fail or revert to B).
		q2 := NewUnlimitedMemQuotaProvider()
		st2, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, nomsDir, q2, false, JournalParserLoggingWarningsCb)
		require.NoError(t, err)
		gotRoot, err = st2.Root(ctx)
		require.NoError(t, err)
		require.Equal(t, cA.Hash(), gotRoot)
		hasDead, err := st2.Has(ctx, cDead.Hash())
		require.NoError(t, err)
		require.False(t, hasDead)

		// While st2 holds LOCK, a read-only open must also see root A and not dead D.
		qRO := NewUnlimitedMemQuotaProvider()
		stRO, err := NewLocalJournalingStore(ctx, constants.FormatDoltString, nomsDir, qRO, false, JournalParserLoggingWarningsCb)
		require.NoError(t, err)
		require.Equal(t, chunks.ExclusiveAccessMode(chunks.ExclusiveAccessMode_ReadOnly), stRO.AccessMode())
		roRoot, err := stRO.Root(ctx)
		require.NoError(t, err)
		require.Equal(t, cA.Hash(), roRoot)
		roHasDead, err := stRO.Has(ctx, cDead.Hash())
		require.NoError(t, err)
		require.False(t, roHasDead)

		require.NoError(t, stRO.Close())
		require.NoError(t, st2.Close())
		require.Equal(t, uint64(0), qRO.Usage())
		require.Equal(t, uint64(0), q2.Usage())
	})

	t.Run("broken_spill_followed_by_child_commit_does_not_cache_discarded_parent", func(t *testing.T) {
		dir := makeInitializedLocalDir(t)
		q1 := NewUnlimitedMemQuotaProvider()
		q2 := NewUnlimitedMemQuotaProvider()

		st1, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, 64, q1, false)
		require.NoError(t, err)
		st2, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, 64, q2, false)
		require.NoError(t, err)

		cB := chunks.NewChunk([]byte("spill-cache-B"))
		require.NoError(t, st1.Put(ctx, cB, noopGetAddrs))
		ok, err := st1.Commit(ctx, cB.Hash(), hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)

		cA := chunks.NewChunk([]byte("spill-cache-A"))
		require.NoError(t, st1.Put(ctx, cA, noopGetAddrs))
		ok, err = st1.Commit(ctx, cA.Hash(), cB.Hash())
		require.NoError(t, err)
		require.True(t, ok)

		// Spill C -> B into st1.tables.novel before GC.
		cC := chunks.NewChunk([]byte("spill-cache-C"))
		require.NoError(t, st1.Put(ctx, cC, func(chunks.Chunk) chunks.InsertAddrsCb {
			return func(ctx context.Context, addrs hash.HashSet, _ chunks.PendingRefExists) error {
				addrs.Insert(cB.Hash())
				return nil
			}
		}))
		st1.mu.Lock()
		ts, _, err := st1.tables.append(ctx, st1.fatalBehavior, st1.memtable, st1.refCheck, nil, st1.hasCache, st1.stats)
		require.NoError(t, err)
		st1.addPendingRefsToHasCache()
		st1.tables = ts
		st1.memtable = nil
		st1.mu.Unlock()

		// st2 collects B (keeping only A) and bumps gcGen.
		require.NoError(t, st2.Rebase(ctx))
		compactedBytes, compactedAddr, err := buildTable([][]byte{cA.Data()})
		require.NoError(t, err)
		pending, err := st2.WriteTableFile(ctx, compactedAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
			return io.NopCloser(bytes.NewReader(compactedBytes)), uint64(len(compactedBytes)), nil
		})
		require.NoError(t, err)
		require.NoError(t, st2.swapTables(ctx, []tableSpec{{name: compactedAddr, chunkCount: 1}}, chunks.GCMode_Full, nil))
		require.NoError(t, pending.Close())

		// st1 puts D -> C and commits D: attempt 1 appends D (caching C), hits GC-gen
		// conflict, must drop both novel tables and purge hasCache (removing C!).
		cD := chunks.NewChunk([]byte("spill-cache-D"))
		require.NoError(t, st1.Put(ctx, cD, func(chunks.Chunk) chunks.InsertAddrsCb {
			return func(ctx context.Context, addrs hash.HashSet, _ chunks.PendingRefExists) error {
				addrs.Insert(cC.Hash())
				return nil
			}
		}))
		ok, err = st1.Commit(ctx, cD.Hash(), cA.Hash())
		require.ErrorIs(t, err, chunks.ErrGCGenerationExpired)
		require.False(t, ok)
		require.False(t, st1.hasCache.Contains(cC.Hash()), "discarded parent C must not remain in hasCache")

		// A subsequent Commit(C, A) must fail with ErrDanglingRef rather than hitting hasCache.
		ok, err = st1.Commit(ctx, cC.Hash(), cA.Hash())
		require.ErrorIs(t, err, ErrDanglingRef)
		require.False(t, ok)

		require.NoError(t, st1.Close())
		require.NoError(t, st2.Close())
		require.Equal(t, uint64(0), q1.Usage())
		require.Equal(t, uint64(0), q2.Usage())
	})

	t.Run("failed_spill_resets_memtable_dedup_state_across_gc_rebase", func(t *testing.T) {
		dir := makeInitializedLocalDir(t)
		q1 := NewUnlimitedMemQuotaProvider()
		q2 := NewUnlimitedMemQuotaProvider()

		st1, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, 64, q1, false)
		require.NoError(t, err)
		st2, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, 64, q2, false)
		require.NoError(t, err)

		// Commit B then A (so B exists in old tables but is unreferenced by A).
		cB := chunks.NewChunk([]byte("dedup-reset-B"))
		require.NoError(t, st1.Put(ctx, cB, noopGetAddrs))
		ok, err := st1.Commit(ctx, cB.Hash(), hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)

		cA := chunks.NewChunk([]byte("dedup-reset-A"))
		require.NoError(t, st1.Put(ctx, cA, noopGetAddrs))
		ok, err = st1.Commit(ctx, cA.Hash(), cB.Hash())
		require.NoError(t, err)
		require.True(t, ok)

		// Put both existing B and new C -> B into the same memtable, then fail
		// table_rename dir-sync so mt.order marks B has=true while memtable survives.
		cC := chunks.NewChunk([]byte("dedup-reset-C"))
		require.NoError(t, st1.Put(ctx, cB, noopGetAddrs))
		require.NoError(t, st1.Put(ctx, cC, func(chunks.Chunk) chunks.InsertAddrsCb {
			return func(ctx context.Context, addrs hash.HashSet, _ chunks.PendingRefExists) error {
				addrs.Insert(cB.Hash())
				return nil
			}
		}))
		setTestSyncManifestDir(t, func(d, reason string) error {
			if d == dir && reason == "table_rename" {
				return errDirSync
			}
			return nil
		})
		ok, err = st1.Commit(ctx, cC.Hash(), cA.Hash())
		require.ErrorIs(t, err, errDirSync)
		require.False(t, ok)
		setTestSyncManifestDir(t, nil)

		// st2 runs GC keeping only A and collecting B (bumping gcGen).
		require.NoError(t, st2.Rebase(ctx))
		compactedBytes, compactedAddr, err := buildTable([][]byte{cA.Data()})
		require.NoError(t, err)
		pending, err := st2.WriteTableFile(ctx, compactedAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
			return io.NopCloser(bytes.NewReader(compactedBytes)), uint64(len(compactedBytes)), nil
		})
		require.NoError(t, err)
		require.NoError(t, st2.swapTables(ctx, []tableSpec{{name: compactedAddr, chunkCount: 1}}, chunks.GCMode_Full, nil))
		require.NoError(t, pending.Close())

		// Rebase st1 onto st2's new gcGen and retry Commit(C, A): retained memtable
		// dedup state must be invalidated so BOTH B and C are persisted to the new table!
		require.NoError(t, st1.Rebase(ctx))
		ok, err = st1.Commit(ctx, cC.Hash(), cA.Hash())
		require.NoError(t, err)
		require.True(t, ok)

		require.NoError(t, st1.Close())
		require.NoError(t, st2.Close())
		require.Equal(t, uint64(0), q1.Usage())
		require.Equal(t, uint64(0), q2.Usage())

		// Fresh handle must read both C and its child B from the compacted store!
		qCheck := NewUnlimitedMemQuotaProvider()
		stCheck, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, 64, qCheck, false)
		require.NoError(t, err)
		gotC, err := stCheck.Get(ctx, cC.Hash())
		require.NoError(t, err)
		require.Equal(t, cC.Data(), gotC.Data())
		gotB, err := stCheck.Get(ctx, cB.Hash())
		require.NoError(t, err, "child B must have been written instead of skipped by stale memtable dedup")
		require.Equal(t, cB.Data(), gotB.Data())
		require.NoError(t, stCheck.Close())
		require.Equal(t, uint64(0), qCheck.Usage())
	})

	t.Run("repeated_full_gc_preserves_noop_fast_path_and_purges_stale_cache", func(t *testing.T) {
		dir := makeInitializedLocalDir(t)
		q1 := NewUnlimitedMemQuotaProvider()
		q2 := NewUnlimitedMemQuotaProvider()

		st1, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, 64, q1, false)
		require.NoError(t, err)
		st2, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, 64, q2, false)
		require.NoError(t, err)

		cA := chunks.NewChunk([]byte("repeat-full-gc-A"))
		require.NoError(t, st1.Put(ctx, cA, noopGetAddrs))
		ok, err := st1.Commit(ctx, cA.Hash(), hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)

		// Full GC #1 compacts to single table containing A -> gcGen G1.
		compactedBytes, compactedAddr, err := buildTable([][]byte{cA.Data()})
		require.NoError(t, err)
		p1, err := st1.WriteTableFile(ctx, compactedAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
			return io.NopCloser(bytes.NewReader(compactedBytes)), uint64(len(compactedBytes)), nil
		})
		require.NoError(t, err)
		require.NoError(t, st1.swapTables(ctx, []tableSpec{{name: compactedAddr, chunkCount: 1}}, chunks.GCMode_Full, nil))
		require.NoError(t, p1.Close())

		// Unchanged-store GC fast path must still return ErrNothingToCollect!
		_, err = st1.MarkAndSweepChunks(ctx, func(c chunks.Chunk, cb func(a hash.Hash) error) error {
			t.Fatal("unchanged-store GC must return ErrNothingToCollect before traversing")
			return nil
		}, nil, st1, chunks.GCConfig{Mode: chunks.GCMode_Full}, false)
		require.ErrorIs(t, err, chunks.ErrNothingToCollect)

		// Commit B, then commit back to A, leaving B cached in st1.hasCache and in a 2nd table.
		cB := chunks.NewChunk([]byte("repeat-full-gc-B"))
		require.NoError(t, st1.Put(ctx, cB, noopGetAddrs))
		ok, err = st1.Commit(ctx, cB.Hash(), cA.Hash())
		require.NoError(t, err)
		require.True(t, ok)
		ok, err = st1.Commit(ctx, cA.Hash(), cB.Hash())
		require.NoError(t, err)
		require.True(t, ok)
		require.True(t, st1.hasCache.Contains(cB.Hash()))

		// Full GC #2 on st2 produces the EXACT SAME single table [compactedAddr] and same gcGen!
		require.NoError(t, st2.Rebase(ctx))
		require.NoError(t, st2.swapTables(ctx, []tableSpec{{name: compactedAddr, chunkCount: 1}}, chunks.GCMode_Full, nil))

		// Even with equal gcGen, st1 sees T_B removed on conflict, purges hasCache, and rejects B!
		ok, err = st1.Commit(ctx, cB.Hash(), cA.Hash())
		require.ErrorIs(t, err, ErrDanglingRef)
		require.False(t, ok)
		require.False(t, st1.hasCache.Contains(cB.Hash()))

		require.NoError(t, st1.Close())
		require.NoError(t, st2.Close())
		require.Equal(t, uint64(0), q1.Usage())
		require.Equal(t, uint64(0), q2.Usage())
	})

	t.Run("rebase_and_conjoin_dropping_expired_novel_writes_surface_error_on_commit", func(t *testing.T) {
		for _, mode := range []string{"Rebase", "finalizeConjoin"} {
			t.Run(mode, func(t *testing.T) {
				dir := makeInitializedLocalDir(t)
				q1 := NewUnlimitedMemQuotaProvider()
				q2 := NewUnlimitedMemQuotaProvider()

				maxTables := 64
				if mode == "finalizeConjoin" {
					maxTables = 2
				}
				st1, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, maxTables, q1, false)
				require.NoError(t, err)
				st2, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, 64, q2, false)
				require.NoError(t, err)
				ftp1 := st1.persister.(*fsTablePersister)

				cA := chunks.NewChunk([]byte("expired-novel-A-" + mode))
				require.NoError(t, st1.Put(ctx, cA, noopGetAddrs))
				ok, err := st1.Commit(ctx, cA.Hash(), hash.Hash{})
				require.NoError(t, err)
				require.True(t, ok)

				if mode == "finalizeConjoin" {
					c2 := chunks.NewChunk([]byte("expired-novel-t2"))
					require.NoError(t, st1.Put(ctx, c2, noopGetAddrs))
					ok, err = st1.Commit(ctx, cA.Hash(), cA.Hash())
					require.NoError(t, err)
					require.True(t, ok)
				}

				require.NoError(t, st2.Rebase(ctx))
				compactedBytes, compactedAddr, err := buildTable([][]byte{cA.Data()})
				require.NoError(t, err)
				pending, err := st2.WriteTableFile(ctx, compactedAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
					return io.NopCloser(bytes.NewReader(compactedBytes)), uint64(len(compactedBytes)), nil
				})
				require.NoError(t, err)

				// Spill independent chunk X into st1.tables.novel.
				cX := chunks.NewChunk([]byte("expired-novel-X-" + mode))
				if mode == "Rebase" {
					require.NoError(t, st1.Put(ctx, cX, noopGetAddrs))
					st1.mu.Lock()
					ts, _, err := st1.tables.append(ctx, st1.fatalBehavior, st1.memtable, st1.refCheck, nil, st1.hasCache, st1.stats)
					require.NoError(t, err)
					st1.tables = ts
					st1.memtable = nil
					st1.mu.Unlock()

					require.NoError(t, st2.swapTables(ctx, []tableSpec{{name: compactedAddr, chunkCount: 1}}, chunks.GCMode_Full, nil))
					require.NoError(t, pending.Close())

					require.NoError(t, st1.Rebase(ctx))

					// A local GC swap running before the next commit must NOT clear the
					// pending expiredNovelWrites notification!
					require.NoError(t, st1.swapTables(ctx, []tableSpec{{name: compactedAddr, chunkCount: 1}}, chunks.GCMode_Full, nil))
				} else {
					entered := make(chan struct{})
					release := make(chan struct{})
					var once sync.Once
					ftp1._testFtpConjoinWriteHook = func(string) {
						once.Do(func() {
							close(entered)
							<-release
						})
					}
					c3 := chunks.NewChunk([]byte("expired-novel-t3"))
					require.NoError(t, st1.Put(ctx, c3, noopGetAddrs))
					ok, err = st1.Commit(ctx, cA.Hash(), cA.Hash())
					require.NoError(t, err)
					require.True(t, ok)

					select {
					case <-entered:
					case <-time.After(10 * time.Second):
						t.Fatal("timed out waiting for background conjoin")
					}

					// Spill X into st1.tables.novel while conjoin is running, then let st2 GC.
					require.NoError(t, st1.Put(ctx, cX, noopGetAddrs))
					st1.mu.Lock()
					ts, _, err := st1.tables.append(ctx, st1.fatalBehavior, st1.memtable, st1.refCheck, nil, st1.hasCache, st1.stats)
					require.NoError(t, err)
					st1.tables = ts
					st1.memtable = nil
					st1.mu.Unlock()

					require.NoError(t, st2.Rebase(ctx))
					require.NoError(t, st2.swapTables(ctx, []tableSpec{{name: compactedAddr, chunkCount: 1}}, chunks.GCMode_Full, nil))
					require.NoError(t, pending.Close())

					close(release)
					require.Eventually(t, func() bool {
						st1.mu.RLock()
						defer st1.mu.RUnlock()
						return st1.conjoinOp == nil
					}, 10*time.Second, 10*time.Millisecond)
				}

				// Next Commit(A, A) must surface ErrGCGenerationExpired rather than
				// silently returning true after dropping X!
				ok, err = st1.Commit(ctx, cA.Hash(), cA.Hash())
				require.ErrorIs(t, err, chunks.ErrGCGenerationExpired, "%s dropping novel X must surface ErrGCGenerationExpired on Commit", mode)
				require.False(t, ok)

				require.NoError(t, st1.Close())
				require.NoError(t, st2.Close())
				require.Equal(t, uint64(0), q1.Usage())
				require.Equal(t, uint64(0), q2.Usage())
			})
		}
	})

	t.Run("getAddrs_traversal_error_and_uncommitted_import_child_rejected", func(t *testing.T) {
		dir := makeInitializedLocalDir(t)
		q := NewUnlimitedMemQuotaProvider()

		st, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, 64, q, false)
		require.NoError(t, err)

		cA := chunks.NewChunk([]byte("import-check-root-A"))
		require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
		ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)

		// 1. Failing getAddrs during spill must propagate the error instead of persisting C.
		errWalk := errors.New("injected getAddrs traversal failure")
		cBadWalk := chunks.NewChunk([]byte("import-check-badwalk-C"))
		require.NoError(t, st.Put(ctx, cBadWalk, func(chunks.Chunk) chunks.InsertAddrsCb {
			return func(ctx context.Context, addrs hash.HashSet, _ chunks.PendingRefExists) error {
				return errWalk
			}
		}))
		ok, err = st.Commit(ctx, cBadWalk.Hash(), cA.Hash())
		require.ErrorIs(t, err, errWalk)
		require.False(t, ok)
		st.mu.Lock()
		st.memtable = nil
		st.mu.Unlock()

		// 2. Put uncommitted child B in memtable, then attempt to import table with C -> B:
		// AddTableFilesToManifest must reject uncommitted memtable (and novel) children!
		cB := chunks.NewChunk([]byte("import-check-uncommitted-B"))
		cParent := chunks.NewChunk([]byte("import-check-parent-C"))
		require.NoError(t, st.Put(ctx, cB, noopGetAddrs))

		impBytes, impAddr, err := buildTable([][]byte{cParent.Data()})
		require.NoError(t, err)
		pending, err := st.WriteTableFile(ctx, impAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
			return io.NopCloser(bytes.NewReader(impBytes)), uint64(len(impBytes)), nil
		})
		require.NoError(t, err)

		// 2a. Failing getAddrs on table import must propagate errWalk.
		err = st.AddTableFilesToManifest(ctx, map[string]int{impAddr.String(): 1}, func(chunks.Chunk) chunks.InsertAddrsCb {
			return func(ctx context.Context, addrs hash.HashSet, _ chunks.PendingRefExists) error {
				return errWalk
			}
		})
		require.ErrorIs(t, err, errWalk)

		// 2b. Child B present only in memtable must be rejected by AddTableFilesToManifest.
		refB := func(chunks.Chunk) chunks.InsertAddrsCb {
			return func(ctx context.Context, addrs hash.HashSet, _ chunks.PendingRefExists) error {
				addrs.Insert(cB.Hash())
				return nil
			}
		}
		err = st.AddTableFilesToManifest(ctx, map[string]int{impAddr.String(): 1}, refB)
		require.ErrorIs(t, err, ErrTableFileNotFound, "table import must not accept uncommitted memtable child B")

		// 2c. Child B spilled to uncommitted tables.novel must also be rejected.
		st.mu.Lock()
		ts, _, err := st.tables.append(ctx, st.fatalBehavior, st.memtable, st.refCheck, nil, st.hasCache, st.stats)
		require.NoError(t, err)
		st.tables = ts
		st.memtable = nil
		st.mu.Unlock()

		err = st.AddTableFilesToManifest(ctx, map[string]int{impAddr.String(): 1}, refB)
		require.ErrorIs(t, err, ErrTableFileNotFound, "table import must not accept uncommitted novel child B")
		require.NoError(t, pending.Close())

		require.NoError(t, st.Close())
		require.Equal(t, uint64(0), q.Usage())
	})

	t.Run("repeated_full_gc_with_intervening_table_add_rejects_stale_spill", func(t *testing.T) {
		dir := makeInitializedLocalDir(t)
		q1 := NewUnlimitedMemQuotaProvider()
		q2 := NewUnlimitedMemQuotaProvider()

		st1, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, 64, q1, false)
		require.NoError(t, err)
		st2, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, 64, q2, false)
		require.NoError(t, err)

		cA := chunks.NewChunk([]byte("repeat-gc-add-D-root-A"))
		require.NoError(t, st1.Put(ctx, cA, noopGetAddrs))
		ok, err := st1.Commit(ctx, cA.Hash(), hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)

		// Full GC #1 establishes compacted [compactedAddr] and gcGen G1.
		compactedBytes, compactedAddr, err := buildTable([][]byte{cA.Data()})
		require.NoError(t, err)
		p1, err := st1.WriteTableFile(ctx, compactedAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
			return io.NopCloser(bytes.NewReader(compactedBytes)), uint64(len(compactedBytes)), nil
		})
		require.NoError(t, err)
		require.NoError(t, st1.swapTables(ctx, []tableSpec{{name: compactedAddr, chunkCount: 1}}, chunks.GCMode_Full, nil))
		require.NoError(t, p1.Close())

		// Commit B then revert to A so st1 views [compactedAddr, T_B] with B in hasCache.
		cB := chunks.NewChunk([]byte("repeat-gc-add-D-child-B"))
		require.NoError(t, st1.Put(ctx, cB, noopGetAddrs))
		ok, err = st1.Commit(ctx, cB.Hash(), cA.Hash())
		require.NoError(t, err)
		require.True(t, ok)
		ok, err = st1.Commit(ctx, cA.Hash(), cB.Hash())
		require.NoError(t, err)
		require.True(t, ok)
		require.True(t, st1.hasCache.Contains(cB.Hash()))

		// Full GC #2 on st2 removes T_B returning to the EXACT SAME gcGen G1,
		// then st2 adds an unrelated table D while keeping root A.
		require.NoError(t, st2.Rebase(ctx))
		require.NoError(t, st2.swapTables(ctx, []tableSpec{{name: compactedAddr, chunkCount: 1}}, chunks.GCMode_Full, nil))
		cD := chunks.NewChunk([]byte("repeat-gc-add-D-unrelated-D"))
		require.NoError(t, st2.Put(ctx, cD, noopGetAddrs))
		ok, err = st2.Commit(ctx, cA.Hash(), cA.Hash())
		require.NoError(t, err)
		require.True(t, ok)

		// Stale st1 writes C -> B and spills it into tables.novel against its old
		// view where B still existed, then attempts Commit(C, A).
		cC := chunks.NewChunk([]byte("repeat-gc-add-D-parent-C"))
		require.NoError(t, st1.Put(ctx, cC, func(chunks.Chunk) chunks.InsertAddrsCb {
			return func(ctx context.Context, addrs hash.HashSet, _ chunks.PendingRefExists) error {
				addrs.Insert(cB.Hash())
				return nil
			}
		}))
		st1.mu.Lock()
		ts, _, err := st1.tables.append(ctx, st1.fatalBehavior, st1.memtable, st1.refCheck, nil, st1.hasCache, st1.stats)
		require.NoError(t, err)
		st1.tables = ts
		st1.memtable = nil
		st1.mu.Unlock()

		// Even though gcGen is unchanged and unrelated table D was added after GC #2,
		// st1 must detect T_B's removal, drop spilled C, purge hasCache, and reject.
		ok, err = st1.Commit(ctx, cC.Hash(), cA.Hash())
		require.ErrorIs(t, err, chunks.ErrGCGenerationExpired, "intervening table add D after repeated equal-gcGen GC must not hide T_B removal from stale spill")
		require.False(t, ok)
		require.False(t, st1.hasCache.Contains(cB.Hash()))

		// Retrying Commit(C, A) must NOT publish dangling root C.
		ok, err = st1.Commit(ctx, cC.Hash(), cA.Hash())
		require.ErrorIs(t, err, ErrDanglingRef)
		require.False(t, ok)

		require.NoError(t, st1.Close())
		require.NoError(t, st2.Close())
		require.Equal(t, uint64(0), q1.Usage())
		require.Equal(t, uint64(0), q2.Usage())
	})

	t.Run("add_table_files_rejects_dependency_collected_by_equal_gcgen_after_validation", func(t *testing.T) {
		dir := makeInitializedLocalDir(t)
		q1 := NewUnlimitedMemQuotaProvider()
		q2 := NewUnlimitedMemQuotaProvider()

		st1, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, 64, q1, false)
		require.NoError(t, err)
		st2, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, 64, q2, false)
		require.NoError(t, err)

		cA := chunks.NewChunk([]byte("import-equal-gcgen-root-A"))
		require.NoError(t, st1.Put(ctx, cA, noopGetAddrs))
		ok, err := st1.Commit(ctx, cA.Hash(), hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)

		// Full GC #1 compacts to single table [compactedAddr] -> gcGen G1.
		compactedBytes, compactedAddr, err := buildTable([][]byte{cA.Data()})
		require.NoError(t, err)
		p1, err := st1.WriteTableFile(ctx, compactedAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
			return io.NopCloser(bytes.NewReader(compactedBytes)), uint64(len(compactedBytes)), nil
		})
		require.NoError(t, err)
		require.NoError(t, st1.swapTables(ctx, []tableSpec{{name: compactedAddr, chunkCount: 1}}, chunks.GCMode_Full, nil))
		require.NoError(t, p1.Close())

		// Commit durable child B then revert root to A so manifest is [compactedAddr, T_B], gcGen G1.
		cB := chunks.NewChunk([]byte("import-equal-gcgen-child-B"))
		require.NoError(t, st1.Put(ctx, cB, noopGetAddrs))
		ok, err = st1.Commit(ctx, cB.Hash(), cA.Hash())
		require.NoError(t, err)
		require.True(t, ok)
		ok, err = st1.Commit(ctx, cA.Hash(), cB.Hash())
		require.NoError(t, err)
		require.True(t, ok)
		require.NoError(t, st2.Rebase(ctx))

		// Build imported table with two chunks: one referencing B (validated first)
		// and a second chunk whose getAddrs callback injects st2's repeated equal-gcGen
		// full GC removing B BEFORE AddTableFilesToManifest publishes the table!
		cP1 := chunks.NewChunk([]byte("import-equal-gcgen-parent-1"))
		cP2 := chunks.NewChunk([]byte("import-equal-gcgen-parent-2"))
		impBytes, impAddr, err := buildTable([][]byte{cP1.Data(), cP2.Data()})
		require.NoError(t, err)
		pending, err := st1.WriteTableFile(ctx, impAddr.String(), 0, 2, nil, func() (io.ReadCloser, uint64, error) {
			return io.NopCloser(bytes.NewReader(impBytes)), uint64(len(impBytes)), nil
		})
		require.NoError(t, err)

		var calls int
		var firstHash hash.Hash
		var gcInjected bool
		err = st1.AddTableFilesToManifest(ctx, map[string]int{impAddr.String(): 2}, func(c chunks.Chunk) chunks.InsertAddrsCb {
			return func(ctx context.Context, addrs hash.HashSet, _ chunks.PendingRefExists) error {
				calls++
				if calls == 1 {
					firstHash = c.Hash()
				}
				if c.Hash() == firstHash {
					// First chunk depends on B (passes validation on attempt 1 while T_B exists,
					// must fail validation on attempt 2 after T_B is collected).
					addrs.Insert(cB.Hash())
					return nil
				}
				// Second chunk injects st2's equal-gcGen GC removing T_B right after chunk 1
				// validated against T_B, while itself only depending on A (so attempt 1's
				// refCheckAllSources completes cleanly!).
				if !gcInjected {
					gcInjected = true
					if gerr := st2.swapTables(ctx, []tableSpec{{name: compactedAddr, chunkCount: 1}}, chunks.GCMode_Full, nil); gerr != nil {
						return gerr
					}
				}
				addrs.Insert(cA.Hash())
				return nil
			}
		})
		require.True(t, gcInjected, "test must have injected repeated equal-gcGen GC after validating dependency B")
		require.ErrorIs(t, err, ErrTableFileNotFound, "AddTableFilesToManifest must bind validation to publication snapshot and reject collected dependency B")
		require.NoError(t, pending.Close())

		// Verify impAddr was NOT published and committing firstHash fails with ErrDanglingRef.
		ok, err = st1.Commit(ctx, firstHash, cA.Hash())
		require.ErrorIs(t, err, ErrDanglingRef)
		require.False(t, ok)

		require.NoError(t, st1.Close())
		require.NoError(t, st2.Close())
		require.Equal(t, uint64(0), q1.Usage())
		require.Equal(t, uint64(0), q2.Usage())
	})

	t.Run("commit_waiting_for_gc_rechecks_expired_novel_writes_before_noop_ack", func(t *testing.T) {
		dir := makeInitializedLocalDir(t)
		q1 := NewUnlimitedMemQuotaProvider()
		q2 := NewUnlimitedMemQuotaProvider()

		st1, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, 64, q1, false)
		require.NoError(t, err)
		st2, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, 64, q2, false)
		require.NoError(t, err)

		cA := chunks.NewChunk([]byte("waitforgc-expired-root-A"))
		require.NoError(t, st1.Put(ctx, cA, noopGetAddrs))
		ok, err := st1.Commit(ctx, cA.Hash(), hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)

		require.NoError(t, st2.Rebase(ctx))
		compactedBytes, compactedAddr, err := buildTable([][]byte{cA.Data()})
		require.NoError(t, err)
		pending, err := st2.WriteTableFile(ctx, compactedAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
			return io.NopCloser(bytes.NewReader(compactedBytes)), uint64(len(compactedBytes)), nil
		})
		require.NoError(t, err)

		// Spill chunk X into st1.tables.novel (memtable == nil).
		cX := chunks.NewChunk([]byte("waitforgc-expired-novel-X"))
		require.NoError(t, st1.Put(ctx, cX, noopGetAddrs))
		st1.mu.Lock()
		ts, _, err := st1.tables.append(ctx, st1.fatalBehavior, st1.memtable, st1.refCheck, nil, st1.hasCache, st1.stats)
		require.NoError(t, err)
		st1.tables = ts
		st1.memtable = nil
		st1.mu.Unlock()

		// Start local GC barrier whose keeper blocks Commit(A, A) in waitForGC.
		enteredKeeper := make(chan struct{})
		var keeperOnce sync.Once
		require.NoError(t, st1.BeginGC(ctx, func(h hash.Hash) bool {
			if h == cA.Hash() {
				keeperOnce.Do(func() { close(enteredKeeper) })
				return true
			}
			return false
		}, chunks.GCMode_Full))

		type commitRes struct {
			ok  bool
			err error
		}
		commitDone := make(chan commitRes, 1)
		go func() {
			cOk, cErr := st1.Commit(ctx, cA.Hash(), cA.Hash())
			commitDone <- commitRes{ok: cOk, err: cErr}
		}()

		select {
		case <-enteredKeeper:
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for Commit(A, A) to hit keeperFunc before waitForGC")
		}

		// Commit(A, A) is now waiting in waitForGC (having released st1.mu).
		// st2 runs GC; st1.Rebase acquires st1.mu, adopts the collection, drops
		// novel X, and sets st1.expiredNovelWrites = true.
		require.NoError(t, st2.swapTables(ctx, []tableSpec{{name: compactedAddr, chunkCount: 1}}, chunks.GCMode_Full, nil))
		require.NoError(t, pending.Close())
		require.NoError(t, st1.Rebase(ctx))

		// Release waitForGC: Commit(A, A) wakes with empty memtable and empty novel,
		// and MUST recheck expiredNovelWrites and fail with ErrGCGenerationExpired
		// rather than taking the no-op path and returning true.
		st1.EndGC(chunks.GCMode_Full)

		select {
		case res := <-commitDone:
			require.ErrorIs(t, res.err, chunks.ErrGCGenerationExpired, "Commit(A, A) waking from waitForGC after novel writes expired must return ErrGCGenerationExpired")
			require.False(t, res.ok)
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for Commit(A, A) after EndGC")
		}

		require.NoError(t, st1.Close())
		require.NoError(t, st2.Close())
		require.Equal(t, uint64(0), q1.Usage())
		require.Equal(t, uint64(0), q2.Usage())
	})

	t.Run("conjoin_landing_after_external_collection_expires_stale_spill", func(t *testing.T) {
		for _, mode := range []string{"finalizeConjoin", "ConjoinTableFiles"} {
			t.Run(mode, func(t *testing.T) {
				dir := makeInitializedLocalDir(t)
				q1 := NewUnlimitedMemQuotaProvider()
				q2 := NewUnlimitedMemQuotaProvider()

				maxTables := 64
				if mode == "finalizeConjoin" {
					maxTables = 4
				}
				st1, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, maxTables, q1, false)
				require.NoError(t, err)
				st2, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, 64, q2, false)
				require.NoError(t, err)
				ftp1 := st1.persister.(*fsTablePersister)

				// Build root table T_A (3 chunks so chooseConjoinees picks smaller T1/T2 first).
				cA := chunks.NewChunk([]byte("conjoin-gc-root-A-" + mode))
				cA2 := chunks.NewChunk([]byte("conjoin-gc-root-A2-" + mode))
				cA3 := chunks.NewChunk([]byte("conjoin-gc-root-A3-" + mode))
				tABytes, tAAddr, err := buildTable([][]byte{cA.Data(), cA2.Data(), cA3.Data()})
				require.NoError(t, err)
				pA, err := st1.WriteTableFile(ctx, tAAddr.String(), 0, 3, nil, func() (io.ReadCloser, uint64, error) {
					return io.NopCloser(bytes.NewReader(tABytes)), uint64(len(tABytes)), nil
				})
				require.NoError(t, err)
				require.NoError(t, st1.AddTableFilesToManifest(ctx, map[string]int{tAAddr.String(): 3}, noopGetAddrs))
				require.NoError(t, pA.Close())
				ok, err := st1.Commit(ctx, cA.Hash(), hash.Hash{})
				require.NoError(t, err)
				require.True(t, ok)

				t1Addr, _ := addSingleTableWithChunks(t, ctx, st1, "conjoin-gc-t1-"+mode, 1)
				t2Addr, _ := addSingleTableWithChunks(t, ctx, st1, "conjoin-gc-t2-"+mode, 1)

				// In finalizeConjoin mode, create T3 (3 chunks) now on st2's baseline
				// via WriteTableFile so Full GC #1 establishes gcGen G1 over keepSpecs;
				// that way Full GC #2 removing T_B returns the EXACT SAME gcGen G1,
				// proving specsRemovedExcept catches T_B even at equal gcGen!
				keepSpecs := []tableSpec{
					{name: tAAddr, chunkCount: 3},
					{name: t1Addr, chunkCount: 1},
					{name: t2Addr, chunkCount: 1},
				}
				var t3Bytes []byte
				var t3Addr hash.Hash
				if mode == "finalizeConjoin" {
					c3a := chunks.NewChunk([]byte("conjoin-gc-t3-a"))
					c3b := chunks.NewChunk([]byte("conjoin-gc-t3-b"))
					c3c := chunks.NewChunk([]byte("conjoin-gc-t3-c"))
					t3Bytes, t3Addr, err = buildTable([][]byte{c3a.Data(), c3b.Data(), c3c.Data()})
					require.NoError(t, err)
					p3, err := st1.WriteTableFile(ctx, t3Addr.String(), 0, 3, nil, func() (io.ReadCloser, uint64, error) {
						return io.NopCloser(bytes.NewReader(t3Bytes)), uint64(len(t3Bytes)), nil
					})
					require.NoError(t, err)
					require.NoError(t, st1.AddTableFilesToManifest(ctx, map[string]int{t3Addr.String(): 3}, noopGetAddrs))
					require.NoError(t, p3.Close())
					keepSpecs = append(keepSpecs, tableSpec{name: t3Addr, chunkCount: 3})
				}

				// Full GC #1 establishes gcGen G1 on keepSpecs.
				require.NoError(t, st1.swapTables(ctx, keepSpecs, chunks.GCMode_Full, nil))
				st1.mu.RLock()
				preGCGen := st1.upstream.gcGen
				st1.mu.RUnlock()

				// Commit T_B (3 chunks, containing child B) then revert root to A so B is
				// in st1.hasCache. In finalizeConjoin mode we pause background conjoin before
				// adding T_B (5th table > maxTables=4) so T_B is in st1's view while [T1, T2] conjoin.
				entered := make(chan struct{})
				release := make(chan struct{})
				var once sync.Once
				if mode == "finalizeConjoin" {
					ftp1._testFtpConjoinWriteHook = func(string) {
						once.Do(func() {
							close(entered)
							<-release
						})
					}
				}

				cB := chunks.NewChunk([]byte("conjoin-gc-child-B-" + mode))
				cB2 := chunks.NewChunk([]byte("conjoin-gc-child-B2-" + mode))
				cB3 := chunks.NewChunk([]byte("conjoin-gc-child-B3-" + mode))
				require.NoError(t, st1.Put(ctx, cB, noopGetAddrs))
				require.NoError(t, st1.Put(ctx, cB2, noopGetAddrs))
				require.NoError(t, st1.Put(ctx, cB3, noopGetAddrs))
				ok, err = st1.Commit(ctx, cB.Hash(), cA.Hash())
				require.NoError(t, err)
				require.True(t, ok)
				ok, err = st1.Commit(ctx, cA.Hash(), cB.Hash())
				require.NoError(t, err)
				require.True(t, ok)
				require.True(t, st1.hasCache.Contains(cB.Hash()))

				// Write C -> B and spill it into st1.tables.novel against st1's view containing T_B.
				cC := chunks.NewChunk([]byte("conjoin-gc-parent-C-" + mode))
				require.NoError(t, st1.Put(ctx, cC, func(chunks.Chunk) chunks.InsertAddrsCb {
					return func(ctx context.Context, addrs hash.HashSet, _ chunks.PendingRefExists) error {
						addrs.Insert(cB.Hash())
						return nil
					}
				}))
				st1.mu.Lock()
				ts, _, err := st1.tables.append(ctx, st1.fatalBehavior, st1.memtable, st1.refCheck, nil, st1.hasCache, st1.stats)
				require.NoError(t, err)
				st1.tables = ts
				st1.memtable = nil
				st1.mu.Unlock()

				var conjoinDone chan error
				if mode == "ConjoinTableFiles" {
					ftp1._testFtpConjoinWriteHook = func(string) {
						once.Do(func() {
							close(entered)
							<-release
						})
					}
					conjoinDone = make(chan error, 1)
					go func() {
						_, cerr := st1.ConjoinTableFiles(ctx, []hash.Hash{t1Addr, t2Addr})
						conjoinDone <- cerr
					}()
				}

				select {
				case <-entered:
				case <-time.After(10 * time.Second):
					t.Fatal("timed out waiting for conjoin write hook")
				}

				// While conjoin of [T1, T2] is in progress, st2 runs Full GC #2 back to the
				// EXACT SAME keepSpecs & gcGen G1, collecting T_B while retaining T_A, T1, T2 (and T3).
				require.NoError(t, st2.Rebase(ctx))
				require.NoError(t, st2.swapTables(ctx, keepSpecs, chunks.GCMode_Full, nil))
				st2.mu.RLock()
				postGCGen := st2.upstream.gcGen
				st2.mu.RUnlock()
				require.Equal(t, preGCGen, postGCGen, "Full GC #2 must keep gcGen equal so specsRemovedExcept is tested directly")

				// Allow st1's conjoin to retry against st2's newer manifest and LAND!
				close(release)
				if mode == "finalizeConjoin" {
					waitConjoinIdle(t, st1)
				} else {
					require.NoError(t, <-conjoinDone)
				}
				require.GreaterOrEqual(t, st1.ConjoinStats().Completed, uint64(1), "conjoin of [T1, T2] must have landed after manifest conflict")

				// Even though gcGen stayed equal and the local conjoin landed, external
				// collection removed T_B (not a conjoinee), so spilled C -> B MUST have
				// been expired and hasCache purged!
				require.False(t, st1.hasCache.Contains(cB.Hash()))
				ok, err = st1.Commit(ctx, cC.Hash(), cA.Hash())
				require.ErrorIs(t, err, chunks.ErrGCGenerationExpired, "%s landing after external equal-gcGen T_B collection must expire stale spill C", mode)
				require.False(t, ok)

				// Follow-up Commit(C, A) must reject C as dangling instead of publishing missing child B.
				ok, err = st1.Commit(ctx, cC.Hash(), cA.Hash())
				require.ErrorIs(t, err, ErrDanglingRef)
				require.False(t, ok)

				require.NoError(t, st1.Close())
				require.NoError(t, st2.Close())
				require.Equal(t, uint64(0), q1.Usage())
				require.Equal(t, uint64(0), q2.Usage())
			})
		}
	})

	t.Run("generational_import_coordinated_with_full_gc_oldgen_swap", func(t *testing.T) {
		for _, sub := range []string{"import_starts_between_swaps", "gc_starts_after_oldgen_validation", "direct_oldgen_swap_after_validation"} {
			t.Run(sub, func(t *testing.T) {
				newDir := makeInitializedLocalDir(t)
				oldDir := makeInitializedLocalDir(t)
				qNew := NewUnlimitedMemQuotaProvider()
				qOld := NewUnlimitedMemQuotaProvider()

				newGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), newDir, defaultMemTableSize, 64, qNew, false)
				require.NoError(t, err)
				oldGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), oldDir, defaultMemTableSize, 64, qOld, false)
				require.NoError(t, err)
				gcs := NewGenerationalCS(oldGen, newGen, nil)

				// Place root A in newGen and child B + unrelated K ONLY in oldGen.
				cA := chunks.NewChunk([]byte("gen-import-root-A-" + sub))
				require.NoError(t, gcs.Put(ctx, cA, noopGetAddrs))
				ok, err := gcs.Commit(ctx, cA.Hash(), hash.Hash{})
				require.NoError(t, err)
				require.True(t, ok)

				cB := chunks.NewChunk([]byte("gen-import-oldgen-B-" + sub))
				cK := chunks.NewChunk([]byte("gen-import-oldgen-keep-K-" + sub))
				oldKeepBytes, oldKeepAddr, err := buildTable([][]byte{cK.Data()})
				require.NoError(t, err)
				pKeep, err := oldGen.WriteTableFile(ctx, oldKeepAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
					return io.NopCloser(bytes.NewReader(oldKeepBytes)), uint64(len(oldKeepBytes)), nil
				})
				require.NoError(t, err)
				require.NoError(t, oldGen.AddTableFilesToManifest(ctx, map[string]int{oldKeepAddr.String(): 1}, noopGetAddrs))
				require.NoError(t, pKeep.Close())
				// Establish oldGen Full GC #1 on [oldKeepAddr] so subsequent oldGen swap has equal gcGen!
				require.NoError(t, oldGen.swapTables(ctx, []tableSpec{{name: oldKeepAddr, chunkCount: 1}}, chunks.GCMode_Full, nil))

				oldBBytes, oldBAddr, err := buildTable([][]byte{cB.Data()})
				require.NoError(t, err)
				pB, err := oldGen.WriteTableFile(ctx, oldBAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
					return io.NopCloser(bytes.NewReader(oldBBytes)), uint64(len(oldBBytes)), nil
				})
				require.NoError(t, err)
				require.NoError(t, oldGen.AddTableFilesToManifest(ctx, map[string]int{oldBAddr.String(): 1}, noopGetAddrs))
				require.NoError(t, pB.Close())

				// Confirm B exists ONLY in oldGen, not newGen.
				hasInNew, err := newGen.Has(ctx, cB.Hash())
				require.NoError(t, err)
				require.False(t, hasInNew)
				hasInGen, err := gcs.Has(ctx, cB.Hash())
				require.NoError(t, err)
				require.True(t, hasInGen)

				// Prepare post-GC newGen table (containing A only).
				newCompactedBytes, newCompactedAddr, err := buildTable([][]byte{cA.Data()})
				require.NoError(t, err)
				pNewComp, err := newGen.WriteTableFile(ctx, newCompactedAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
					return io.NopCloser(bytes.NewReader(newCompactedBytes)), uint64(len(newCompactedBytes)), nil
				})
				require.NoError(t, err)

				switch sub {
				case "import_starts_between_swaps":
					cC := chunks.NewChunk([]byte("gen-import-parent-C-between"))
					impBytes, impAddr, err := buildTable([][]byte{cC.Data()})
					require.NoError(t, err)
					pImp, err := gcs.WriteTableFile(ctx, impAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
						return io.NopCloser(bytes.NewReader(impBytes)), uint64(len(impBytes)), nil
					})
					require.NoError(t, err)

					// Start full GC: BeginGC(..., GCMode_Full), swap newGen, and PAUSE
					// before swapping oldGen (WITHOUT calling EndGC yet).
					require.NoError(t, gcs.BeginGC(ctx, func(hash.Hash) bool { return false }, chunks.GCMode_Full))
					require.NoError(t, newGen.swapTables(ctx, []tableSpec{{name: newCompactedAddr, chunkCount: 1}}, chunks.GCMode_Full, nil))
					require.NoError(t, pNewComp.Close())

					// Import MUST fail fast with ErrGCGenerationExpired without blocking on EndGC
					// (avoiding safepoint deadlock with DOLT_FETCH) and must NOT publish C.
					err = gcs.AddTableFilesToManifest(ctx, map[string]int{impAddr.String(): 1}, func(chunks.Chunk) chunks.InsertAddrsCb {
						return func(ctx context.Context, addrs hash.HashSet, _ chunks.PendingRefExists) error {
							addrs.Insert(cB.Hash())
							return nil
						}
					})
					require.ErrorIs(t, err, chunks.ErrGCGenerationExpired)

					// Finish full GC (removing B from oldGen) and call EndGC; retry must reject missing B.
					require.NoError(t, oldGen.swapTables(ctx, []tableSpec{{name: oldKeepAddr, chunkCount: 1}}, chunks.GCMode_Full, nil))
					gcs.EndGC(chunks.GCMode_Full)

					err = gcs.AddTableFilesToManifest(ctx, map[string]int{impAddr.String(): 1}, func(chunks.Chunk) chunks.InsertAddrsCb {
						return func(ctx context.Context, addrs hash.HashSet, _ chunks.PendingRefExists) error {
							addrs.Insert(cB.Hash())
							return nil
						}
					})
					require.ErrorIs(t, err, ErrTableFileNotFound)
					require.NoError(t, pImp.Close())

					ok, err = gcs.Commit(ctx, cC.Hash(), cA.Hash())
					require.ErrorIs(t, err, ErrDanglingRef)
					require.False(t, ok)

				case "gc_starts_after_oldgen_validation":
					cP1 := chunks.NewChunk([]byte("gen-import-parent-1-after-val"))
					cP2 := chunks.NewChunk([]byte("gen-import-parent-2-after-val"))
					impBytes, impAddr, err := buildTable([][]byte{cP1.Data(), cP2.Data()})
					require.NoError(t, err)
					pImp, err := gcs.WriteTableFile(ctx, impAddr.String(), 0, 2, nil, func() (io.ReadCloser, uint64, error) {
						return io.NopCloser(bytes.NewReader(impBytes)), uint64(len(impBytes)), nil
					})
					require.NoError(t, err)

					var calls int
					var firstHash hash.Hash
					var gcStarted bool
					err = gcs.AddTableFilesToManifest(ctx, map[string]int{impAddr.String(): 2}, func(c chunks.Chunk) chunks.InsertAddrsCb {
						return func(ctx context.Context, addrs hash.HashSet, _ chunks.PendingRefExists) error {
							calls++
							if calls == 1 {
								firstHash = c.Hash()
							}
							if c.Hash() == firstHash {
								addrs.Insert(cB.Hash())
								return nil
							}
							if !gcStarted {
								gcStarted = true
								// After chunk 1 validated against oldGen's B, start full GC +
								// newGen swap WITHOUT calling EndGC yet: updateManifestAddFiles
								// must return ErrGCGenerationExpired immediately (no deadlock!).
								if berr := gcs.BeginGC(ctx, func(hash.Hash) bool { return false }, chunks.GCMode_Full); berr != nil {
									return berr
								}
								if serr := newGen.swapTables(ctx, []tableSpec{{name: newCompactedAddr, chunkCount: 1}}, chunks.GCMode_Full, nil); serr != nil {
									gcs.EndGC(chunks.GCMode_Full)
									return serr
								}
							}
							addrs.Insert(cA.Hash())
							return nil
						}
					})
					require.True(t, gcStarted)
					require.ErrorIs(t, err, chunks.ErrGCGenerationExpired, "import reaching publication during full GC must fail fast without blocking on EndGC")
					require.NoError(t, pNewComp.Close())

					// Finish oldGen swap + EndGC; retry must fail with ErrTableFileNotFound.
					require.NoError(t, oldGen.swapTables(ctx, []tableSpec{{name: oldKeepAddr, chunkCount: 1}}, chunks.GCMode_Full, nil))
					gcs.EndGC(chunks.GCMode_Full)

					err = gcs.AddTableFilesToManifest(ctx, map[string]int{impAddr.String(): 2}, func(c chunks.Chunk) chunks.InsertAddrsCb {
						return func(ctx context.Context, addrs hash.HashSet, _ chunks.PendingRefExists) error {
							if c.Hash() == firstHash {
								addrs.Insert(cB.Hash())
							} else {
								addrs.Insert(cA.Hash())
							}
							return nil
						}
					})
					require.ErrorIs(t, err, ErrTableFileNotFound)
					require.NoError(t, pImp.Close())

					ok, err = gcs.Commit(ctx, firstHash, cA.Hash())
					require.ErrorIs(t, err, ErrDanglingRef)
					require.False(t, ok)

				case "direct_oldgen_swap_after_validation":
					require.NoError(t, pNewComp.Close())
					cP1 := chunks.NewChunk([]byte("gen-import-parent-1-direct"))
					cP2 := chunks.NewChunk([]byte("gen-import-parent-2-direct"))
					impBytes, impAddr, err := buildTable([][]byte{cP1.Data(), cP2.Data()})
					require.NoError(t, err)
					pImp, err := gcs.WriteTableFile(ctx, impAddr.String(), 0, 2, nil, func() (io.ReadCloser, uint64, error) {
						return io.NopCloser(bytes.NewReader(impBytes)), uint64(len(impBytes)), nil
					})
					require.NoError(t, err)

					var calls int
					var firstHash hash.Hash
					var swapped bool
					err = gcs.AddTableFilesToManifest(ctx, map[string]int{impAddr.String(): 2}, func(c chunks.Chunk) chunks.InsertAddrsCb {
						return func(ctx context.Context, addrs hash.HashSet, _ chunks.PendingRefExists) error {
							calls++
							if calls == 1 {
								firstHash = c.Hash()
							}
							if c.Hash() == firstHash {
								addrs.Insert(cB.Hash())
								return nil
							}
							if !swapped {
								swapped = true
								// Equal-gcGen swap on oldGen removing B right after chunk 1 validated it.
								if serr := oldGen.swapTables(ctx, []tableSpec{{name: oldKeepAddr, chunkCount: 1}}, chunks.GCMode_Full, nil); serr != nil {
									return serr
								}
							}
							addrs.Insert(cA.Hash())
							return nil
						}
					})
					require.True(t, swapped)
					require.ErrorIs(t, err, ErrTableFileNotFound)
					require.NoError(t, pImp.Close())

					ok, err = gcs.Commit(ctx, firstHash, cA.Hash())
					require.ErrorIs(t, err, ErrDanglingRef)
					require.False(t, ok)
				}

				require.NoError(t, gcs.Close())
				require.Equal(t, uint64(0), qNew.Usage())
				require.Equal(t, uint64(0), qOld.Usage())
			})
		}
	})

	t.Run("generational_commit_after_oldgen_swap_rebase_failure_rejects_collected_root", func(t *testing.T) {
		for _, sub := range []string{"plain_direct_commit", "plain_prune_before_commit", "journaled_newgen_parent_retry_and_reopen"} {
			t.Run(sub, func(t *testing.T) {
				newDir := makeInitializedLocalDir(t)
				oldDir := makeInitializedLocalDir(t)
				qNew := NewUnlimitedMemQuotaProvider()
				qOld := NewUnlimitedMemQuotaProvider()

				var newGen *NomsBlockStore
				var err error
				if sub == "journaled_newgen_parent_retry_and_reopen" {
					newGen, err = NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), newDir, qNew, false, JournalParserLoggingWarningsCb)
				} else {
					newGen, err = NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), newDir, defaultMemTableSize, 64, qNew, false)
				}
				require.NoError(t, err)
				oldGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), oldDir, defaultMemTableSize, 64, qOld, false)
				require.NoError(t, err)
				gcs := NewGenerationalCS(oldGen, newGen, nil)

				// Root A in newGen; child B + keep K ONLY in oldGen.
				cA := chunks.NewChunk([]byte("gen-oldrec-root-A-" + sub))
				require.NoError(t, gcs.Put(ctx, cA, noopGetAddrs))
				ok, err := gcs.Commit(ctx, cA.Hash(), hash.Hash{})
				require.NoError(t, err)
				require.True(t, ok)

				cB := chunks.NewChunk([]byte("gen-oldrec-oldgen-B-" + sub))
				cK := chunks.NewChunk([]byte("gen-oldrec-oldgen-K-" + sub))
				oldKeepBytes, oldKeepAddr, err := buildTable([][]byte{cK.Data()})
				require.NoError(t, err)
				pKeep, err := oldGen.WriteTableFile(ctx, oldKeepAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
					return io.NopCloser(bytes.NewReader(oldKeepBytes)), uint64(len(oldKeepBytes)), nil
				})
				require.NoError(t, err)
				oldBBytes, oldBAddr, err := buildTable([][]byte{cB.Data()})
				require.NoError(t, err)
				pB, err := oldGen.WriteTableFile(ctx, oldBAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
					return io.NopCloser(bytes.NewReader(oldBBytes)), uint64(len(oldBBytes)), nil
				})
				require.NoError(t, err)
				require.NoError(t, oldGen.AddTableFilesToManifest(ctx, map[string]int{
					oldKeepAddr.String(): 1,
					oldBAddr.String():    1,
				}, noopGetAddrs))
				require.NoError(t, pKeep.Close())
				require.NoError(t, pB.Close())

				// Spill C -> B into newGen.tables.novel (in journaled mode this writes C
				// directly to the live chunk_journal!) and cache B in newGen.hasCache.
				cSpill := chunks.NewChunk([]byte("gen-oldrec-spill-C-" + sub))
				require.NoError(t, gcs.Put(ctx, cSpill, func(chunks.Chunk) chunks.InsertAddrsCb {
					return func(ctx context.Context, addrs hash.HashSet, _ chunks.PendingRefExists) error {
						addrs.Insert(cB.Hash())
						return nil
					}
				}))
				newGen.mu.Lock()
				ts, _, err := newGen.tables.append(ctx, newGen.fatalBehavior, newGen.memtable, gcs.refCheck, nil, newGen.hasCache, newGen.stats)
				require.NoError(t, err)
				newGen.addPendingRefsToHasCache()
				newGen.tables = ts
				newGen.memtable = nil
				newGen.mu.Unlock()
				require.True(t, newGen.hasCache.Contains(cB.Hash()))

				// Full GC swaps oldGen manifest on disk (removing B), then fails in-memory rebase!
				errRebase := errors.New("injected oldgen post-swap rebase failure")
				var failRebase atomic.Bool
				failRebase.Store(true)
				oldGen.mu.Lock()
				oldGen._testRebaseHook = func([]tableSpec) error {
					if failRebase.Load() {
						return errRebase
					}
					return nil
				}
				oldGen.mu.Unlock()

				require.NoError(t, gcs.BeginGC(ctx, func(hash.Hash) bool { return false }, chunks.GCMode_Full))
				swapErr := oldGen.swapTables(ctx, []tableSpec{{name: oldKeepAddr, chunkCount: 1}}, chunks.GCMode_Full, nil)
				require.ErrorIs(t, swapErr, errRebase)
				gcs.EndGC(chunks.GCMode_Full)

				// 1. While oldGen rebase still fails, ordinary Commit MUST fail closed.
				ok, err = gcs.Commit(ctx, cB.Hash(), cA.Hash())
				require.ErrorIs(t, err, errRebase, "Commit(B, A) must fail closed while oldGen swap reconciliation fails")
				require.False(t, ok)

				// 2. Clear the injected oldGen rebase error.
				failRebase.Store(false)
				if sub == "plain_prune_before_commit" {
					// Even if PruneTableFiles reconciles oldGen directly (clearing oldGen's
					// pendingGCSwap) before Commit runs, newGen invalidation must stay
					// pending via the swap watermark and still invalidate hasCache + novel!
					require.NoError(t, oldGen.PruneTableFiles(ctx))
					require.NoError(t, gcs.PruneTableFiles(ctx))
				}

				// 3. First Commit after oldGen reconciliation surfaces ErrGCGenerationExpired
				// because spilled C -> B was discarded.
				targetRoot := cB.Hash()
				if sub == "journaled_newgen_parent_retry_and_reopen" {
					targetRoot = cSpill.Hash()
				}
				ok, err = gcs.Commit(ctx, targetRoot, cA.Hash())
				require.ErrorIs(t, err, chunks.ErrGCGenerationExpired)
				require.False(t, ok)
				require.False(t, newGen.hasCache.Contains(cB.Hash()))

				// 4. Retrying Commit with BOTH collected child B AND spilled parent C MUST
				// fail with ErrDanglingRef (in journaled mode, C must have been truncated
				// out of the live journalWriter rather than remaining readable through
				// upstream journalChunkSource!).
				ok, err = gcs.Commit(ctx, cSpill.Hash(), cA.Hash())
				require.ErrorIs(t, err, ErrDanglingRef, "spilled parent C must not remain committable after oldGen collected B")
				require.False(t, ok)

				ok, err = gcs.Commit(ctx, cB.Hash(), cA.Hash())
				require.ErrorIs(t, err, ErrDanglingRef, "collected root B must not remain committable after oldGen reconciliation")
				require.False(t, ok)

				gotRoot, err := gcs.Root(ctx)
				require.NoError(t, err)
				require.Equal(t, cA.Hash(), gotRoot)

				require.NoError(t, gcs.Close())
				require.Equal(t, uint64(0), qNew.Usage())
				require.Equal(t, uint64(0), qOld.Usage())

				// 5. Reopen and verify full closure: root is A, A & K are readable, and
				// neither collected B nor truncated spill C was resurrected on disk.
				qNew2 := NewUnlimitedMemQuotaProvider()
				qOld2 := NewUnlimitedMemQuotaProvider()
				var newGen2 *NomsBlockStore
				if sub == "journaled_newgen_parent_retry_and_reopen" {
					newGen2, err = NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), newDir, qNew2, false, JournalParserLoggingWarningsCb)
				} else {
					newGen2, err = NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), newDir, defaultMemTableSize, 64, qNew2, false)
				}
				require.NoError(t, err)
				oldGen2, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), oldDir, defaultMemTableSize, 64, qOld2, false)
				require.NoError(t, err)
				gcs2 := NewGenerationalCS(oldGen2, newGen2, nil)

				reopenedRoot, err := gcs2.Root(ctx)
				require.NoError(t, err)
				require.Equal(t, cA.Hash(), reopenedRoot)
				gotA, err := gcs2.Get(ctx, cA.Hash())
				require.NoError(t, err)
				require.Equal(t, cA.Data(), gotA.Data())
				hasC, err := gcs2.Has(ctx, cSpill.Hash())
				require.NoError(t, err)
				require.False(t, hasC, "discarded spill C must not be resurrected after reopen")
				hasB, err := gcs2.Has(ctx, cB.Hash())
				require.NoError(t, err)
				require.False(t, hasB, "collected child B must remain absent after reopen")

				require.NoError(t, gcs2.Close())
				require.Equal(t, uint64(0), qNew2.Usage())
				require.Equal(t, uint64(0), qOld2.Usage())
			})
		}
	})

	t.Run("generational_cached_root_blocked_in_waitForGC_rechecks_oldgen_watermark", func(t *testing.T) {
		newDir := makeInitializedLocalDir(t)
		oldDir := makeInitializedLocalDir(t)
		qNew := NewUnlimitedMemQuotaProvider()
		qOld := NewUnlimitedMemQuotaProvider()

		newGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), newDir, defaultMemTableSize, 64, qNew, false)
		require.NoError(t, err)
		oldGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), oldDir, defaultMemTableSize, 64, qOld, false)
		require.NoError(t, err)
		gcs := NewGenerationalCS(oldGen, newGen, nil)

		cA := chunks.NewChunk([]byte("gen-waitgc-root-A"))
		require.NoError(t, gcs.Put(ctx, cA, noopGetAddrs))
		ok, err := gcs.Commit(ctx, cA.Hash(), hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)

		cB := chunks.NewChunk([]byte("gen-waitgc-oldgen-B"))
		cK := chunks.NewChunk([]byte("gen-waitgc-oldgen-K"))
		oldKeepBytes, oldKeepAddr, err := buildTable([][]byte{cK.Data()})
		require.NoError(t, err)
		pKeep, err := oldGen.WriteTableFile(ctx, oldKeepAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
			return io.NopCloser(bytes.NewReader(oldKeepBytes)), uint64(len(oldKeepBytes)), nil
		})
		require.NoError(t, err)
		oldBBytes, oldBAddr, err := buildTable([][]byte{cB.Data()})
		require.NoError(t, err)
		pB, err := oldGen.WriteTableFile(ctx, oldBAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
			return io.NopCloser(bytes.NewReader(oldBBytes)), uint64(len(oldBBytes)), nil
		})
		require.NoError(t, err)
		require.NoError(t, oldGen.AddTableFilesToManifest(ctx, map[string]int{
			oldKeepAddr.String(): 1,
			oldBAddr.String():    1,
		}, noopGetAddrs))
		require.NoError(t, pKeep.Close())
		require.NoError(t, pB.Close())

		// Cache B in newGen.hasCache via a no-op commit referencing B.
		newGen.mu.Lock()
		newGen.hasCache.Add(cB.Hash(), struct{}{})
		newGen.mu.Unlock()
		require.True(t, newGen.hasCache.Contains(cB.Hash()))

		// Start GC with a keeper that blocks Commit(B, A) in newGen.waitForGC AFTER
		// Commit(B, A) has already passed its initial reconcileOldGenIfNeeded!
		enteredKeeper := make(chan struct{})
		var keeperOnce sync.Once
		require.NoError(t, gcs.BeginGC(ctx, func(h hash.Hash) bool {
			if h == cB.Hash() {
				keeperOnce.Do(func() { close(enteredKeeper) })
				return true
			}
			return false
		}, chunks.GCMode_Full))

		type commitRes struct {
			ok  bool
			err error
		}
		commitDone := make(chan commitRes, 1)
		go func() {
			cOk, cErr := gcs.Commit(ctx, cB.Hash(), cA.Hash())
			commitDone <- commitRes{ok: cOk, err: cErr}
		}()

		select {
		case <-enteredKeeper:
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for Commit(B, A) to block in waitForGC")
		}

		// While Commit(B, A) waits in waitForGC, oldGen publishes a swap removing B
		// and fails its in-memory rebase; then EndGC wakes Commit(B, A).
		errRebase := errors.New("injected oldgen waitForGC rebase failure")
		var failRebase atomic.Bool
		failRebase.Store(true)
		oldGen.mu.Lock()
		oldGen._testRebaseHook = func([]tableSpec) error {
			if failRebase.Load() {
				return errRebase
			}
			return nil
		}
		oldGen.mu.Unlock()

		require.ErrorIs(t, oldGen.swapTables(ctx, []tableSpec{{name: oldKeepAddr, chunkCount: 1}}, chunks.GCMode_Full, nil), errRebase)
		gcs.EndGC(chunks.GCMode_Full)

		select {
		case res := <-commitDone:
			require.ErrorIs(t, res.err, errRebase, "Commit(B, A) waking from waitForGC must recheck oldGen watermark instead of accepting cached B")
			require.False(t, res.ok)
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for Commit(B, A) after EndGC")
		}

		// Clear rebase error: Commit(B, A) reconciles oldGen, purges newGen.hasCache,
		// and rejects collected B as ErrDanglingRef!
		failRebase.Store(false)
		ok, err = gcs.Commit(ctx, cB.Hash(), cA.Hash())
		require.ErrorIs(t, err, ErrDanglingRef)
		require.False(t, ok)
		gotRoot, err := gcs.Root(ctx)
		require.NoError(t, err)
		require.Equal(t, cA.Hash(), gotRoot)

		require.NoError(t, gcs.Close())
		require.Equal(t, uint64(0), qNew.Usage())
		require.Equal(t, uint64(0), qOld.Usage())
	})

	t.Run("journaled_uncommitted_spill_never_resurrected_on_close_or_crash_or_import", func(t *testing.T) {
		for _, closeMode := range []string{"clean_close_before_invalidation", "abrupt_crash_with_flushed_spill_and_maintenance"} {
			t.Run(closeMode, func(t *testing.T) {
				newDir := makeInitializedLocalDir(t)
				oldDir := makeInitializedLocalDir(t)
				qNew := NewUnlimitedMemQuotaProvider()
				qOld := NewUnlimitedMemQuotaProvider()

				newGen, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), newDir, qNew, false, JournalParserLoggingWarningsCb)
				require.NoError(t, err)
				oldGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), oldDir, defaultMemTableSize, 64, qOld, false)
				require.NoError(t, err)
				gcs := NewGenerationalCS(oldGen, newGen, nil)

				// Commit root A into chunk_journal, and put B + K only in oldGen.
				cA := chunks.NewChunk([]byte("journal-spill-root-A-" + closeMode))
				require.NoError(t, gcs.Put(ctx, cA, noopGetAddrs))
				ok, err := gcs.Commit(ctx, cA.Hash(), hash.Hash{})
				require.NoError(t, err)
				require.True(t, ok)

				cB := chunks.NewChunk([]byte("journal-spill-oldgen-B-" + closeMode))
				cK := chunks.NewChunk([]byte("journal-spill-oldgen-K-" + closeMode))
				oldKeepBytes, oldKeepAddr, err := buildTable([][]byte{cK.Data()})
				require.NoError(t, err)
				pKeep, err := oldGen.WriteTableFile(ctx, oldKeepAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
					return io.NopCloser(bytes.NewReader(oldKeepBytes)), uint64(len(oldKeepBytes)), nil
				})
				require.NoError(t, err)
				oldBBytes, oldBAddr, err := buildTable([][]byte{cB.Data()})
				require.NoError(t, err)
				pB, err := oldGen.WriteTableFile(ctx, oldBAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
					return io.NopCloser(bytes.NewReader(oldBBytes)), uint64(len(oldBBytes)), nil
				})
				require.NoError(t, err)
				require.NoError(t, oldGen.AddTableFilesToManifest(ctx, map[string]int{
					oldKeepAddr.String(): 1,
					oldBAddr.String():    1,
				}, noopGetAddrs))
				require.NoError(t, pKeep.Close())
				require.NoError(t, pB.Close())

				// Spill uncommitted parent C -> B into established chunk_journal.
				cSpill := chunks.NewChunk([]byte("journal-spill-parent-C-" + closeMode))
				require.NoError(t, gcs.Put(ctx, cSpill, func(chunks.Chunk) chunks.InsertAddrsCb {
					return func(ctx context.Context, addrs hash.HashSet, _ chunks.PendingRefExists) error {
						addrs.Insert(cB.Hash())
						return nil
					}
				}))
				newGen.mu.Lock()
				ts, _, err := newGen.tables.append(ctx, newGen.fatalBehavior, newGen.memtable, gcs.refCheck, nil, newGen.hasCache, newGen.stats)
				require.NoError(t, err)
				newGen.tables = ts
				newGen.memtable = nil
				newGen.mu.Unlock()

				// R15 #3: Importing a table containing D -> C against an established
				// journal MUST reject uncommitted journal child C with ErrTableFileNotFound!
				cD := chunks.NewChunk([]byte("journal-spill-import-D-" + closeMode))
				impDBytes, impDAddr, err := buildTable([][]byte{cD.Data()})
				require.NoError(t, err)
				pImpD, err := gcs.WriteTableFile(ctx, impDAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
					return io.NopCloser(bytes.NewReader(impDBytes)), uint64(len(impDBytes)), nil
				})
				require.NoError(t, err)
				err = gcs.AddTableFilesToManifest(ctx, map[string]int{impDAddr.String(): 1}, func(chunks.Chunk) chunks.InsertAddrsCb {
					return func(ctx context.Context, addrs hash.HashSet, _ chunks.PendingRefExists) error {
						addrs.Insert(cSpill.Hash())
						return nil
					}
				})
				require.ErrorIs(t, err, ErrTableFileNotFound, "table import must not accept uncommitted chunk_journal child C")
				require.NoError(t, pImpD.Close())

				if closeMode == "abrupt_crash_with_flushed_spill_and_maintenance" {
					// Flush the uncommitted spill bytes to chunk_journal on disk AND run
					// a maintenance table import (AddTableFilesToManifest) while C is
					// uncommitted: neither may write a root hash record committing C!
					cj := newGen.chunkJournal()
					require.NotNil(t, cj)
					require.NoError(t, cj.wr.flushAndSync(ctx, dherrors.FatalBehaviorError))

					cExtra := chunks.NewChunk([]byte("journal-spill-maint-extra"))
					extraBytes, extraAddr, err := buildTable([][]byte{cExtra.Data()})
					require.NoError(t, err)
					pExtra, err := gcs.WriteTableFile(ctx, extraAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
						return io.NopCloser(bytes.NewReader(extraBytes)), uint64(len(extraBytes)), nil
					})
					require.NoError(t, err)
					require.NoError(t, gcs.AddTableFilesToManifest(ctx, map[string]int{extraAddr.String(): 1}, noopGetAddrs))
					require.NoError(t, pExtra.Close())
				}

				// oldGen publishes swap removing B and fails in-memory rebase, then EndGC runs.
				errRebase := errors.New("injected oldgen reopen rebase failure")
				oldGen.mu.Lock()
				oldGen._testRebaseHook = func([]tableSpec) error { return errRebase }
				oldGen.mu.Unlock()
				require.NoError(t, gcs.BeginGC(ctx, func(hash.Hash) bool { return false }, chunks.GCMode_Full))
				require.ErrorIs(t, oldGen.swapTables(ctx, []tableSpec{{name: oldKeepAddr, chunkCount: 1}}, chunks.GCMode_Full, nil), errRebase)
				gcs.EndGC(chunks.GCMode_Full)

				// Immediately close OR simulate abrupt crash BEFORE invalidation runs!
				reopenNewDir := newDir
				reopenOldDir := oldDir
				if closeMode == "clean_close_before_invalidation" {
					require.NoError(t, gcs.Close())
					require.Equal(t, uint64(0), qNew.Usage())
					require.Equal(t, uint64(0), qOld.Usage())
				} else {
					reopenNewDir = copyStoreSnapshotWithoutClose(t, newDir)
					reopenOldDir = copyStoreSnapshotWithoutClose(t, oldDir)
					oldGen.mu.Lock()
					oldGen._testRebaseHook = nil
					oldGen.mu.Unlock()
					require.NoError(t, gcs.Close())
					require.Equal(t, uint64(0), qNew.Usage())
					require.Equal(t, uint64(0), qOld.Usage())
				}

				// Reopen fresh handle: spilled parent C MUST NOT be resurrected, and
				// Commit(C, A) MUST fail with ErrDanglingRef!
				qNew2 := NewUnlimitedMemQuotaProvider()
				qOld2 := NewUnlimitedMemQuotaProvider()
				newGen2, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), reopenNewDir, qNew2, false, JournalParserLoggingWarningsCb)
				require.NoError(t, err)
				oldGen2, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), reopenOldDir, defaultMemTableSize, 64, qOld2, false)
				require.NoError(t, err)
				gcs2 := NewGenerationalCS(oldGen2, newGen2, nil)

				hasC, err := gcs2.Has(ctx, cSpill.Hash())
				require.NoError(t, err)
				require.False(t, hasC, "%s must not resurrect uncommitted journal spill C on reopen", closeMode)

				ok, err = gcs2.Commit(ctx, cSpill.Hash(), cA.Hash())
				require.ErrorIs(t, err, ErrDanglingRef, "%s must reject Commit(C, A) after reopen", closeMode)
				require.False(t, ok)

				gotA, err := gcs2.Get(ctx, cA.Hash())
				require.NoError(t, err)
				require.Equal(t, cA.Data(), gotA.Data())

				require.NoError(t, gcs2.Close())
				require.Equal(t, uint64(0), qNew2.Usage())
				require.Equal(t, uint64(0), qOld2.Usage())
			})
		}
	})

	t.Run("generational_uncertain_newgen_commit_and_uncertain_import_with_oldgen_swap", func(t *testing.T) {
		t.Run("uncertain_newgen_commit_not_truncated_by_oldgen_swap", func(t *testing.T) {
			newDir := makeInitializedLocalDir(t)
			oldDir := makeInitializedLocalDir(t)
			qNew := NewUnlimitedMemQuotaProvider()
			qOld := NewUnlimitedMemQuotaProvider()

			newGen, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), newDir, qNew, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)
			oldGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), oldDir, defaultMemTableSize, 64, qOld, false)
			require.NoError(t, err)
			gcs := NewGenerationalCS(oldGen, newGen, nil)

			// Start with A in a compacted table (no journalAddr) and K + B in oldGen.
			cA := chunks.NewChunk([]byte("uncertain-commit-A"))
			tABytes, tAAddr, err := buildTable([][]byte{cA.Data()})
			require.NoError(t, err)
			pA, err := newGen.WriteTableFile(ctx, tAAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(tABytes)), uint64(len(tABytes)), nil
			})
			require.NoError(t, err)
			require.NoError(t, newGen.AddTableFilesToManifest(ctx, map[string]int{tAAddr.String(): 1}, noopGetAddrs))
			require.NoError(t, pA.Close())
			ok, err := gcs.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)
			require.NoError(t, newGen.swapTables(ctx, []tableSpec{{name: tAAddr, chunkCount: 1}}, chunks.GCMode_Full, nil))

			cK := chunks.NewChunk([]byte("uncertain-commit-oldgen-K"))
			oldKeepBytes, oldKeepAddr, err := buildTable([][]byte{cK.Data()})
			require.NoError(t, err)
			pKeep, err := oldGen.WriteTableFile(ctx, oldKeepAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(oldKeepBytes)), uint64(len(oldKeepBytes)), nil
			})
			require.NoError(t, err)
			require.NoError(t, oldGen.AddTableFilesToManifest(ctx, map[string]int{oldKeepAddr.String(): 1}, noopGetAddrs))
			require.NoError(t, pKeep.Close())

			// Commit fresh journal chunk X as root, failing manifest_rename dir-sync
			// AFTER backing manifest rename publishes journalAddr + root X!
			cX := chunks.NewChunk([]byte("uncertain-commit-journal-X"))
			require.NoError(t, gcs.Put(ctx, cX, noopGetAddrs))
			errDirSync := errors.New("injected uncertain commit dir-sync failure")
			setTestSyncManifestDir(t, func(d, reason string) error {
				if d == newDir && reason == "manifest_rename" {
					return errDirSync
				}
				return nil
			})
			ok, err = gcs.Commit(ctx, cX.Hash(), cA.Hash())
			require.ErrorIs(t, err, errDirSync)
			require.False(t, ok)

			// oldGen swaps BEFORE newGen reconciles!
			setTestSyncManifestDir(t, nil)
			require.NoError(t, oldGen.swapTables(ctx, []tableSpec{{name: oldKeepAddr, chunkCount: 1}}, chunks.GCMode_Full, nil))

			// Next generational Commit reconciles newGen first, MUST NOT truncate X,
			// and preserves root X + chunk X!
			ok, err = gcs.Commit(ctx, cX.Hash(), cX.Hash())
			require.NoError(t, err)
			require.True(t, ok)
			gotX, err := gcs.Get(ctx, cX.Hash())
			require.NoError(t, err)
			require.Equal(t, cX.Data(), gotX.Data())

			require.NoError(t, gcs.Close())
			require.Equal(t, uint64(0), qNew.Usage())
			require.Equal(t, uint64(0), qOld.Usage())

			// Reopen and verify root X + chunk X remain intact on disk.
			qNew2 := NewUnlimitedMemQuotaProvider()
			qOld2 := NewUnlimitedMemQuotaProvider()
			newGen2, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), newDir, qNew2, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)
			oldGen2, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), oldDir, defaultMemTableSize, 64, qOld2, false)
			require.NoError(t, err)
			gcs2 := NewGenerationalCS(oldGen2, newGen2, nil)
			gotRoot, err := gcs2.Root(ctx)
			require.NoError(t, err)
			require.Equal(t, cX.Hash(), gotRoot)
			gotX2, err := gcs2.Get(ctx, cX.Hash())
			require.NoError(t, err)
			require.Equal(t, cX.Data(), gotX2.Data())
			require.NoError(t, gcs2.Close())
			require.Equal(t, uint64(0), qNew2.Usage())
			require.Equal(t, uint64(0), qOld2.Usage())
		})

		t.Run("uncertain_maintenance_import_does_not_commit_unrelated_journal_spill", func(t *testing.T) {
			newDir := makeInitializedLocalDir(t)
			oldDir := makeInitializedLocalDir(t)
			qNew := NewUnlimitedMemQuotaProvider()
			qOld := NewUnlimitedMemQuotaProvider()

			newGen, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), newDir, qNew, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)
			oldGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), oldDir, defaultMemTableSize, 64, qOld, false)
			require.NoError(t, err)
			gcs := NewGenerationalCS(oldGen, newGen, nil)

			cA := chunks.NewChunk([]byte("uncertain-import-A"))
			require.NoError(t, gcs.Put(ctx, cA, noopGetAddrs))
			ok, err := gcs.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			cB := chunks.NewChunk([]byte("uncertain-import-oldgen-B"))
			cK := chunks.NewChunk([]byte("uncertain-import-oldgen-K"))
			oldKeepBytes, oldKeepAddr, err := buildTable([][]byte{cK.Data()})
			require.NoError(t, err)
			pKeep, err := oldGen.WriteTableFile(ctx, oldKeepAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(oldKeepBytes)), uint64(len(oldKeepBytes)), nil
			})
			require.NoError(t, err)
			oldBBytes, oldBAddr, err := buildTable([][]byte{cB.Data()})
			require.NoError(t, err)
			pB, err := oldGen.WriteTableFile(ctx, oldBAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(oldBBytes)), uint64(len(oldBBytes)), nil
			})
			require.NoError(t, err)
			require.NoError(t, oldGen.AddTableFilesToManifest(ctx, map[string]int{
				oldKeepAddr.String(): 1,
				oldBAddr.String():    1,
			}, noopGetAddrs))
			require.NoError(t, pKeep.Close())
			require.NoError(t, pB.Close())

			// Spill C -> B into live chunk_journal.
			cSpill := chunks.NewChunk([]byte("uncertain-import-spill-C"))
			require.NoError(t, gcs.Put(ctx, cSpill, func(chunks.Chunk) chunks.InsertAddrsCb {
				return func(ctx context.Context, addrs hash.HashSet, _ chunks.PendingRefExists) error {
					addrs.Insert(cB.Hash())
					return nil
				}
			}))
			newGen.mu.Lock()
			ts, _, err := newGen.tables.append(ctx, newGen.fatalBehavior, newGen.memtable, gcs.refCheck, nil, newGen.hasCache, newGen.stats)
			require.NoError(t, err)
			newGen.tables = ts
			newGen.memtable = nil
			newGen.mu.Unlock()

			// Run an unrelated maintenance table import that fails manifest_rename dir-sync.
			cImp := chunks.NewChunk([]byte("uncertain-import-unrelated-U"))
			impBytes, impAddr, err := buildTable([][]byte{cImp.Data()})
			require.NoError(t, err)
			pImp, err := gcs.WriteTableFile(ctx, impAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(impBytes)), uint64(len(impBytes)), nil
			})
			require.NoError(t, err)
			errDirSync := errors.New("injected uncertain import dir-sync failure")
			setTestSyncManifestDir(t, func(d, reason string) error {
				if d == newDir && reason == "manifest_rename" {
					return errDirSync
				}
				return nil
			})
			err = gcs.AddTableFilesToManifest(ctx, map[string]int{impAddr.String(): 1}, noopGetAddrs)
			require.ErrorIs(t, err, errDirSync)
			require.NoError(t, pImp.Close())

			// Restore dir-sync and let oldGen collect B.
			setTestSyncManifestDir(t, nil)
			require.NoError(t, oldGen.swapTables(ctx, []tableSpec{{name: oldKeepAddr, chunkCount: 1}}, chunks.GCMode_Full, nil))

			// Next Commit reconciles the uncertain maintenance import WITHOUT committing
			// spill C, then discards C and surfaces ErrGCGenerationExpired!
			ok, err = gcs.Commit(ctx, cSpill.Hash(), cA.Hash())
			require.ErrorIs(t, err, chunks.ErrGCGenerationExpired)
			require.False(t, ok)

			// Follow-up Commit(C, A) must reject C as ErrDanglingRef!
			ok, err = gcs.Commit(ctx, cSpill.Hash(), cA.Hash())
			require.ErrorIs(t, err, ErrDanglingRef)
			require.False(t, ok)

			require.NoError(t, gcs.Close())
			require.Equal(t, uint64(0), qNew.Usage())
			require.Equal(t, uint64(0), qOld.Usage())
		})
	})

	t.Run("failed_journal_discard_keeps_committed_reads_safe_and_non_panicking", func(t *testing.T) {
		dir := t.TempDir()
		jPath := filepath.Join(dir, chunkJournalName)
		wr, err := createJournalWriter(ctx, jPath)
		require.NoError(t, err)
		_, err = wr.bootstrapJournal(ctx, true, nil, nil)
		require.NoError(t, err)

		// Commit chunk A cleanly.
		cA := chunks.NewChunk([]byte("discard-safe-committed-A"))
		require.NoError(t, wr.writeCompressedChunk(ctx, dherrors.FatalBehaviorError, ChunkToCompressedChunk(cA)))
		require.NoError(t, wr.commitRootHash(ctx, dherrors.FatalBehaviorError, cA.Hash()))

		// Write uncommitted spill C and flush it past committedOff onto disk.
		cC := chunks.NewChunk([]byte("discard-safe-uncommitted-C"))
		require.NoError(t, wr.writeCompressedChunk(ctx, dherrors.FatalBehaviorError, ChunkToCompressedChunk(cC)))
		require.NoError(t, wr.flushAndSync(ctx, dherrors.FatalBehaviorError))
		require.True(t, wr.hasUncommitted())

		// Swap wr.journal.f for a read-only fd so Truncate fails in discardUncommitted!
		origF := wr.journal.f
		roF, err := os.Open(jPath)
		require.NoError(t, err)
		wr.journal.f = roF

		require.Error(t, wr.discardUncommitted(), "Truncate on read-only fd must fail")
		require.True(t, wr.hasUncommitted(), "dirtyTail must remain pending until truncation succeeds")

		// Even after failed discard, committed chunk A stays readable and discarded
		// spill C returns empty WITHOUT panicking in readAt!
		gotA, err := wr.getCompressedChunk(cA.Hash())
		require.NoError(t, err)
		require.False(t, gotA.IsEmpty())
		chunkA, err := gotA.ToChunk()
		require.NoError(t, err)
		require.Equal(t, cA.Data(), chunkA.Data())

		gotC, err := wr.getCompressedChunk(cC.Hash())
		require.NoError(t, err)
		require.True(t, gotC.IsEmpty(), "discarded spill C must not remain indexed after failed truncation")

		// Restore writable fd and verify retry completes truncation cleanly.
		wr.journal.f = origF
		require.NoError(t, roF.Close())
		require.NoError(t, wr.discardUncommitted())
		require.False(t, wr.hasUncommitted())

		require.NoError(t, wr.Close())
	})

	t.Run("journal_oldgen_serialization_snapshot_overwrite_import_prerename_and_index_failure", func(t *testing.T) {
		t.Run("oldgen_swap_serialized_with_newgen_commit_publication", func(t *testing.T) {
			newDir := makeInitializedLocalDir(t)
			oldDir := makeInitializedLocalDir(t)
			qNew := NewUnlimitedMemQuotaProvider()
			qOld := NewUnlimitedMemQuotaProvider()

			newGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), newDir, defaultMemTableSize, 64, qNew, false)
			require.NoError(t, err)
			oldGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), oldDir, defaultMemTableSize, 64, qOld, false)
			require.NoError(t, err)
			gcs := NewGenerationalCS(oldGen, newGen, nil)

			cA := chunks.NewChunk([]byte("ser-root-A"))
			require.NoError(t, gcs.Put(ctx, cA, noopGetAddrs))
			ok, err := gcs.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			cB := chunks.NewChunk([]byte("ser-oldgen-B"))
			cK := chunks.NewChunk([]byte("ser-oldgen-K"))
			oldKeepBytes, oldKeepAddr, err := buildTable([][]byte{cK.Data()})
			require.NoError(t, err)
			pKeep, err := oldGen.WriteTableFile(ctx, oldKeepAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(oldKeepBytes)), uint64(len(oldKeepBytes)), nil
			})
			require.NoError(t, err)
			oldBBytes, oldBAddr, err := buildTable([][]byte{cB.Data()})
			require.NoError(t, err)
			pB, err := oldGen.WriteTableFile(ctx, oldBAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(oldBBytes)), uint64(len(oldBBytes)), nil
			})
			require.NoError(t, err)
			require.NoError(t, oldGen.AddTableFilesToManifest(ctx, map[string]int{
				oldKeepAddr.String(): 1,
				oldBAddr.String():    1,
			}, noopGetAddrs))
			require.NoError(t, pKeep.Close())
			require.NoError(t, pB.Close())

			newGen.mu.Lock()
			newGen.hasCache.Add(cB.Hash(), struct{}{})
			newGen.mu.Unlock()

			// Pause Commit(B, A) inside newGen manifest publication while holding oldGen.swapMu.RLock().
			inPublish := make(chan struct{})
			releasePublish := make(chan struct{})
			var once sync.Once
			setTestSyncManifestDir(t, func(d, reason string) error {
				if d == newDir && reason == "manifest_rename" {
					once.Do(func() {
						close(inPublish)
						<-releasePublish
					})
				}
				return nil
			})

			commitDone := make(chan error, 1)
			go func() {
				_, cerr := gcs.Commit(ctx, cB.Hash(), cA.Hash())
				commitDone <- cerr
			}()

			select {
			case <-inPublish:
			case <-time.After(10 * time.Second):
				t.Fatal("timed out waiting for Commit(B, A) manifest publication")
			}

			// Launch oldGen.swapTables while Commit(B, A) is mid-publication:
			// oldGen.swapMu MUST block swapTables until Commit(B, A) finishes publishing!
			swapDone := make(chan error, 1)
			go func() {
				swapDone <- oldGen.swapTables(ctx, []tableSpec{{name: oldKeepAddr, chunkCount: 1}}, chunks.GCMode_Full, nil)
			}()

			select {
			case serr := <-swapDone:
				t.Fatalf("oldGen.swapTables must block behind newGen commit publication; finished early with %v", serr)
			case <-time.After(100 * time.Millisecond):
			}

			close(releasePublish)
			setTestSyncManifestDir(t, nil)
			require.NoError(t, <-commitDone)
			require.NoError(t, <-swapDone)

			require.NoError(t, gcs.Close())
			require.Equal(t, uint64(0), qNew.Usage())
			require.Equal(t, uint64(0), qOld.Usage())
		})

		t.Run("journal_snapshot_exports_only_committed_prefix", func(t *testing.T) {
			dir := t.TempDir()
			jPath := filepath.Join(dir, chunkJournalName)
			wr, err := createJournalWriter(ctx, jPath)
			require.NoError(t, err)
			_, err = wr.bootstrapJournal(ctx, true, nil, nil)
			require.NoError(t, err)

			cA := chunks.NewChunk([]byte("snap-committed-A"))
			require.NoError(t, wr.writeCompressedChunk(ctx, dherrors.FatalBehaviorError, ChunkToCompressedChunk(cA)))
			require.NoError(t, wr.commitRootHash(ctx, dherrors.FatalBehaviorError, cA.Hash()))
			committedLen := wr.committedOff

			// Spill uncommitted C and even flush it to disk past committedOff.
			cC := chunks.NewChunk([]byte("snap-uncommitted-C"))
			require.NoError(t, wr.writeCompressedChunk(ctx, dherrors.FatalBehaviorError, ChunkToCompressedChunk(cC)))
			require.NoError(t, wr.flushAndSync(ctx, dherrors.FatalBehaviorError))

			rdr, sz, err := journalChunkSource{journal: wr}.reader(ctx, dherrors.FatalBehaviorError)
			require.NoError(t, err)
			require.Equal(t, uint64(committedLen), sz, "journalChunkSource.reader must export ONLY committed prefix [0, committedOff)")
			raw, err := io.ReadAll(rdr)
			require.NoError(t, err)
			require.NoError(t, rdr.Close())
			require.Equal(t, int(committedLen), len(raw))

			// Parse snapshot bytes: must contain committed A and MUST NOT contain spilled C.
			seen := make(hash.HashSet)
			_, _, _, err = processJournalRecordsReader(ctx, bytes.NewReader(raw), 0, func(_ int64, r journalRec) error {
				if r.kind == chunkJournalRecKind {
					seen.Insert(r.address)
				}
				return nil
			}, nil)
			if err != io.EOF {
				require.NoError(t, err)
			}
			require.True(t, seen.Has(cA.Hash()))
			require.False(t, seen.Has(cC.Hash()), "journal snapshot must not export uncommitted spill C")

			require.NoError(t, wr.Close())
		})

		t.Run("overwrite_store_manifest_root_change_discards_uncommitted_spill", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)

			cA := chunks.NewChunk([]byte("overwrite-root-A"))
			require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
			ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			cA2 := chunks.NewChunk([]byte("overwrite-root-A2"))
			require.NoError(t, st.Put(ctx, cA2, noopGetAddrs))
			ok, err = st.Commit(ctx, cA2.Hash(), cA.Hash())
			require.NoError(t, err)
			require.True(t, ok)

			// Spill uncommitted chunk C into live chunk_journal.
			cC := chunks.NewChunk([]byte("overwrite-uncommitted-C"))
			require.NoError(t, st.Put(ctx, cC, noopGetAddrs))
			st.mu.Lock()
			ts, _, err := st.tables.append(ctx, st.fatalBehavior, st.memtable, st.refCheck, nil, st.hasCache, st.stats)
			require.NoError(t, err)
			st.tables = ts
			st.memtable = nil
			specsMap := make(map[hash.Hash]uint32, len(st.upstream.specs))
			for _, s := range st.upstream.specs {
				specsMap[s.name] = s.chunkCount
			}
			st.mu.Unlock()

			// OverwriteStoreManifest selects earlier durable root A while retaining specs:
			// MUST discard uncommitted spill C rather than committing it!
			require.NoError(t, OverwriteStoreManifest(ctx, st, cA.Hash(), specsMap, nil))
			require.NoError(t, st.Rebase(ctx))
			hasC, err := st.Has(ctx, cC.Hash())
			require.NoError(t, err)
			require.False(t, hasC, "OverwriteStoreManifest root change must discard uncommitted spill C")
			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())

			q2 := NewUnlimitedMemQuotaProvider()
			st2, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q2, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)
			hasC2, err := st2.Has(ctx, cC.Hash())
			require.NoError(t, err)
			require.False(t, hasC2, "OverwriteStoreManifest must not persist uncommitted spill C across reopen")
			gotRoot, err := st2.Root(ctx)
			require.NoError(t, err)
			require.Equal(t, cA.Hash(), gotRoot)
			require.NoError(t, st2.Close())
			require.Equal(t, uint64(0), q2.Usage())
		})

		t.Run("import_including_journalAddr_still_rejects_uncommitted_journal_child", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)

			cA := chunks.NewChunk([]byte("imp-jaddr-root-A"))
			require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
			ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			// Spill uncommitted child C into live chunk_journal.
			cC := chunks.NewChunk([]byte("imp-jaddr-uncommitted-C"))
			require.NoError(t, st.Put(ctx, cC, noopGetAddrs))
			st.mu.Lock()
			ts, _, err := st.tables.append(ctx, st.fatalBehavior, st.memtable, st.refCheck, nil, st.hasCache, st.stats)
			require.NoError(t, err)
			st.tables = ts
			st.memtable = nil
			st.mu.Unlock()

			// Import D -> C while ALSO listing journalAddr in fileIdToNumChunks:
			// both upstreamHasMany and incoming css fallback must restrict journal
			// lookups to committed records and reject uncommitted child C!
			cD := chunks.NewChunk([]byte("imp-jaddr-parent-D"))
			impBytes, impAddr, err := buildTable([][]byte{cD.Data()})
			require.NoError(t, err)
			pImp, err := st.WriteTableFile(ctx, impAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(impBytes)), uint64(len(impBytes)), nil
			})
			require.NoError(t, err)

			err = st.AddTableFilesToManifest(ctx, map[string]int{
				impAddr.String():     1,
				journalAddr.String(): 2,
			}, func(c chunks.Chunk) chunks.InsertAddrsCb {
				return func(ctx context.Context, addrs hash.HashSet, _ chunks.PendingRefExists) error {
					if c.Hash() == cD.Hash() {
						addrs.Insert(cC.Hash())
					}
					return nil
				}
			})
			require.ErrorIs(t, err, ErrTableFileNotFound, "incoming journalAddr source must not satisfy uncommitted child C")
			require.NoError(t, pImp.Close())

			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("prerename_failure_on_empty_root_commit_preserves_acknowledged_journal_root_B", func(t *testing.T) {
			if runtime.GOOS == "windows" {
				t.Skip("chmod 0555 directory write restriction is POSIX-only")
			}
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)

			// Commit A (persisted to backing manifest with journalAddr), then
			// journal-only commit B (backing manifest stays at A, journal is at B).
			cA := chunks.NewChunk([]byte("prerename-empty-A"))
			require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
			ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			cB := chunks.NewChunk([]byte("prerename-empty-B"))
			require.NoError(t, st.Put(ctx, cB, noopGetAddrs))
			ok, err = st.Commit(ctx, cB.Hash(), cA.Hash())
			require.NoError(t, err)
			require.True(t, ok)

			// Make nomsDir read-only so backing manifest CreateTemp fails BEFORE rename!
			require.NoError(t, os.Chmod(nomsDir, 0o555))
			t.Cleanup(func() { _ = os.Chmod(nomsDir, 0o755) })
			ok, err = st.Commit(ctx, hash.Hash{}, cB.Hash())
			require.Error(t, err)
			require.False(t, ok)
			require.NoError(t, os.Chmod(nomsDir, 0o755))

			// Rebase/reconcile on the same handle MUST preserve acknowledged root B (NOT roll back to A)!
			require.NoError(t, st.Rebase(ctx))
			gotRoot, err := st.Root(ctx)
			require.NoError(t, err)
			require.Equal(t, cB.Hash(), gotRoot, "pre-rename failure on Commit(empty, B) must not roll back acknowledged root B to A")

			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())

			q2 := NewUnlimitedMemQuotaProvider()
			st2, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q2, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)
			gotRoot2, err := st2.Root(ctx)
			require.NoError(t, err)
			require.Equal(t, cB.Hash(), gotRoot2, "reopen after pre-rename empty-root failure must keep acknowledged root B")
			require.NoError(t, st2.Close())
			require.Equal(t, uint64(0), q2.Usage())
		})

		t.Run("prerename_failure_on_first_journal_commit_detaches_novel_before_retiring_writer", func(t *testing.T) {
			if runtime.GOOS == "windows" {
				t.Skip("chmod 0555 directory write restriction is POSIX-only")
			}
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)

			// Establish compacted root A with NO journalAddr in backing manifest.
			cA := chunks.NewChunk([]byte("first-prerename-A"))
			tABytes, tAAddr, err := buildTable([][]byte{cA.Data()})
			require.NoError(t, err)
			pA, err := st.WriteTableFile(ctx, tAAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(tABytes)), uint64(len(tABytes)), nil
			})
			require.NoError(t, err)
			require.NoError(t, st.AddTableFilesToManifest(ctx, map[string]int{tAAddr.String(): 1}, noopGetAddrs))
			require.NoError(t, pA.Close())
			ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)
			require.NoError(t, st.swapTables(ctx, []tableSpec{{name: tAAddr, chunkCount: 1}}, chunks.GCMode_Full, nil))

			// First journal-backed Commit(X, A): after table_rename dir-sync passes,
			// make nomsDir read-only so backing flush fails BEFORE rename!
			cX := chunks.NewChunk([]byte("first-prerename-X"))
			require.NoError(t, st.Put(ctx, cX, noopGetAddrs))
			t.Cleanup(func() { _ = os.Chmod(nomsDir, 0o755) })
			var chmodOnce sync.Once
			setTestSyncManifestDir(t, func(d, reason string) error {
				if d == nomsDir && reason == "table_rename" {
					chmodOnce.Do(func() {
						_ = os.Chmod(nomsDir, 0o555)
					})
				}
				return nil
			})
			ok, err = st.Commit(ctx, cX.Hash(), cA.Hash())
			require.Error(t, err)
			require.False(t, ok)
			setTestSyncManifestDir(t, nil)
			require.NoError(t, os.Chmod(nomsDir, 0o755))

			// Reconcile via Rebase: retires j.wr, detaches tables.novel, purges hasCache.
			// Get(X) MUST cleanly return EmptyChunk without reading a closed writer!
			require.NoError(t, st.Rebase(ctx))
			gotX, err := st.Get(ctx, cX.Hash())
			require.NoError(t, err, "Get(X) after retiring pre-rename failed writer must not read closed fd")
			require.True(t, gotX.IsEmpty())
			gotA, err := st.Get(ctx, cA.Hash())
			require.NoError(t, err)
			require.Equal(t, cA.Data(), gotA.Data())

			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("index_write_failure_during_commitRootHash_still_advances_committedOff", func(t *testing.T) {
			dir := t.TempDir()
			jPath := filepath.Join(dir, chunkJournalName)
			wr, err := createJournalWriter(ctx, jPath)
			require.NoError(t, err)
			_, err = wr.bootstrapJournal(ctx, true, nil, nil)
			require.NoError(t, err)

			cA := chunks.NewChunk([]byte("idx-fail-committed-A"))
			require.NoError(t, wr.writeCompressedChunk(ctx, dherrors.FatalBehaviorError, ChunkToCompressedChunk(cA)))

			// Force wr.indexWriter flush failure on commitRootHash by shrinking buffer
			// and swapping wr.index to a read-only fd.
			idxPath := filepath.Join(dir, journalIndexFileName)
			origIdx := wr.index
			roIdx, err := os.Open(idxPath)
			require.NoError(t, err)
			wr.index = roIdx
			wr.indexWriter = bufio.NewWriterSize(roIdx, 1)

			err = wr.commitRootHash(ctx, dherrors.FatalBehaviorError, cA.Hash())
			require.Error(t, err, "auxiliary index write failure must surface")

			// Restore writable index and verify committedOff advanced atomically with
			// wr.ranges so a subsequent discardUncommitted() does NOT truncate A!
			wr.index = origIdx
			wr.indexWriter = bufio.NewWriterSize(origIdx, journalIndexDefaultMaxNovel)
			require.NoError(t, roIdx.Close())

			require.Equal(t, wr.offset(), wr.committedOff, "committedOff must advance with ranges.novel before fallible index I/O")
			require.NoError(t, wr.discardUncommitted())

			gotA, err := wr.getCompressedChunk(cA.Hash())
			require.NoError(t, err)
			require.False(t, gotA.IsEmpty())
			chunkA, err := gotA.ToChunk()
			require.NoError(t, err)
			require.Equal(t, cA.Data(), chunkA.Data())

			require.NoError(t, wr.Close())
		})

		t.Run("oldgen_appendix_replacement_serialized_with_newgen_commit", func(t *testing.T) {
			newDir := makeInitializedLocalDir(t)
			oldDir := t.TempDir()
			qNew := NewUnlimitedMemQuotaProvider()
			qOld := NewUnlimitedMemQuotaProvider()

			newGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), newDir, defaultMemTableSize, 64, qNew, false)
			require.NoError(t, err)
			// Use an appendix-persisting manifest for oldGen (fileManifest v5 does not
			// serialize appendix specs separately on disk) with a real fsTablePersister.
			oldGen, err := newNomsBlockStore(ctx, types.Format_DOLT.VersionString(), &fakeManifest{}, newFSTablePersister(oldDir, qOld, false), qOld, inlineConjoiner{maxTables: 64}, defaultMemTableSize)
			require.NoError(t, err)
			gcs := NewGenerationalCS(oldGen, newGen, nil)

			cA := chunks.NewChunk([]byte("app-ser-root-A"))
			require.NoError(t, gcs.Put(ctx, cA, noopGetAddrs))
			ok, err := gcs.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			// Put B in an oldGen appendix table and K in a regular oldGen table.
			cB := chunks.NewChunk([]byte("app-ser-oldgen-B"))
			cK := chunks.NewChunk([]byte("app-ser-oldgen-K"))
			oldBBytes, oldBAddr, err := buildTable([][]byte{cB.Data()})
			require.NoError(t, err)
			pB, err := oldGen.WriteTableFile(ctx, oldBAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(oldBBytes)), uint64(len(oldBBytes)), nil
			})
			require.NoError(t, err)
			_, err = oldGen.UpdateManifestWithAppendix(ctx, map[hash.Hash]uint32{oldBAddr: 1}, ManifestAppendixOption_Set)
			require.NoError(t, err)
			require.NoError(t, pB.Close())

			oldKBytes, oldKAddr, err := buildTable([][]byte{cK.Data()})
			require.NoError(t, err)
			pK, err := oldGen.WriteTableFile(ctx, oldKAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(oldKBytes)), uint64(len(oldKBytes)), nil
			})
			require.NoError(t, err)
			require.NoError(t, oldGen.AddTableFilesToManifest(ctx, map[string]int{oldKAddr.String(): 1}, noopGetAddrs))
			require.NoError(t, pK.Close())

			newGen.mu.Lock()
			newGen.hasCache.Add(cB.Hash(), struct{}{})
			newGen.mu.Unlock()

			// Pause Commit(B, A) mid-publication and launch UpdateManifestWithAppendix(..., Set)
			// removing appendix table B: it MUST block on oldGen.swapMu until Commit finishes.
			inPublish := make(chan struct{})
			releasePublish := make(chan struct{})
			var once sync.Once
			setTestSyncManifestDir(t, func(d, reason string) error {
				if d == newDir && reason == "manifest_rename" {
					once.Do(func() {
						close(inPublish)
						<-releasePublish
					})
				}
				return nil
			})

			commitDone := make(chan error, 1)
			go func() {
				_, cerr := gcs.Commit(ctx, cB.Hash(), cA.Hash())
				commitDone <- cerr
			}()

			select {
			case <-inPublish:
			case <-time.After(10 * time.Second):
				t.Fatal("timed out waiting for Commit(B, A) manifest publication")
			}

			appDone := make(chan error, 1)
			go func() {
				_, aerr := oldGen.UpdateManifestWithAppendix(ctx, nil, ManifestAppendixOption_Set)
				appDone <- aerr
			}()

			select {
			case aerr := <-appDone:
				t.Fatalf("oldGen appendix removal must block behind newGen commit publication; finished early with %v", aerr)
			case <-time.After(100 * time.Millisecond):
			}

			close(releasePublish)
			setTestSyncManifestDir(t, nil)
			require.NoError(t, <-commitDone)
			require.NoError(t, <-appDone)

			// After appendix removal completed, a subsequent Commit(B, A) must notice
			// oldGen's bumped swap watermark and reject B as ErrDanglingRef!
			ok, err = gcs.Commit(ctx, cA.Hash(), cB.Hash())
			require.NoError(t, err)
			require.True(t, ok)
			ok, err = gcs.Commit(ctx, cB.Hash(), cA.Hash())
			require.ErrorIs(t, err, ErrDanglingRef)
			require.False(t, ok)

			require.NoError(t, gcs.Close())
			require.Equal(t, uint64(0), qNew.Usage())
			require.Equal(t, uint64(0), qOld.Usage())
		})

		t.Run("oldgen_overwrite_store_manifest_serialized_and_invalidates_newgen", func(t *testing.T) {
			newDir := makeInitializedLocalDir(t)
			oldDir := makeInitializedLocalDir(t)
			qNew := NewUnlimitedMemQuotaProvider()
			qOld := NewUnlimitedMemQuotaProvider()

			newGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), newDir, defaultMemTableSize, 64, qNew, false)
			require.NoError(t, err)
			oldGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), oldDir, defaultMemTableSize, 64, qOld, false)
			require.NoError(t, err)
			gcs := NewGenerationalCS(oldGen, newGen, nil)

			cA := chunks.NewChunk([]byte("ovr-ser-root-A"))
			require.NoError(t, gcs.Put(ctx, cA, noopGetAddrs))
			ok, err := gcs.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			cB := chunks.NewChunk([]byte("ovr-ser-oldgen-B"))
			cK := chunks.NewChunk([]byte("ovr-ser-oldgen-K"))
			oldBBytes, oldBAddr, err := buildTable([][]byte{cB.Data()})
			require.NoError(t, err)
			pB, err := oldGen.WriteTableFile(ctx, oldBAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(oldBBytes)), uint64(len(oldBBytes)), nil
			})
			require.NoError(t, err)
			require.NoError(t, oldGen.AddTableFilesToManifest(ctx, map[string]int{oldBAddr.String(): 1}, noopGetAddrs))
			require.NoError(t, pB.Close())

			oldKBytes, oldKAddr, err := buildTable([][]byte{cK.Data()})
			require.NoError(t, err)
			pK, err := oldGen.WriteTableFile(ctx, oldKAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(oldKBytes)), uint64(len(oldKBytes)), nil
			})
			require.NoError(t, err)
			require.NoError(t, oldGen.AddTableFilesToManifest(ctx, map[string]int{oldKAddr.String(): 1}, noopGetAddrs))
			require.NoError(t, pK.Close())

			newGen.mu.Lock()
			newGen.hasCache.Add(cB.Hash(), struct{}{})
			newGen.mu.Unlock()

			inPublish := make(chan struct{})
			releasePublish := make(chan struct{})
			var once sync.Once
			setTestSyncManifestDir(t, func(d, reason string) error {
				if d == newDir && reason == "manifest_rename" {
					once.Do(func() {
						close(inPublish)
						<-releasePublish
					})
				}
				return nil
			})

			commitDone := make(chan error, 1)
			go func() {
				_, cerr := gcs.Commit(ctx, cB.Hash(), cA.Hash())
				commitDone <- cerr
			}()

			select {
			case <-inPublish:
			case <-time.After(10 * time.Second):
				t.Fatal("timed out waiting for Commit(B, A) manifest publication")
			}

			ovrDone := make(chan error, 1)
			go func() {
				ovrDone <- OverwriteStoreManifest(ctx, oldGen, hash.Hash{}, map[hash.Hash]uint32{oldKAddr: 1}, nil)
			}()

			select {
			case oerr := <-ovrDone:
				t.Fatalf("oldGen OverwriteStoreManifest must block behind newGen commit publication; finished early with %v", oerr)
			case <-time.After(100 * time.Millisecond):
			}

			close(releasePublish)
			setTestSyncManifestDir(t, nil)
			require.NoError(t, <-commitDone)
			require.NoError(t, <-ovrDone)

			// Even without an explicit oldGen.Rebase(), gcs.Commit must reconcile
			// oldGen's stale tables and reject B as ErrDanglingRef.
			ok, err = gcs.Commit(ctx, cA.Hash(), cB.Hash())
			require.NoError(t, err)
			require.True(t, ok)
			ok, err = gcs.Commit(ctx, cB.Hash(), cA.Hash())
			require.ErrorIs(t, err, ErrDanglingRef)
			require.False(t, ok)

			require.NoError(t, gcs.Close())
			require.Equal(t, uint64(0), qNew.Usage())
			require.Equal(t, uint64(0), qOld.Usage())
		})

		t.Run("sources_journal_tablefile_pinned_to_snapshot_point_and_file_identity", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)

			cA := chunks.NewChunk([]byte("src-pin-root-A"))
			require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
			ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			// Capture Sources() at root A.
			sourcesA, err := st.Sources(ctx)
			require.NoError(t, err)
			var jFileA chunks.TableFile
			for _, tf := range sourcesA.TableFiles {
				if tf.FileID() == journalAddr.String() {
					jFileA = tf
				}
			}
			require.NotNil(t, jFileA)

			// Afterward import B and commit C -> B into the live journal.
			cB := chunks.NewChunk([]byte("src-pin-table-B"))
			tBBytes, tBAddr, err := buildTable([][]byte{cB.Data()})
			require.NoError(t, err)
			pB, err := st.WriteTableFile(ctx, tBAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(tBBytes)), uint64(len(tBBytes)), nil
			})
			require.NoError(t, err)
			require.NoError(t, st.AddTableFilesToManifest(ctx, map[string]int{tBAddr.String(): 1}, noopGetAddrs))
			require.NoError(t, pB.Close())

			cC := chunks.NewChunk([]byte("src-pin-journal-C"))
			require.NoError(t, st.Put(ctx, cC, func(chunks.Chunk) chunks.InsertAddrsCb {
				return func(ctx context.Context, addrs hash.HashSet, _ chunks.PendingRefExists) error {
					addrs.Insert(cB.Hash())
					return nil
				}
			}))
			ok, err = st.Commit(ctx, cC.Hash(), cA.Hash())
			require.NoError(t, err)
			require.True(t, ok)

			// Opening jFileA captured at root A MUST export ONLY up to root A (NOT C)!
			rdr, sz, err := jFileA.Open(ctx)
			require.NoError(t, err)
			raw, err := io.ReadAll(rdr)
			require.NoError(t, err)
			require.NoError(t, rdr.Close())
			require.Equal(t, int(sz), len(raw))

			seen := make(hash.HashSet)
			_, _, _, err = processJournalRecordsReader(ctx, bytes.NewReader(raw), 0, func(_ int64, r journalRec) error {
				if r.kind == chunkJournalRecKind {
					seen.Insert(r.address)
				}
				return nil
			}, nil)
			if err != io.EOF {
				require.NoError(t, err)
			}
			require.True(t, seen.Has(cA.Hash()))
			require.False(t, seen.Has(cC.Hash()), "Sources() journal TableFile must stay pinned to its captured boundary and omit later commit C")

			// Now let GC retire and recreate chunk_journal: opening jFileA MUST fail
			// rather than applying the retired committedOff to the replacement file!
			require.NoError(t, st.swapTables(ctx, []tableSpec{{name: tBAddr, chunkCount: 1}}, chunks.GCMode_Full, nil))
			cNew := chunks.NewChunk([]byte("src-pin-recreated-journal"))
			require.NoError(t, st.Put(ctx, cNew, noopGetAddrs))
			ok, err = st.Commit(ctx, cNew.Hash(), cC.Hash())
			require.NoError(t, err)
			require.True(t, ok)

			_, _, err = jFileA.Open(ctx)
			require.Error(t, err, "opening retired Sources() journal TableFile after GC recreation must fail")

			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("overwrite_store_manifest_purges_cached_discarded_spill", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)

			cA := chunks.NewChunk([]byte("ow-cache-A"))
			require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
			ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			cA2 := chunks.NewChunk([]byte("ow-cache-A2"))
			require.NoError(t, st.Put(ctx, cA2, noopGetAddrs))
			ok, err = st.Commit(ctx, cA2.Hash(), cA.Hash())
			require.NoError(t, err)
			require.True(t, ok)

			// Spill C and parent P -> C so spilling caches C in st.hasCache.
			cC := chunks.NewChunk([]byte("ow-cache-spill-C"))
			cP := chunks.NewChunk([]byte("ow-cache-spill-P"))
			require.NoError(t, st.Put(ctx, cC, noopGetAddrs))
			require.NoError(t, st.Put(ctx, cP, func(chunks.Chunk) chunks.InsertAddrsCb {
				return func(ctx context.Context, addrs hash.HashSet, _ chunks.PendingRefExists) error {
					addrs.Insert(cC.Hash())
					return nil
				}
			}))
			st.mu.Lock()
			ts, _, err := st.tables.append(ctx, st.fatalBehavior, st.memtable, st.refCheck, nil, st.hasCache, st.stats)
			require.NoError(t, err)
			st.addPendingRefsToHasCache()
			st.tables = ts
			st.memtable = nil
			specsMap := make(map[hash.Hash]uint32, len(st.upstream.specs))
			for _, s := range st.upstream.specs {
				specsMap[s.name] = s.chunkCount
			}
			st.mu.Unlock()
			require.True(t, st.hasCache.Contains(cC.Hash()))

			// Overwrite root back to A with unchanged specs, then rebase:
			// hasCache MUST be purged so Commit(C, A) cannot publish discarded C!
			require.NoError(t, OverwriteStoreManifest(ctx, st, cA.Hash(), specsMap, nil))
			require.False(t, st.hasCache.Contains(cC.Hash()))
			require.NoError(t, st.Rebase(ctx))

			ok, err = st.Commit(ctx, cC.Hash(), cA.Hash())
			require.ErrorIs(t, err, chunks.ErrGCGenerationExpired)
			require.False(t, ok)

			ok, err = st.Commit(ctx, cC.Hash(), cA.Hash())
			require.ErrorIs(t, err, ErrDanglingRef)
			require.False(t, ok)

			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("import_listing_journalAddr_does_not_deadlock_with_commit_or_panic_on_gc_retire", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)

			cA := chunks.NewChunk([]byte("jimp-race-A"))
			require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
			ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			cD := chunks.NewChunk([]byte("jimp-race-D"))
			impBytes, impAddr, err := buildTable([][]byte{cD.Data()})
			require.NoError(t, err)
			pImp, err := st.WriteTableFile(ctx, impAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(impBytes)), uint64(len(impBytes)), nil
			})
			require.NoError(t, err)

			// 1. Inside iterateAllChunks callback for journalAddr, run a concurrent Commit
			// (acquiring nbs.mu -> wr.lock): MUST NOT deadlock because journalChunkSource.iterateAllChunks
			// streams from an unlocked snapshot fd!
			var commitTriggered sync.Once
			var commitErr error
			cConcurrent := chunks.NewChunk([]byte("jimp-race-concurrent"))
			err = st.AddTableFilesToManifest(ctx, map[string]int{
				impAddr.String():     1,
				journalAddr.String(): 1,
			}, func(c chunks.Chunk) chunks.InsertAddrsCb {
				return func(ctx context.Context, addrs hash.HashSet, _ chunks.PendingRefExists) error {
					if c.Hash() == cA.Hash() {
						commitTriggered.Do(func() {
							if perr := st.Put(ctx, cConcurrent, noopGetAddrs); perr != nil {
								commitErr = perr
								return
							}
							_, commitErr = st.Commit(ctx, cConcurrent.Hash(), cA.Hash())
						})
					}
					return nil
				}
			})
			require.NoError(t, err)
			require.NoError(t, commitErr)
			require.NoError(t, pImp.Close())

			// 2. Clone journalChunkSource, let GC retire/close the underlying journalWriter,
			// then call iterateAllChunks: MUST return a clean error rather than nil-panicking!
			st.mu.RLock()
			var jSrc chunkSource
			for _, src := range st.tables.upstream {
				if src.hash() == journalAddr {
					jSrc, err = src.clone()
					require.NoError(t, err)
				}
			}
			st.mu.RUnlock()
			require.NotNil(t, jSrc)

			compactedBytes, compactedAddr, err := buildTable([][]byte{cConcurrent.Data()})
			require.NoError(t, err)
			pComp, err := st.WriteTableFile(ctx, compactedAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(compactedBytes)), uint64(len(compactedBytes)), nil
			})
			require.NoError(t, err)
			require.NoError(t, st.swapTables(ctx, []tableSpec{{name: compactedAddr, chunkCount: 1}}, chunks.GCMode_Full, nil))
			require.NoError(t, pComp.Close())

			err = jSrc.iterateAllChunks(ctx, func(chunks.Chunk) {}, st.stats)
			require.Error(t, err, "iterating a retired journalChunkSource after GC must return error without panicking")

			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("failed_journal_root_write_after_backing_empty_root_still_reconciles_to_empty", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)

			cA := chunks.NewChunk([]byte("failed-empty-root-A"))
			require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
			ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			cB := chunks.NewChunk([]byte("failed-empty-root-B"))
			require.NoError(t, st.Put(ctx, cB, noopGetAddrs))
			ok, err = st.Commit(ctx, cB.Hash(), cA.Hash())
			require.NoError(t, err)
			require.True(t, ok)

			// Swap wr.journal.f to read-only so backing manifest publishes empty root
			// FIRST and then j.wr.commitRootHash(empty) FAILS!
			cj := st.chunkJournal()
			require.NotNil(t, cj)
			origF := cj.wr.journal.f
			roF, err := os.Open(cj.wr.path)
			require.NoError(t, err)
			cj.wr.journal.f = roF

			ok, err = st.Commit(ctx, hash.Hash{}, cB.Hash())
			require.Error(t, err)
			require.False(t, ok)

			// Restore writable fd: wr.lastRoot() MUST still be B (not empty), so
			// reconcileBackingManifest actually writes and syncs empty root to disk!
			cj.wr.journal.f = origF
			require.NoError(t, roF.Close())
			require.Equal(t, cB.Hash(), cj.wr.lastRoot(), "failed commitRootHash must not advance wr.currentRoot before syncData")

			require.NoError(t, st.Rebase(ctx))
			gotRoot, err := st.Root(ctx)
			require.NoError(t, err)
			require.Equal(t, hash.Hash{}, gotRoot)
			require.Equal(t, hash.Hash{}, cj.wr.lastRoot())

			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())

			// Reopen must stay at empty root (NOT resurrect B!).
			q2 := NewUnlimitedMemQuotaProvider()
			st2, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q2, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)
			gotRoot2, err := st2.Root(ctx)
			require.NoError(t, err)
			require.Equal(t, hash.Hash{}, gotRoot2, "reopen after reconciled empty-root commit must not restore B")
			require.NoError(t, st2.Close())
			require.Equal(t, uint64(0), q2.Usage())
		})

		t.Run("index_error_on_first_journal_commit_retires_writer_before_oldgen_collection", func(t *testing.T) {
			newDir := makeInitializedLocalDir(t)
			oldDir := makeInitializedLocalDir(t)
			qNew := NewUnlimitedMemQuotaProvider()
			qOld := NewUnlimitedMemQuotaProvider()

			newGen, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), newDir, qNew, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)
			oldGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), oldDir, defaultMemTableSize, 64, qOld, false)
			require.NoError(t, err)
			gcs := NewGenerationalCS(oldGen, newGen, nil)

			// Compacted root A in newGen (no journalAddr), child B + keep K in oldGen.
			cA := chunks.NewChunk([]byte("idx-first-A"))
			tABytes, tAAddr, err := buildTable([][]byte{cA.Data()})
			require.NoError(t, err)
			pA, err := newGen.WriteTableFile(ctx, tAAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(tABytes)), uint64(len(tABytes)), nil
			})
			require.NoError(t, err)
			require.NoError(t, newGen.AddTableFilesToManifest(ctx, map[string]int{tAAddr.String(): 1}, noopGetAddrs))
			require.NoError(t, pA.Close())
			ok, err := gcs.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)
			require.NoError(t, newGen.swapTables(ctx, []tableSpec{{name: tAAddr, chunkCount: 1}}, chunks.GCMode_Full, nil))

			cB := chunks.NewChunk([]byte("idx-first-oldgen-B"))
			cK := chunks.NewChunk([]byte("idx-first-oldgen-K"))
			oldKeepBytes, oldKeepAddr, err := buildTable([][]byte{cK.Data()})
			require.NoError(t, err)
			pKeep, err := oldGen.WriteTableFile(ctx, oldKeepAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(oldKeepBytes)), uint64(len(oldKeepBytes)), nil
			})
			require.NoError(t, err)
			oldBBytes, oldBAddr, err := buildTable([][]byte{cB.Data()})
			require.NoError(t, err)
			pB, err := oldGen.WriteTableFile(ctx, oldBAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(oldBBytes)), uint64(len(oldBBytes)), nil
			})
			require.NoError(t, err)
			require.NoError(t, oldGen.AddTableFilesToManifest(ctx, map[string]int{
				oldKeepAddr.String(): 1,
				oldBAddr.String():    1,
			}, noopGetAddrs))
			require.NoError(t, pKeep.Close())
			require.NoError(t, pB.Close())

			// Spill X -> B into a fresh journalWriter, then sabotage wr.indexWriter so
			// first journal commit promotes X in memory and returns an index write error!
			cX := chunks.NewChunk([]byte("idx-first-parent-X"))
			require.NoError(t, gcs.Put(ctx, cX, func(chunks.Chunk) chunks.InsertAddrsCb {
				return func(ctx context.Context, addrs hash.HashSet, _ chunks.PendingRefExists) error {
					addrs.Insert(cB.Hash())
					return nil
				}
			}))
			newGen.mu.Lock()
			ts, _, err := newGen.tables.append(ctx, newGen.fatalBehavior, newGen.memtable, gcs.refCheck, nil, newGen.hasCache, newGen.stats)
			require.NoError(t, err)
			newGen.tables = ts
			newGen.memtable = nil
			newGen.mu.Unlock()

			cj := newGen.chunkJournal()
			require.NotNil(t, cj)
			require.NotNil(t, cj.wr)
			idxPath := filepath.Join(newDir, journalIndexFileName)
			origIdx := cj.wr.index
			roIdx, err := os.Open(idxPath)
			require.NoError(t, err)
			cj.wr.index = roIdx
			cj.wr.indexWriter = bufio.NewWriterSize(roIdx, 1)

			ok, err = gcs.Commit(ctx, cX.Hash(), cA.Hash())
			require.Error(t, err)
			require.False(t, ok)

			// Restore index writer; oldGen now collects B.
			cj.wr.index = origIdx
			cj.wr.indexWriter = bufio.NewWriterSize(origIdx, journalIndexDefaultMaxNovel)
			require.NoError(t, roIdx.Close())

			require.NoError(t, oldGen.swapTables(ctx, []tableSpec{{name: oldKeepAddr, chunkCount: 1}}, chunks.GCMode_Full, nil))

			// Even after putting duplicate A and retrying Commit(X, A), recovery MUST
			// have retired the unreferenced writer containing X so Commit(X, A) fails!
			require.NoError(t, gcs.Put(ctx, cA, noopGetAddrs))
			ok, err = gcs.Commit(ctx, cX.Hash(), cA.Hash())
			require.Error(t, err)
			require.False(t, ok)

			ok, err = gcs.Commit(ctx, cX.Hash(), cA.Hash())
			require.ErrorIs(t, err, ErrDanglingRef, "X from failed first-publication index error must not remain committable after oldGen collected B")
			require.False(t, ok)

			require.NoError(t, gcs.Close())
			require.Equal(t, uint64(0), qNew.Usage())
			require.Equal(t, uint64(0), qOld.Usage())
		})

		t.Run("same_root_appendix_removal_discards_uncommitted_journal_parent", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)

			// Publish journal root A and add B in an appendix table.
			cA := chunks.NewChunk([]byte("same-root-app-A"))
			require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
			ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			cB := chunks.NewChunk([]byte("same-root-app-B"))
			appBytes, appAddr, err := buildTable([][]byte{cB.Data()})
			require.NoError(t, err)
			pApp, err := st.WriteTableFile(ctx, appAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(appBytes)), uint64(len(appBytes)), nil
			})
			require.NoError(t, err)
			_, err = st.UpdateManifestWithAppendix(ctx, map[hash.Hash]uint32{appAddr: 1}, ManifestAppendixOption_Set)
			require.NoError(t, err)
			require.NoError(t, pApp.Close())

			// Spill P -> B into uncommitted journal tail.
			cP := chunks.NewChunk([]byte("same-root-app-parent-P"))
			require.NoError(t, st.Put(ctx, cP, func(chunks.Chunk) chunks.InsertAddrsCb {
				return func(ctx context.Context, addrs hash.HashSet, _ chunks.PendingRefExists) error {
					addrs.Insert(cB.Hash())
					return nil
				}
			}))
			st.mu.Lock()
			ts, _, err := st.tables.append(ctx, st.fatalBehavior, st.memtable, st.refCheck, nil, st.hasCache, st.stats)
			require.NoError(t, err)
			st.tables = ts
			st.memtable = nil
			st.mu.Unlock()

			// Same-root appendix removal drops B and MUST discard uncommitted journal tail P.
			_, err = st.UpdateManifestWithAppendix(ctx, nil, ManifestAppendixOption_Set)
			require.NoError(t, err)

			// First Commit consumes ErrGCGenerationExpired; retry MUST reject P as ErrDanglingRef!
			ok, err = st.Commit(ctx, cP.Hash(), cA.Hash())
			require.ErrorIs(t, err, chunks.ErrGCGenerationExpired)
			require.False(t, ok)

			ok, err = st.Commit(ctx, cP.Hash(), cA.Hash())
			require.ErrorIs(t, err, ErrDanglingRef)
			require.False(t, ok)

			hasP, err := st.Has(ctx, cP.Hash())
			require.NoError(t, err)
			require.False(t, hasP)

			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("failed_first_journal_publication_absent_manifest_retires_writer", func(t *testing.T) {
			newDir := t.TempDir() // brand-new directory with NO manifest file yet!
			oldDir := makeInitializedLocalDir(t)
			qNew := NewUnlimitedMemQuotaProvider()
			qOld := NewUnlimitedMemQuotaProvider()

			newGen, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), newDir, qNew, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)
			oldGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), oldDir, defaultMemTableSize, 64, qOld, false)
			require.NoError(t, err)
			gcs := NewGenerationalCS(oldGen, newGen, nil)

			cKeep := chunks.NewChunk([]byte("absent-man-oldgen-keep"))
			cB := chunks.NewChunk([]byte("absent-man-oldgen-B"))
			oldKeepBytes, oldKeepAddr, err := buildTable([][]byte{cKeep.Data()})
			require.NoError(t, err)
			pKeep, err := oldGen.WriteTableFile(ctx, oldKeepAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(oldKeepBytes)), uint64(len(oldKeepBytes)), nil
			})
			require.NoError(t, err)
			oldBBytes, oldBAddr, err := buildTable([][]byte{cB.Data()})
			require.NoError(t, err)
			pB, err := oldGen.WriteTableFile(ctx, oldBAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(oldBBytes)), uint64(len(oldBBytes)), nil
			})
			require.NoError(t, err)
			require.NoError(t, oldGen.AddTableFilesToManifest(ctx, map[string]int{
				oldKeepAddr.String(): 1,
				oldBAddr.String():    1,
			}, noopGetAddrs))
			require.NoError(t, pKeep.Close())
			require.NoError(t, pB.Close())

			// Spill X -> B into fresh journalWriter; sabotage indexWriter so first
			// commit syncs X to chunk_journal and fails before creating manifest!
			cX := chunks.NewChunk([]byte("absent-man-parent-X"))
			require.NoError(t, gcs.Put(ctx, cX, func(chunks.Chunk) chunks.InsertAddrsCb {
				return func(ctx context.Context, addrs hash.HashSet, _ chunks.PendingRefExists) error {
					addrs.Insert(cB.Hash())
					return nil
				}
			}))
			newGen.mu.Lock()
			ts, _, err := newGen.tables.append(ctx, newGen.fatalBehavior, newGen.memtable, gcs.refCheck, nil, newGen.hasCache, newGen.stats)
			require.NoError(t, err)
			newGen.tables = ts
			newGen.memtable = nil
			newGen.mu.Unlock()

			cj := newGen.chunkJournal()
			require.NotNil(t, cj)
			require.NotNil(t, cj.wr)
			idxPath := filepath.Join(newDir, journalIndexFileName)
			origIdx := cj.wr.index
			roIdx, err := os.Open(idxPath)
			require.NoError(t, err)
			cj.wr.index = roIdx
			cj.wr.indexWriter = bufio.NewWriterSize(roIdx, 1)

			ok, err := gcs.Commit(ctx, cX.Hash(), hash.Hash{})
			require.Error(t, err)
			require.False(t, ok)

			cj.wr.index = origIdx
			cj.wr.indexWriter = bufio.NewWriterSize(origIdx, journalIndexDefaultMaxNovel)
			require.NoError(t, roIdx.Close())

			// Confirm backing manifest still does not exist on disk.
			_, statErr := os.Stat(filepath.Join(newDir, manifestFileName))
			require.ErrorIs(t, statErr, os.ErrNotExist)

			// oldGen now collects B.
			require.NoError(t, oldGen.swapTables(ctx, []tableSpec{{name: oldKeepAddr, chunkCount: 1}}, chunks.GCMode_Full, nil))

			// Put an unrelated chunk Y and attempt Commit(X, empty): recovery on
			// !exists MUST have retired the unreferenced writer containing X!
			cY := chunks.NewChunk([]byte("absent-man-other-Y"))
			require.NoError(t, gcs.Put(ctx, cY, noopGetAddrs))
			ok, err = gcs.Commit(ctx, cX.Hash(), hash.Hash{})
			require.ErrorIs(t, err, chunks.ErrGCGenerationExpired)
			require.False(t, ok)

			ok, err = gcs.Commit(ctx, cX.Hash(), hash.Hash{})
			require.ErrorIs(t, err, ErrDanglingRef, "X from failed absent-manifest first commit must be retired before reuse")
			require.False(t, ok)

			require.NoError(t, gcs.Close())
			require.Equal(t, uint64(0), qNew.Usage())
			require.Equal(t, uint64(0), qOld.Usage())
		})

		t.Run("root_only_sync_failure_truncated_before_maintenance_and_close", func(t *testing.T) {
			for _, viaAppendixRemoval := range []bool{true, false} {
				name := "direct_close"
				if viaAppendixRemoval {
					name = "before_appendix_removal"
				}
				t.Run(name, func(t *testing.T) {
					nomsDir := makeInitializedLocalDir(t)
					q := NewUnlimitedMemQuotaProvider()
					st, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, JournalParserLoggingWarningsCb)
					require.NoError(t, err)

					cA := chunks.NewChunk([]byte("root-sync-fail-A-" + name))
					require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
					ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
					require.NoError(t, err)
					require.True(t, ok)

					cB := chunks.NewChunk([]byte("root-sync-fail-B-" + name))
					appBytes, appAddr, err := buildTable([][]byte{cB.Data()})
					require.NoError(t, err)
					pApp, err := st.WriteTableFile(ctx, appAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
						return io.NopCloser(bytes.NewReader(appBytes)), uint64(len(appBytes)), nil
					})
					require.NoError(t, err)
					_, err = st.UpdateManifestWithAppendix(ctx, map[hash.Hash]uint32{appAddr: 1}, ManifestAppendixOption_Set)
					require.NoError(t, err)
					require.NoError(t, pApp.Close())

					// Inject syncData() failure AFTER wr.flush writes root record B past committedOff!
					cj := st.chunkJournal()
					require.NotNil(t, cj)
					require.NotNil(t, cj.wr)
					beforeOff := cj.wr.committedOffset()
					errInjectedSync := errors.New("injected journal syncData failure")
					cj.wr.journal._testSyncDataHook = func() error {
						return errInjectedSync
					}

					ok, err = st.Commit(ctx, cB.Hash(), cA.Hash())
					require.ErrorIs(t, err, errInjectedSync)
					require.False(t, ok)

					// Clear hook; verify wr.off advanced past committedOff and dirtyTail is flagged.
					cj.wr.journal._testSyncDataHook = nil
					require.Equal(t, cA.Hash(), cj.wr.lastRoot())
					require.True(t, cj.wr.hasDirtyTail(), "failed root-only syncData must mark dirtyTail")
					require.Greater(t, cj.wr.size(), beforeOff)

					// Before maintenance/Close truncates the dirty tail, immediate unclosed
					// reopen replays the flushed B record, so Root() MUST report an error
					// rather than returning A with nil.
					_, rerr := st.Root(ctx)
					require.Error(t, rerr, "Root() must remain uncertain while dirtyTail holds an unsynced root record")
					crashDir := copyStoreSnapshotWithoutClose(t, nomsDir)
					qCrash := NewUnlimitedMemQuotaProvider()
					reopenedCrash, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), crashDir, qCrash, false, JournalParserLoggingWarningsCb)
					require.NoError(t, err)
					crashRoot, err := reopenedCrash.Root(ctx)
					require.NoError(t, err)
					require.Equal(t, cB.Hash(), crashRoot, "unclosed snapshot before truncation replays the flushed root record B")
					require.NoError(t, reopenedCrash.Close())
					require.Equal(t, uint64(0), qCrash.Usage())

					if viaAppendixRemoval {
						// Maintenance removes appendix B and MUST truncate the failed root record first.
						_, err = st.UpdateManifestWithAppendix(ctx, nil, ManifestAppendixOption_Set)
						require.NoError(t, err)
						require.False(t, cj.wr.hasDirtyTail())
						require.Equal(t, beforeOff, cj.wr.size())
						gotRootAfter, err := st.Root(ctx)
						require.NoError(t, err)
						require.Equal(t, cA.Hash(), gotRootAfter)
					}

					require.NoError(t, st.Close())
					require.Equal(t, uint64(0), q.Usage())

					// Reopen MUST stay at A (NEVER resurrect unsynced root record B!).
					q2 := NewUnlimitedMemQuotaProvider()
					st2, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q2, false, JournalParserLoggingWarningsCb)
					require.NoError(t, err)
					gotRoot, err := st2.Root(ctx)
					require.NoError(t, err)
					require.Equal(t, cA.Hash(), gotRoot, "reopen must not adopt failed root-only sync record B")
					require.NoError(t, st2.Close())
					require.Equal(t, uint64(0), q2.Usage())
				})
			}
		})

		t.Run("update_manifest_rejects_retired_journal_source_across_gc", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)

			cA := chunks.NewChunk([]byte("retire-um-A"))
			require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
			ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			// Open journalChunkSource BEFORE GC retires the journal.
			var openDeferred []*tableSet
			opened, err := st.openChunkSourcesForManifestUpdateAndRebase(ctx, map[hash.Hash]uint32{journalAddr: 1}, nil, nil, &openDeferred)
			require.NoError(t, st.finishDeferredCloses(openDeferred))
			require.NoError(t, err)
			defer opened.sources.close()

			// Run GC swap removing the journal and closing j.wr.
			compBytes, compAddr, err := buildTable([][]byte{cA.Data()})
			require.NoError(t, err)
			pComp, err := st.WriteTableFile(ctx, compAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(compBytes)), uint64(len(compBytes)), nil
			})
			require.NoError(t, err)
			require.NoError(t, st.swapTables(ctx, []tableSpec{{name: compAddr, chunkCount: 1}}, chunks.GCMode_Full, nil))
			require.NoError(t, pComp.Close())

			// Attempting to publish the pre-opened retired journal source MUST fail.
			var deferred []*tableSet
			_, _, err = st.updateManifestAddFiles(ctx, map[hash.Hash]uint32{journalAddr: 1}, nil, nil, nil, opened.sources, &deferred)
			require.NoError(t, st.finishDeferredCloses(deferred))
			require.ErrorIs(t, err, ErrTableFileNotFound)

			// Direct ChunkJournal.Update with j.wr == nil must also refuse journalAddr.
			cj := st.chunkJournal()
			require.NotNil(t, cj)
			st.mu.RLock()
			cur := st.upstream
			st.mu.RUnlock()
			badNext := cur
			badNext.specs = append(append([]tableSpec(nil), cur.specs...), tableSpec{name: journalAddr, chunkCount: 1})
			badNext.lock = generateLockHash(badNext.root, badNext.specs, badNext.appendix, nil)
			_, err = cj.Update(ctx, st.fatalBehavior, cur.lock, badNext, st.stats, nil)
			require.ErrorIs(t, err, ErrManifestSpecMissingTableFile)

			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("stale_overwrite_preserves_pending_journal_writes", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)

			cA := chunks.NewChunk([]byte("stale-ovr-A"))
			cB := chunks.NewChunk([]byte("stale-ovr-B"))
			require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
			require.NoError(t, st.Put(ctx, cB, noopGetAddrs))
			ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			// Same-spec OverwriteStoreManifest moves j.contents to B while leaving
			// st.upstream at A (as documented by OverwriteStoreManifest).
			st.mu.RLock()
			specsMap := make(map[hash.Hash]uint32, len(st.upstream.specs))
			for _, s := range st.upstream.specs {
				specsMap[s.name] = s.chunkCount
			}
			st.mu.RUnlock()
			require.NoError(t, OverwriteStoreManifest(ctx, st, cB.Hash(), specsMap, nil))

			// Spill C into uncommitted journal tail while st.upstream is still at A.
			cC := chunks.NewChunk([]byte("stale-ovr-spill-C"))
			require.NoError(t, st.Put(ctx, cC, noopGetAddrs))
			st.mu.Lock()
			ts, _, err := st.tables.append(ctx, st.fatalBehavior, st.memtable, st.refCheck, nil, st.hasCache, st.stats)
			require.NoError(t, err)
			st.tables = ts
			st.memtable = nil
			st.mu.Unlock()

			// Second root-changing OverwriteStoreManifest from stale st.upstream MUST
			// fail optimistic lock check WITHOUT discarding pending spill C!
			err = OverwriteStoreManifest(ctx, st, cC.Hash(), specsMap, nil)
			require.ErrorIs(t, err, ErrConcurrentManifestWriteDuringOverwrite)

			cj := st.chunkJournal()
			require.True(t, cj.hasUncommitted(), "stale OverwriteStoreManifest must preserve pending uncommitted spill C")
			hasC, err := st.Has(ctx, cC.Hash())
			require.NoError(t, err)
			require.True(t, hasC)

			// Rebase to B and commit C cleanly.
			require.NoError(t, st.Rebase(ctx))
			ok, err = st.Commit(ctx, cC.Hash(), cB.Hash())
			require.NoError(t, err)
			require.True(t, ok)

			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("overwrite_store_manifest_succeeds_after_gc_swap", func(t *testing.T) {
			for _, journaled := range []bool{false, true} {
				name := "local_store"
				if journaled {
					name = "journaling_store"
				}
				t.Run(name, func(t *testing.T) {
					nomsDir := makeInitializedLocalDir(t)
					q := NewUnlimitedMemQuotaProvider()
					var st *NomsBlockStore
					var err error
					if journaled {
						st, err = NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, JournalParserLoggingWarningsCb)
					} else {
						st, err = NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), nomsDir, defaultMemTableSize, 64, q, false)
					}
					require.NoError(t, err)

					cA := chunks.NewChunk([]byte("ovr-after-gc-A-" + name))
					cB := chunks.NewChunk([]byte("ovr-after-gc-B-" + name))
					require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
					require.NoError(t, st.Put(ctx, cB, noopGetAddrs))
					ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
					require.NoError(t, err)
					require.True(t, ok)

					compBytes, compAddr, err := buildTable([][]byte{cA.Data(), cB.Data()})
					require.NoError(t, err)
					pComp, err := st.WriteTableFile(ctx, compAddr.String(), 0, 2, nil, func() (io.ReadCloser, uint64, error) {
						return io.NopCloser(bytes.NewReader(compBytes)), uint64(len(compBytes)), nil
					})
					require.NoError(t, err)
					require.NoError(t, st.swapTables(ctx, []tableSpec{{name: compAddr, chunkCount: 2}}, chunks.GCMode_Full, nil))
					require.NoError(t, pComp.Close())

					st.mu.RLock()
					gcGenBefore := st.upstream.gcGen
					st.mu.RUnlock()
					require.False(t, gcGenBefore.IsEmpty(), "GC swap must install nonzero gcGen")

					require.NoError(t, OverwriteStoreManifest(ctx, st, cB.Hash(), map[hash.Hash]uint32{compAddr: 2}, nil))
					require.NoError(t, st.Rebase(ctx))

					gotRoot, err := st.Root(ctx)
					require.NoError(t, err)
					require.Equal(t, cB.Hash(), gotRoot)
					st.mu.RLock()
					gcGenAfter := st.upstream.gcGen
					st.mu.RUnlock()
					require.Equal(t, gcGenBefore, gcGenAfter)

					require.NoError(t, st.Close())
					require.Equal(t, uint64(0), q.Usage())
				})
			}
		})

		t.Run("journal_iterate_all_chunks_fails_on_corrupted_committed_record", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)

			cA := chunks.NewChunk([]byte("corrupt-iter-A"))
			require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
			ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			cj := st.chunkJournal()
			require.NotNil(t, cj)
			offAfterA := cj.wr.committedOffset()

			cB := chunks.NewChunk([]byte("corrupt-iter-B"))
			require.NoError(t, st.Put(ctx, cB, noopGetAddrs))
			ok, err = st.Commit(ctx, cB.Hash(), cA.Hash())
			require.NoError(t, err)
			require.True(t, ok)

			// Flip a byte inside the second committed record (past offAfterA) so
			// processJournalRecordsReader stops early with recovered=true!
			f, err := os.OpenFile(cj.wr.path, os.O_RDWR, 0)
			require.NoError(t, err)
			var one [1]byte
			_, err = f.ReadAt(one[:], offAfterA+8)
			require.NoError(t, err)
			one[0] ^= 0xff
			_, err = f.WriteAt(one[:], offAfterA+8)
			require.NoError(t, err)
			require.NoError(t, f.Close())

			jSrc := journalChunkSource{journal: cj.wr}
			err = jSrc.iterateAllChunks(ctx, func(chunks.Chunk) {}, st.stats)
			require.Error(t, err, "iterateAllChunks must fail when committed journal scan stops early due to corruption")

			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("full_gc_reconciles_uncertain_commit_before_root_sampling_and_rejects_mid_gc_root_move", func(t *testing.T) {
			// Part A: Commit(B, A) renames manifest and fails manifest_rename dir-sync
			// BEFORE BeginGC. BeginGC must reconcile so Root() sees B (not A!).
			dirA := makeInitializedLocalDir(t)
			qA := NewUnlimitedMemQuotaProvider()
			stA, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dirA, defaultMemTableSize, 64, qA, false)
			require.NoError(t, err)

			cA := chunks.NewChunk([]byte("gc-dirsync-A"))
			require.NoError(t, stA.Put(ctx, cA, noopGetAddrs))
			ok, err := stA.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			cB := chunks.NewChunk([]byte("gc-dirsync-B"))
			require.NoError(t, stA.Put(ctx, cB, noopGetAddrs))
			errInjected := errors.New("injected manifest_rename dir-sync failure")
			setTestSyncManifestDir(t, func(d, reason string) error {
				if d == dirA && reason == "manifest_rename" {
					return errInjected
				}
				return nil
			})
			ok, err = stA.Commit(ctx, cB.Hash(), cA.Hash())
			require.ErrorIs(t, err, errInjected)
			require.False(t, ok)
			setTestSyncManifestDir(t, nil)

			require.NoError(t, stA.BeginGC(ctx, func(hash.Hash) bool { return false }, chunks.GCMode_Full))
			gotRoot, err := stA.Root(ctx)
			require.NoError(t, err)
			require.Equal(t, cB.Hash(), gotRoot, "BeginGC must reconcile uncertain commit B before GC samples Root()")
			stA.EndGC(chunks.GCMode_Full)
			require.NoError(t, stA.Close())
			require.Equal(t, uint64(0), qA.Usage())

			// Part B: BeginGC starts cleanly at A, then Commit(B, A) renames manifest
			// and fails dir-sync mid-GC; swapTables with tables copied only for A MUST
			// reject the swap instead of pairing reconciled root B with A's tables!
			dirB := makeInitializedLocalDir(t)
			qB := NewUnlimitedMemQuotaProvider()
			stB, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dirB, defaultMemTableSize, 64, qB, false)
			require.NoError(t, err)

			require.NoError(t, stB.Put(ctx, cA, noopGetAddrs))
			ok, err = stB.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			require.NoError(t, stB.BeginGC(ctx, func(hash.Hash) bool { return false }, chunks.GCMode_Full))
			sampledRoot, err := stB.Root(ctx)
			require.NoError(t, err)
			require.Equal(t, cA.Hash(), sampledRoot)

			// Write table file containing only A (as GC marked for root A).
			compABytes, compAAddr, err := buildTable([][]byte{cA.Data()})
			require.NoError(t, err)
			pCompA, err := stB.WriteTableFile(ctx, compAAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(compABytes)), uint64(len(compABytes)), nil
			})
			require.NoError(t, err)

			// Concurrent Commit(B, A) renames manifest and fails dir-sync mid-GC.
			require.NoError(t, stB.Put(ctx, cB, noopGetAddrs))
			setTestSyncManifestDir(t, func(d, reason string) error {
				if d == dirB && reason == "manifest_rename" {
					return errInjected
				}
				return nil
			})
			ok, err = stB.Commit(ctx, cB.Hash(), cA.Hash())
			require.ErrorIs(t, err, errInjected)
			require.False(t, ok)
			setTestSyncManifestDir(t, nil)

			// An intervening Root() call before swapTables must observe B without
			// clearing the mid-GC root-move guard!
			midRoot, err := stB.Root(ctx)
			require.NoError(t, err)
			require.Equal(t, cB.Hash(), midRoot)

			// swapTables MUST STILL reject pairing newly recovered root B with A-only tables!
			err = stB.swapTables(ctx, []tableSpec{{name: compAAddr, chunkCount: 1}}, chunks.GCMode_Full, nil)
			require.Error(t, err, "swapTables must abort when uncertain-manifest recovery moved root mid-GC")
			require.NoError(t, pCompA.Close())
			stB.EndGC(chunks.GCMode_Full)

			// B must remain intact and readable!
			gotRootB, err := stB.Root(ctx)
			require.NoError(t, err)
			require.Equal(t, cB.Hash(), gotRootB)
			gotB, err := stB.Get(ctx, cB.Hash())
			require.NoError(t, err)
			require.Equal(t, cB.Data(), gotB.Data())
			require.NoError(t, stB.Close())
			require.Equal(t, uint64(0), qB.Usage())
		})

		t.Run("failed_first_journal_publication_absent_manifest_restart_discards_orphan", func(t *testing.T) {
			newDir := t.TempDir()
			oldDir := makeInitializedLocalDir(t)
			qNew := NewUnlimitedMemQuotaProvider()
			qOld := NewUnlimitedMemQuotaProvider()

			newGen, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), newDir, qNew, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)
			oldGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), oldDir, defaultMemTableSize, 64, qOld, false)
			require.NoError(t, err)
			gcs := NewGenerationalCS(oldGen, newGen, nil)

			cKeep := chunks.NewChunk([]byte("absent-restart-oldgen-keep"))
			cB := chunks.NewChunk([]byte("absent-restart-oldgen-B"))
			oldKeepBytes, oldKeepAddr, err := buildTable([][]byte{cKeep.Data()})
			require.NoError(t, err)
			pKeep, err := oldGen.WriteTableFile(ctx, oldKeepAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(oldKeepBytes)), uint64(len(oldKeepBytes)), nil
			})
			require.NoError(t, err)
			oldBBytes, oldBAddr, err := buildTable([][]byte{cB.Data()})
			require.NoError(t, err)
			pB, err := oldGen.WriteTableFile(ctx, oldBAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(oldBBytes)), uint64(len(oldBBytes)), nil
			})
			require.NoError(t, err)
			require.NoError(t, oldGen.AddTableFilesToManifest(ctx, map[string]int{
				oldKeepAddr.String(): 1,
				oldBAddr.String():    1,
			}, noopGetAddrs))
			require.NoError(t, pKeep.Close())
			require.NoError(t, pB.Close())

			cX := chunks.NewChunk([]byte("absent-restart-parent-X"))
			require.NoError(t, gcs.Put(ctx, cX, func(chunks.Chunk) chunks.InsertAddrsCb {
				return func(ctx context.Context, addrs hash.HashSet, _ chunks.PendingRefExists) error {
					addrs.Insert(cB.Hash())
					return nil
				}
			}))
			newGen.mu.Lock()
			ts, _, err := newGen.tables.append(ctx, newGen.fatalBehavior, newGen.memtable, gcs.refCheck, nil, newGen.hasCache, newGen.stats)
			require.NoError(t, err)
			newGen.tables = ts
			newGen.memtable = nil
			newGen.mu.Unlock()

			cj := newGen.chunkJournal()
			idxPath := filepath.Join(newDir, journalIndexFileName)
			origIdx := cj.wr.index
			roIdx, err := os.Open(idxPath)
			require.NoError(t, err)
			cj.wr.index = roIdx
			cj.wr.indexWriter = bufio.NewWriterSize(roIdx, 1)

			ok, err := gcs.Commit(ctx, cX.Hash(), hash.Hash{})
			require.Error(t, err)
			require.False(t, ok)

			cj.wr.index = origIdx
			cj.wr.indexWriter = bufio.NewWriterSize(origIdx, journalIndexDefaultMaxNovel)
			require.NoError(t, roIdx.Close())

			// Snapshot newDir BEFORE any in-process reconciliation (simulating crash/restart)
			// and collect B in oldGen!
			crashNewDir := copyStoreSnapshotWithoutClose(t, newDir)
			_, statErr := os.Stat(filepath.Join(crashNewDir, manifestFileName))
			require.ErrorIs(t, statErr, os.ErrNotExist)
			require.NoError(t, oldGen.swapTables(ctx, []tableSpec{{name: oldKeepAddr, chunkCount: 1}}, chunks.GCMode_Full, nil))
			require.NoError(t, gcs.Close())
			require.Equal(t, uint64(0), qNew.Usage())
			require.Equal(t, uint64(0), qOld.Usage())

			// Reopen crashed newDir with absent manifest: orphan chunk_journal containing X
			// MUST be discarded at startup so X is NOT indexed and cannot be committed!
			qNew2 := NewUnlimitedMemQuotaProvider()
			qOld2 := NewUnlimitedMemQuotaProvider()
			newGen2, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), crashNewDir, qNew2, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)
			oldGen2, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), oldDir, defaultMemTableSize, 64, qOld2, false)
			require.NoError(t, err)
			gcs2 := NewGenerationalCS(oldGen2, newGen2, nil)

			hasX, err := gcs2.Has(ctx, cX.Hash())
			require.NoError(t, err)
			require.False(t, hasX, "reopen with absent manifest must discard chunk-bearing orphan journal")

			cY := chunks.NewChunk([]byte("absent-restart-other-Y"))
			require.NoError(t, gcs2.Put(ctx, cY, noopGetAddrs))
			ok, err = gcs2.Commit(ctx, cX.Hash(), hash.Hash{})
			require.ErrorIs(t, err, ErrDanglingRef)
			require.False(t, ok)

			require.NoError(t, gcs2.Close())
			require.Equal(t, uint64(0), qNew2.Usage())
			require.Equal(t, uint64(0), qOld2.Usage())
		})

		t.Run("empty_root_recovery_and_discard_cache_invalidation", func(t *testing.T) {
			// Part A: Commit(empty, A) with spilled X & P->X publishes backing empty root
			// and fails journal syncData. Recovery recognizes hasPendingCommitRoot==true
			// for empty root and promotes X cleanly so Commit(X, empty) has X present.
			dirA := makeInitializedLocalDir(t)
			qA := NewUnlimitedMemQuotaProvider()
			stA, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), dirA, qA, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)

			cA := chunks.NewChunk([]byte("empty-rec-A"))
			require.NoError(t, stA.Put(ctx, cA, noopGetAddrs))
			ok, err := stA.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			cX := chunks.NewChunk([]byte("empty-rec-X"))
			cP := chunks.NewChunk([]byte("empty-rec-P"))
			require.NoError(t, stA.Put(ctx, cX, noopGetAddrs))
			require.NoError(t, stA.Put(ctx, cP, func(chunks.Chunk) chunks.InsertAddrsCb {
				return func(ctx context.Context, addrs hash.HashSet, _ chunks.PendingRefExists) error {
					addrs.Insert(cX.Hash())
					return nil
				}
			}))
			stA.mu.Lock()
			ts, _, err := stA.tables.append(ctx, stA.fatalBehavior, stA.memtable, stA.refCheck, nil, stA.hasCache, stA.stats)
			require.NoError(t, err)
			stA.addPendingRefsToHasCache()
			stA.tables = ts
			stA.memtable = nil
			stA.mu.Unlock()

			cjA := stA.chunkJournal()
			// Let flushAndSync succeed, then fail commitRootHash's syncData!
			syncCalls := 0
			cjA.wr.journal._testSyncDataHook = func() error {
				syncCalls++
				if syncCalls == 2 {
					return errors.New("injected empty-root journal syncData failure")
				}
				return nil
			}
			ok, err = stA.Commit(ctx, hash.Hash{}, cA.Hash())
			require.Error(t, err)
			require.False(t, ok)
			cjA.wr.journal._testSyncDataHook = nil

			require.NoError(t, stA.Rebase(ctx))
			gotX, err := stA.Get(ctx, cX.Hash())
			require.NoError(t, err)
			require.Equal(t, cX.Data(), gotX.Data(), "empty-root recovery with hasPendingCommitRoot must preserve X")
			ok, err = stA.Commit(ctx, cX.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)
			require.NoError(t, stA.Close())
			require.Equal(t, uint64(0), qA.Usage())

			// Part B: When reconcileBackingManifest DOES discard uncommitted spills
			// (e.g. non-matching pendingCommitRoot with identical specs & gcGen),
			// reconcileBeforeMaintenanceLocked MUST purge hasCache so Commit(X, ...)
			// fails with ErrDanglingRef rather than passing on a stale cache hit!
			dirB := makeInitializedLocalDir(t)
			qB := NewUnlimitedMemQuotaProvider()
			stB, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), dirB, qB, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)

			require.NoError(t, stB.Put(ctx, cA, noopGetAddrs))
			ok, err = stB.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			require.NoError(t, stB.Put(ctx, cX, noopGetAddrs))
			require.NoError(t, stB.Put(ctx, cP, func(chunks.Chunk) chunks.InsertAddrsCb {
				return func(ctx context.Context, addrs hash.HashSet, _ chunks.PendingRefExists) error {
					addrs.Insert(cX.Hash())
					return nil
				}
			}))
			stB.mu.Lock()
			tsB, _, err := stB.tables.append(ctx, stB.fatalBehavior, stB.memtable, stB.refCheck, nil, stB.hasCache, stB.stats)
			require.NoError(t, err)
			stB.addPendingRefsToHasCache()
			stB.tables = tsB
			stB.memtable = nil
			stB.mu.Unlock()

			// Publish empty root to backing manifest with no pendingCommitRoot matching it,
			// marking backingUncertain so reconcileBackingManifest discards the spill.
			cjB := stB.chunkJournal()
			stB.mu.Lock()
			emptyMC := stB.upstream
			emptyMC.root = hash.Hash{}
			emptyMC.lock = generateLockHash(emptyMC.root, emptyMC.specs, emptyMC.appendix, nil)
			require.NoError(t, cjB.flushToBackingManifest(ctx, stB.fatalBehavior, emptyMC, stB.stats))
			cjB.manifestMu.Lock()
			cjB.backingUncertain = true
			cjB.hasPendingCommitRoot = false
			cjB.manifestMu.Unlock()
			stB.mu.Unlock()

			require.NoError(t, stB.Rebase(ctx))
			// First commit consumes ErrGCGenerationExpired; retry MUST fail with ErrDanglingRef!
			ok, err = stB.Commit(ctx, cX.Hash(), hash.Hash{})
			require.ErrorIs(t, err, chunks.ErrGCGenerationExpired)
			require.False(t, ok)
			ok, err = stB.Commit(ctx, cX.Hash(), hash.Hash{})
			require.ErrorIs(t, err, ErrDanglingRef, "recovery discard must purge hasCache even with identical specs and gcGen")
			require.False(t, ok)

			require.NoError(t, stB.Close())
			require.Equal(t, uint64(0), qB.Usage())
		})

		t.Run("failed_memtable_persist_rolls_back_partial_batch_preserving_earlier_spills", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)

			cA := chunks.NewChunk([]byte("persist-rb-A"))
			require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
			ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			// First successful uncommitted spill: S1.
			cS1 := chunks.NewChunk([]byte("persist-rb-earlier-S1"))
			require.NoError(t, st.Put(ctx, cS1, noopGetAddrs))
			st.mu.Lock()
			ts, _, err := st.tables.append(ctx, st.fatalBehavior, st.memtable, st.refCheck, nil, st.hasCache, st.stats)
			require.NoError(t, err)
			st.tables = ts
			st.memtable = nil
			st.mu.Unlock()

			// Next memtable contains P -> C and C. Configure unsyncd + syncData hook so
			// P writes into wr, then C crosses journalMaybeSyncThreshold and fails syncData!
			cC := chunks.NewChunk([]byte("persist-rb-child-C"))
			cP := chunks.NewChunk([]byte("persist-rb-parent-P"))
			require.NoError(t, st.Put(ctx, cP, noopGetAddrs))
			require.NoError(t, st.Put(ctx, cC, noopGetAddrs))

			cj := st.chunkJournal()
			// Ensure P fits without triggering maybeSync, and C triggers maybeSync!
			recLenP, _ := chunkRecordSize(ChunkToCompressedChunk(cP))
			cj.wr.lock.Lock()
			cj.wr.unsyncd = journalMaybeSyncThreshold - uint64(recLenP)
			cj.wr.lock.Unlock()
			errInjected := errors.New("injected second-chunk persist sync failure")
			cj.wr.journal._testSyncDataHook = func() error {
				return errInjected
			}

			st.mu.Lock()
			_, _, perr := st.tables.append(ctx, st.fatalBehavior, st.memtable, st.refCheck, nil, st.hasCache, st.stats)
			st.mu.Unlock()
			require.ErrorIs(t, perr, errInjected)
			cj.wr.journal._testSyncDataHook = nil

			// Drop memtable (as handlePossibleDanglingRefError would).
			st.mu.Lock()
			st.memtable = nil
			st.mu.Unlock()

			// P MUST have been rolled back completely while earlier spill S1 survives!
			hasP, err := st.Has(ctx, cP.Hash())
			require.NoError(t, err)
			require.False(t, hasP, "failed Persist batch must roll back partial chunk P")

			ok, err = st.Commit(ctx, cP.Hash(), cA.Hash())
			require.ErrorIs(t, err, ErrDanglingRef)
			require.False(t, ok)

			hasS1, err := st.Has(ctx, cS1.Hash())
			require.NoError(t, err)
			require.True(t, hasS1, "failed Persist batch rollback must preserve earlier spill S1")

			ok, err = st.Commit(ctx, cS1.Hash(), cA.Hash())
			require.NoError(t, err)
			require.True(t, ok)

			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("public_update_manifest_after_gc_does_not_manufacture_empty_journal", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)

			cA := chunks.NewChunk([]byte("pub-um-gc-A"))
			cB := chunks.NewChunk([]byte("pub-um-gc-B"))
			require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
			require.NoError(t, st.Put(ctx, cB, noopGetAddrs))
			ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			// Full GC retires chunk_journal completely (j.wr == nil).
			compBytes, compAddr, err := buildTable([][]byte{cA.Data(), cB.Data()})
			require.NoError(t, err)
			pComp, err := st.WriteTableFile(ctx, compAddr.String(), 0, 2, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(compBytes)), uint64(len(compBytes)), nil
			})
			require.NoError(t, err)
			require.NoError(t, st.swapTables(ctx, []tableSpec{{name: compAddr, chunkCount: 2}}, chunks.GCMode_Full, nil))
			require.NoError(t, pComp.Close())

			// Public UpdateManifest and UpdateManifestWithAppendix with journalAddr MUST fail
			// with ErrTableFileNotFound and MUST NOT manufacture a new empty chunk_journal!
			_, err = st.UpdateManifest(ctx, map[hash.Hash]uint32{journalAddr: 1})
			require.ErrorIs(t, err, ErrTableFileNotFound)
			_, err = st.UpdateManifestWithAppendix(ctx, map[hash.Hash]uint32{journalAddr: 1}, ManifestAppendixOption_Append)
			require.ErrorIs(t, err, ErrTableFileNotFound)

			_, statErr := os.Stat(filepath.Join(nomsDir, chunkJournalName))
			require.ErrorIs(t, statErr, os.ErrNotExist, "UpdateManifest after GC must not create empty chunk_journal")

			// Subsequent root-changing commit using existing compacted table data must succeed.
			ok, err = st.Commit(ctx, cB.Hash(), cA.Hash())
			require.NoError(t, err)
			require.True(t, ok)

			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("background_conjoin_defers_when_conjoinee_reclassified_as_appendix", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)

			c0 := chunks.NewChunk([]byte("conjoin-app-init-0"))
			require.NoError(t, st.Put(ctx, c0, noopGetAddrs))
			ok, err := st.Commit(ctx, c0.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			c1 := chunks.NewChunk([]byte("conjoin-app-1"))
			c2 := chunks.NewChunk([]byte("conjoin-app-2"))
			c3 := chunks.NewChunk([]byte("conjoin-app-3"))
			t1Bytes, t1Addr, err := buildTable([][]byte{c1.Data()})
			require.NoError(t, err)
			t2Bytes, t2Addr, err := buildTable([][]byte{c2.Data()})
			require.NoError(t, err)
			t3Bytes, t3Addr, err := buildTable([][]byte{c3.Data()})
			require.NoError(t, err)

			for _, item := range []struct {
				addr hash.Hash
				data []byte
			}{
				{t1Addr, t1Bytes},
				{t2Addr, t2Bytes},
				{t3Addr, t3Bytes},
			} {
				p, err := st.WriteTableFile(ctx, item.addr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
					return io.NopCloser(bytes.NewReader(item.data)), uint64(len(item.data)), nil
				})
				require.NoError(t, err)
				require.NoError(t, st.AddTableFilesToManifest(ctx, map[string]int{item.addr.String(): 1}, noopGetAddrs))
				require.NoError(t, p.Close())
			}

			// Prepare and copy a conjoin selecting t1 and t2.
			op := &conjoinOperation{}
			st.mu.Lock()
			upstreamBefore := st.upstream
			require.NoError(t, op.prepareConjoin(ctx, &specificFilesConjoiner{targetStorageIds: []hash.Hash{t1Addr, t2Addr}}, upstreamBefore, st.tables))
			st.mu.Unlock()
			require.Len(t, op.conjoinees, 2)
			require.NoError(t, op.conjoin(ctx, st.fatalBehavior, st.persister, st.stats))

			// While conjoin was copying, reclassify t1 as an appendix while keeping all tables!
			require.NoError(t, OverwriteStoreManifest(ctx, st, upstreamBefore.root, map[hash.Hash]uint32{journalAddr: 1, t2Addr: 1, t3Addr: 1}, map[hash.Hash]uint32{t1Addr: 1}))

			// Publication starts from upstreamBefore, retries against the newer manifest
			// with appendix=[t1Addr], and MUST defer (landed==false) instead of dropping
			// appendix t1 from specs!
			st.mu.Lock()
			_, _, landed, err := op.updateManifest(ctx, st.fatalBehavior, upstreamBefore, st.manifest, st.stats)
			st.mu.Unlock()
			require.NoError(t, err)
			require.False(t, landed, "conjoin must defer when a selected conjoinee was reclassified as an appendix")
			if op.conjoinedSrc != nil {
				require.NoError(t, op.conjoinedSrc.close())
			}
			require.NoError(t, st.Rebase(ctx))

			// Sources() must remain consistent (never ErrSpecWithoutChunkSource).
			srcs, err := st.Sources(ctx)
			require.NoError(t, err)
			require.Len(t, srcs.AppendixTableFiles, 1)
			require.Equal(t, t1Addr.String(), srcs.AppendixTableFiles[0].FileID())

			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("pre_rename_oldgen_gc_failure_preserves_newgen_writes", func(t *testing.T) {
			newDir := makeInitializedLocalDir(t)
			oldDir := makeInitializedLocalDir(t)
			qNew := NewUnlimitedMemQuotaProvider()
			qOld := NewUnlimitedMemQuotaProvider()

			newGen, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), newDir, qNew, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)
			oldGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), oldDir, defaultMemTableSize, 64, qOld, false)
			require.NoError(t, err)
			gcs := NewGenerationalCS(oldGen, newGen, nil)

			cA := chunks.NewChunk([]byte("prerename-gc-A"))
			require.NoError(t, gcs.Put(ctx, cA, noopGetAddrs))
			ok, err := gcs.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			cOld := chunks.NewChunk([]byte("prerename-gc-old"))
			oldBytes, oldAddr, err := buildTable([][]byte{cOld.Data()})
			require.NoError(t, err)
			pOld, err := oldGen.WriteTableFile(ctx, oldAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(oldBytes)), uint64(len(oldBytes)), nil
			})
			require.NoError(t, err)
			require.NoError(t, oldGen.AddTableFilesToManifest(ctx, map[string]int{oldAddr.String(): 1}, noopGetAddrs))
			require.NoError(t, pOld.Close())

			// Spill a pending chunk P -> cOld into newGen's uncommitted journal tail.
			cP := chunks.NewChunk([]byte("prerename-gc-pending-P"))
			require.NoError(t, gcs.Put(ctx, cP, func(chunks.Chunk) chunks.InsertAddrsCb {
				return func(ctx context.Context, addrs hash.HashSet, _ chunks.PendingRefExists) error {
					addrs.Insert(cOld.Hash())
					return nil
				}
			}))
			newGen.mu.Lock()
			ts, _, err := newGen.tables.append(ctx, newGen.fatalBehavior, newGen.memtable, gcs.refCheck, nil, newGen.hasCache, newGen.stats)
			require.NoError(t, err)
			newGen.tables = ts
			newGen.memtable = nil
			newGen.mu.Unlock()

			oldGen.mu.RLock()
			swapCountBefore := oldGen.gcSwapCount
			oldGen.mu.RUnlock()

			// Deterministically force oldGen.swapTables to fail BEFORE manifest rename
			// via UpdateGCGen's writeHook (portable across root/CI and Windows).
			errPreRename := errors.New("injected pre-rename oldGen UpdateGCGen failure")
			oldGen.mu.Lock()
			oldGen._testSwapTablesWriteHook = func() error { return errPreRename }
			oldGen.mu.Unlock()

			err = oldGen.swapTables(ctx, []tableSpec{{name: oldAddr, chunkCount: 1}}, chunks.GCMode_Full, nil)
			require.ErrorIs(t, err, errPreRename)

			oldGen.mu.Lock()
			oldGen._testSwapTablesWriteHook = nil
			oldGen.mu.Unlock()

			oldGen.mu.RLock()
			swapCountAfter := oldGen.gcSwapCount
			oldGen.mu.RUnlock()
			require.Equal(t, swapCountBefore, swapCountAfter, "pre-rename oldGen GC failure must not advance gcSwapCount")

			// Pending newGen write P must remain intact and commit cleanly without ErrGCGenerationExpired!
			ok, err = gcs.Commit(ctx, cP.Hash(), cA.Hash())
			require.NoError(t, err)
			require.True(t, ok)

			require.NoError(t, gcs.Close())
			require.Equal(t, uint64(0), qNew.Usage())
			require.Equal(t, uint64(0), qOld.Usage())
		})

		t.Run("removing_journal_via_appendix_update_retires_writer", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)

			// Put root A in an ordinary table, child C in table T, and parent P -> C in journal.
			cA := chunks.NewChunk([]byte("rem-j-app-A"))
			cC := chunks.NewChunk([]byte("rem-j-app-C"))
			cP := chunks.NewChunk([]byte("rem-j-app-P"))
			tABytes, tAAddr, err := buildTable([][]byte{cA.Data()})
			require.NoError(t, err)
			tCBytes, tCAddr, err := buildTable([][]byte{cC.Data()})
			require.NoError(t, err)
			for _, item := range []struct {
				addr hash.Hash
				data []byte
			}{{tAAddr, tABytes}, {tCAddr, tCBytes}} {
				p, err := st.WriteTableFile(ctx, item.addr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
					return io.NopCloser(bytes.NewReader(item.data)), uint64(len(item.data)), nil
				})
				require.NoError(t, err)
				require.NoError(t, st.AddTableFilesToManifest(ctx, map[string]int{item.addr.String(): 1}, noopGetAddrs))
				require.NoError(t, p.Close())
			}

			require.NoError(t, st.Put(ctx, cP, func(chunks.Chunk) chunks.InsertAddrsCb {
				return func(ctx context.Context, addrs hash.HashSet, _ chunks.PendingRefExists) error {
					addrs.Insert(cC.Hash())
					return nil
				}
			}))
			ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			// Classify journalAddr and tCAddr as appendices while keeping root A and tAAddr.
			require.NoError(t, OverwriteStoreManifest(ctx, st, cA.Hash(),
				map[hash.Hash]uint32{tAAddr: 1},
				map[hash.Hash]uint32{journalAddr: 1, tCAddr: 1},
			))
			require.NoError(t, st.Rebase(ctx))

			// Clearing the appendix removes both journalAddr and tCAddr; MUST retire j.wr!
			_, err = st.UpdateManifestWithAppendix(ctx, nil, ManifestAppendixOption_Set)
			require.NoError(t, err)

			_, statErr := os.Stat(filepath.Join(nomsDir, chunkJournalName))
			require.ErrorIs(t, statErr, os.ErrNotExist, "removing journal via appendix clear must retire and delete chunk_journal")

			// A later spill must open a fresh journal without P; Commit(P, A) MUST fail!
			cY := chunks.NewChunk([]byte("rem-j-app-new-Y"))
			require.NoError(t, st.Put(ctx, cY, noopGetAddrs))
			ok, err = st.Commit(ctx, cP.Hash(), cA.Hash())
			require.ErrorIs(t, err, ErrDanglingRef)
			require.False(t, ok)

			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("retrying_same_root_commit_after_failed_first_journal_pub_returns_gc_expired", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)

			// Compacted root A in an ordinary table, no journal published yet.
			cA := chunks.NewChunk([]byte("same-root-retry-A"))
			tABytes, tAAddr, err := buildTable([][]byte{cA.Data()})
			require.NoError(t, err)
			pA, err := st.WriteTableFile(ctx, tAAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(tABytes)), uint64(len(tABytes)), nil
			})
			require.NoError(t, err)
			require.NoError(t, st.AddTableFilesToManifest(ctx, map[string]int{tAAddr.String(): 1}, noopGetAddrs))
			require.NoError(t, pA.Close())
			ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			// Put X and spill into fresh journalWriter; fail first backing manifest update
			// after journal syncData succeeds (via post-sync index error).
			cX := chunks.NewChunk([]byte("same-root-retry-X"))
			require.NoError(t, st.Put(ctx, cX, noopGetAddrs))
			st.mu.Lock()
			ts, _, err := st.tables.append(ctx, st.fatalBehavior, st.memtable, st.refCheck, nil, st.hasCache, st.stats)
			require.NoError(t, err)
			st.tables = ts
			st.memtable = nil
			st.mu.Unlock()

			cj := st.chunkJournal()
			idxPath := filepath.Join(nomsDir, journalIndexFileName)
			origIdx := cj.wr.index
			roIdx, err := os.Open(idxPath)
			require.NoError(t, err)
			cj.wr.index = roIdx
			cj.wr.indexWriter = bufio.NewWriterSize(roIdx, 1)

			ok, err = st.Commit(ctx, cA.Hash(), cA.Hash())
			require.Error(t, err)
			require.False(t, ok)

			cj.wr.index = origIdx
			cj.wr.indexWriter = bufio.NewWriterSize(origIdx, journalIndexDefaultMaxNovel)
			require.NoError(t, roIdx.Close())

			// Retrying Commit(A, A) MUST return ErrGCGenerationExpired instead of (true, nil)
			// with X silently dropped!
			ok, err = st.Commit(ctx, cA.Hash(), cA.Hash())
			require.ErrorIs(t, err, chunks.ErrGCGenerationExpired)
			require.False(t, ok)

			hasX, err := st.Has(ctx, cX.Hash())
			require.NoError(t, err)
			require.False(t, hasX)

			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("post_publication_unlock_error_on_oldgen_gc_advances_watermark_and_invalidates_newgen", func(t *testing.T) {
			newDir := makeInitializedLocalDir(t)
			oldDir := makeInitializedLocalDir(t)
			qNew := NewUnlimitedMemQuotaProvider()
			qOld := NewUnlimitedMemQuotaProvider()

			newGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), newDir, defaultMemTableSize, 64, qNew, false)
			require.NoError(t, err)
			oldGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), oldDir, defaultMemTableSize, 64, qOld, false)
			require.NoError(t, err)
			gcs := NewGenerationalCS(oldGen, newGen, nil)

			cA := chunks.NewChunk([]byte("unlock-err-A"))
			require.NoError(t, gcs.Put(ctx, cA, noopGetAddrs))
			ok, err := gcs.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			cKeep := chunks.NewChunk([]byte("unlock-err-keep"))
			cB := chunks.NewChunk([]byte("unlock-err-B"))
			keepBytes, keepAddr, err := buildTable([][]byte{cKeep.Data()})
			require.NoError(t, err)
			bBytes, bAddr, err := buildTable([][]byte{cB.Data()})
			require.NoError(t, err)
			for _, item := range []struct {
				addr hash.Hash
				data []byte
			}{{keepAddr, keepBytes}, {bAddr, bBytes}} {
				p, err := oldGen.WriteTableFile(ctx, item.addr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
					return io.NopCloser(bytes.NewReader(item.data)), uint64(len(item.data)), nil
				})
				require.NoError(t, err)
				require.NoError(t, oldGen.AddTableFilesToManifest(ctx, map[string]int{item.addr.String(): 1}, noopGetAddrs))
				require.NoError(t, p.Close())
			}

			// Warm newGen.hasCache with B.
			newGen.mu.Lock()
			newGen.hasCache.Add(cB.Hash(), struct{}{})
			newGen.mu.Unlock()

			oldGen.mu.RLock()
			swapCountBefore := oldGen.gcSwapCount
			oldGen.mu.RUnlock()

			// Inject post-publication unlock failure on oldGen's UpdateGCGen dropping B!
			errUnlock := errors.New("injected post-publication manifest unlock error")
			hook := func(d string) error {
				if d == oldDir {
					return errUnlock
				}
				return nil
			}
			_testFileManifestUnlockHook.Store(&hook)
			t.Cleanup(func() { _testFileManifestUnlockHook.Store(nil) })

			err = oldGen.swapTables(ctx, []tableSpec{{name: keepAddr, chunkCount: 1}}, chunks.GCMode_Full, nil)
			require.ErrorIs(t, err, errUnlock)
			_testFileManifestUnlockHook.Store(nil)

			oldGen.mu.RLock()
			swapCountAfter := oldGen.gcSwapCount
			oldGen.mu.RUnlock()
			require.Greater(t, swapCountAfter, swapCountBefore, "post-publication unlock error must advance oldGen gcSwapCount")

			// Subsequent gcs.Commit(B, A) MUST reconcile oldGen, purge newGen.hasCache,
			// and reject B with ErrDanglingRef!
			ok, err = gcs.Commit(ctx, cB.Hash(), cA.Hash())
			require.ErrorIs(t, err, ErrDanglingRef)
			require.False(t, ok)

			require.NoError(t, gcs.Close())
			require.Equal(t, uint64(0), qNew.Usage())
			require.Equal(t, uint64(0), qOld.Usage())
		})

		t.Run("root_inside_get_many_callback_after_uncertain_commit_does_not_deadlock", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), nomsDir, defaultMemTableSize, 64, q, false)
			require.NoError(t, err)

			cA := chunks.NewChunk([]byte("getmany-root-A"))
			require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
			ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			cB := chunks.NewChunk([]byte("getmany-root-B"))
			require.NoError(t, st.Put(ctx, cB, noopGetAddrs))
			errDirSync := errors.New("injected dir-sync failure")
			setTestSyncManifestDir(t, func(d, reason string) error {
				if d == nomsDir && reason == "manifest_rename" {
					return errDirSync
				}
				return nil
			})
			ok, err = st.Commit(ctx, cB.Hash(), cA.Hash())
			require.ErrorIs(t, err, errDirSync)
			require.False(t, ok)
			setTestSyncManifestDir(t, nil)

			// Calling Root() inside a table-backed GetMany callback must NOT deadlock
			// waiting on oldTables.close(), and must return durable root B!
			done := make(chan error, 1)
			var cbRoot hash.Hash
			go func() {
				done <- st.GetMany(ctx, hash.NewHashSet(cA.Hash()), func(ctx context.Context, _ *chunks.Chunk) {
					r, rerr := st.Root(ctx)
					if rerr != nil {
						done <- rerr
						return
					}
					cbRoot = r
				})
			}()
			select {
			case gerr := <-done:
				require.NoError(t, gerr)
			case <-time.After(10 * time.Second):
				t.Fatal("Root() inside GetMany callback deadlocked after uncertain commit")
			}
			require.Equal(t, cB.Hash(), cbRoot)

			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("oldgen_begin_gc_does_not_deadlock_generational_put_in_oldgen_get_many_callback", func(t *testing.T) {
			newDir := makeInitializedLocalDir(t)
			oldDir := makeInitializedLocalDir(t)
			qNew := NewUnlimitedMemQuotaProvider()
			qOld := NewUnlimitedMemQuotaProvider()

			newGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), newDir, defaultMemTableSize, 64, qNew, false)
			require.NoError(t, err)
			oldGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), oldDir, defaultMemTableSize, 64, qOld, false)
			require.NoError(t, err)
			gcs := NewGenerationalCS(oldGen, newGen, nil)

			cOld := chunks.NewChunk([]byte("begingc-cb-old"))
			oldBytes, oldAddr, err := buildTable([][]byte{cOld.Data()})
			require.NoError(t, err)
			pOld, err := oldGen.WriteTableFile(ctx, oldAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(oldBytes)), uint64(len(oldBytes)), nil
			})
			require.NoError(t, err)
			require.NoError(t, oldGen.AddTableFilesToManifest(ctx, map[string]int{oldAddr.String(): 1}, noopGetAddrs))
			require.NoError(t, pOld.Close())

			inCallback := make(chan struct{})
			proceedPut := make(chan struct{})
			getDone := make(chan error, 1)
			go func() {
				getDone <- oldGen.GetMany(ctx, hash.NewHashSet(cOld.Hash()), func(ctx context.Context, _ *chunks.Chunk) {
					close(inCallback)
					<-proceedPut
					cNew := chunks.NewChunk([]byte("begingc-cb-new"))
					if perr := gcs.Put(ctx, cNew, noopGetAddrs); perr != nil {
						getDone <- perr
					}
				})
			}()

			<-inCallback
			beginDone := make(chan error, 1)
			go func() {
				beginDone <- oldGen.BeginGC(ctx, func(hash.Hash) bool { return false }, chunks.GCMode_Full)
			}()

			// Wait until oldGen.BeginGC enters drainOutstandingReads (gcInstallPending==true).
			deadline := time.Now().Add(5 * time.Second)
			for time.Now().Before(deadline) {
				oldGen.mu.RLock()
				waiting := oldGen.gcInstallPending
				oldGen.mu.RUnlock()
				if waiting {
					break
				}
				time.Sleep(5 * time.Millisecond)
			}
			close(proceedPut)

			select {
			case gerr := <-getDone:
				require.NoError(t, gerr)
			case <-time.After(10 * time.Second):
				t.Fatal("generational Put inside oldGen GetMany callback deadlocked with oldGen.BeginGC")
			}
			select {
			case berr := <-beginDone:
				require.NoError(t, berr)
			case <-time.After(10 * time.Second):
				t.Fatal("oldGen.BeginGC deadlocked draining reader")
			}
			oldGen.EndGC(chunks.GCMode_Full)

			require.NoError(t, gcs.Close())
			require.Equal(t, uint64(0), qNew.Usage())
			require.Equal(t, uint64(0), qOld.Usage())
		})

		t.Run("second_root_after_first_recovery_rebase_failure_does_not_return_stale_root", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), nomsDir, defaultMemTableSize, 64, q, false)
			require.NoError(t, err)

			cA := chunks.NewChunk([]byte("second-root-A"))
			require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
			ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			cB := chunks.NewChunk([]byte("second-root-B"))
			require.NoError(t, st.Put(ctx, cB, noopGetAddrs))
			errDirSync := errors.New("injected dir-sync failure")
			setTestSyncManifestDir(t, func(d, reason string) error {
				if d == nomsDir && reason == "manifest_rename" {
					return errDirSync
				}
				return nil
			})
			ok, err = st.Commit(ctx, cB.Hash(), cA.Hash())
			require.ErrorIs(t, err, errDirSync)
			require.False(t, ok)
			setTestSyncManifestDir(t, nil)

			// First recovery clears dirSyncUncertain then fails rebase.
			errRebase := errors.New("injected rebase failure after dir-sync")
			st.mu.Lock()
			st._testRebaseHook = func([]tableSpec) error { return errRebase }
			st.mu.Unlock()
			require.ErrorIs(t, st.Rebase(ctx), errRebase)

			st.mu.Lock()
			st._testRebaseHook = nil
			st.mu.Unlock()

			// Root() MUST still observe durable root B (NOT stale A with nil error)!
			gotRoot, err := st.Root(ctx)
			require.NoError(t, err)
			require.Equal(t, cB.Hash(), gotRoot)

			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("overwrite_store_manifest_rejects_adding_zero_chunk_journal", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)

			cA := chunks.NewChunk([]byte("ovr-zero-j-A"))
			require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
			ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			// Full GC compacts A and retires journal.
			compBytes, compAddr, err := buildTable([][]byte{cA.Data()})
			require.NoError(t, err)
			pComp, err := st.WriteTableFile(ctx, compAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(compBytes)), uint64(len(compBytes)), nil
			})
			require.NoError(t, err)
			require.NoError(t, st.swapTables(ctx, []tableSpec{{name: compAddr, chunkCount: 1}}, chunks.GCMode_Full, nil))
			require.NoError(t, pComp.Close())

			// Duplicate Put + Commit initializes an active 0-chunk journalWriter.
			require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
			ok, err = st.Commit(ctx, cA.Hash(), cA.Hash())
			require.NoError(t, err)
			require.True(t, ok)

			// OverwriteStoreManifest attempting to add journalAddr:1 with 0 committed chunks MUST fail!
			err = OverwriteStoreManifest(ctx, st, cA.Hash(), map[hash.Hash]uint32{compAddr: 1, journalAddr: 1}, nil)
			require.ErrorIs(t, err, ErrManifestSpecMissingTableFile)

			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("plain_local_conjoin_defers_when_v5_lock_indicates_hidden_appendix", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), nomsDir, defaultMemTableSize, 64, q, false)
			require.NoError(t, err)

			c1 := chunks.NewChunk([]byte("local-conjoin-app-1"))
			c2 := chunks.NewChunk([]byte("local-conjoin-app-2"))
			c3 := chunks.NewChunk([]byte("local-conjoin-app-3"))
			t1Bytes, t1Addr, err := buildTable([][]byte{c1.Data()})
			require.NoError(t, err)
			t2Bytes, t2Addr, err := buildTable([][]byte{c2.Data()})
			require.NoError(t, err)
			t3Bytes, t3Addr, err := buildTable([][]byte{c3.Data()})
			require.NoError(t, err)
			for _, item := range []struct {
				addr hash.Hash
				data []byte
			}{{t1Addr, t1Bytes}, {t2Addr, t2Bytes}, {t3Addr, t3Bytes}} {
				p, err := st.WriteTableFile(ctx, item.addr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
					return io.NopCloser(bytes.NewReader(item.data)), uint64(len(item.data)), nil
				})
				require.NoError(t, err)
				require.NoError(t, st.AddTableFilesToManifest(ctx, map[string]int{item.addr.String(): 1}, noopGetAddrs))
				require.NoError(t, p.Close())
			}

			op := &conjoinOperation{}
			st.mu.Lock()
			upstreamBefore := st.upstream
			require.NoError(t, op.prepareConjoin(ctx, &specificFilesConjoiner{targetStorageIds: []hash.Hash{t1Addr, t2Addr}}, upstreamBefore, st.tables))
			st.mu.Unlock()
			require.NoError(t, op.conjoin(ctx, st.fatalBehavior, st.persister, st.stats))

			// Reclassify t1 as appendix via OverwriteStoreManifest on plain-local V5 fileManifest.
			require.NoError(t, OverwriteStoreManifest(ctx, st, upstreamBefore.root, map[hash.Hash]uint32{t2Addr: 1, t3Addr: 1}, map[hash.Hash]uint32{t1Addr: 1}))

			// Retry against V5 fileManifest returns appendix==nil with lock hash encoding t1;
			// conjoin MUST detect the mismatch and defer (landed==false)!
			st.mu.Lock()
			_, _, landed, err := op.updateManifest(ctx, st.fatalBehavior, upstreamBefore, st.manifest, st.stats)
			st.mu.Unlock()
			require.NoError(t, err)
			require.False(t, landed, "plain-local conjoin retry must defer when V5 lock does not match appendix-free specs")
			if op.conjoinedSrc != nil {
				require.NoError(t, op.conjoinedSrc.close())
			}

			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("malformed_manifest_root_returns_corrupt_error_and_releases_lock_during_prune", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), nomsDir, defaultMemTableSize, 64, q, false)
			require.NoError(t, err)

			cA := chunks.NewChunk([]byte("corrupt-root-prune-A"))
			tABytes, tAAddr, err := buildTable([][]byte{cA.Data()})
			require.NoError(t, err)
			pA, err := st.WriteTableFile(ctx, tAAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(tABytes)), uint64(len(tABytes)), nil
			})
			require.NoError(t, err)
			require.NoError(t, st.AddTableFilesToManifest(ctx, map[string]int{tAAddr.String(): 1}, noopGetAddrs))
			require.NoError(t, pA.Close())

			// Corrupt the root field in the V5 manifest on disk to invalid base32.
			manPath := filepath.Join(nomsDir, manifestFileName)
			raw, err := os.ReadFile(manPath)
			require.NoError(t, err)
			parts := strings.Split(string(raw), ":")
			require.GreaterOrEqual(t, len(parts), 5)
			parts[3] = "!!!invalid-root-hash!!!"
			require.NoError(t, os.WriteFile(manPath, []byte(strings.Join(parts, ":")), 0666))

			// PruneTableFiles must return ErrCorruptManifest WITHOUT panicking,
			// delete zero table files, and release fm.lock!
			err = st.PruneTableFiles(ctx)
			require.ErrorIs(t, err, ErrCorruptManifest)

			_, statErr := os.Stat(filepath.Join(nomsDir, tAAddr.String()))
			require.NoError(t, statErr, "corrupt manifest must not cause prune to unlink table files")

			// Verify lock was released by restoring manifest and running LockManifest cleanly.
			require.NoError(t, os.WriteFile(manPath, raw, 0666))
			locker, ok := st.manifest.(manifestLocker)
			require.True(t, ok)
			lm, err := locker.LockManifest(ctx)
			require.NoError(t, err, "manifest lock must not be stranded after corrupt root parse error")
			require.NoError(t, lm.unlock())

			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("overwrite_before_gc_and_nowork_update_manifest_during_gc_aborts_swap", func(t *testing.T) {
			dir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, 64, q, false)
			require.NoError(t, err)

			cA := chunks.NewChunk([]byte("gc-ovr-ok-A"))
			cB := chunks.NewChunk([]byte("gc-ovr-ok-B"))
			require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
			require.NoError(t, st.Put(ctx, cB, noopGetAddrs))
			ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			// Publish root B with OverwriteStoreManifest immediately BEFORE BeginGC,
			// keeping identical tables and leaving st.upstream at A so GC samples A.
			st.mu.RLock()
			specsMap := make(map[hash.Hash]uint32, len(st.upstream.specs))
			var existingSpec tableSpec
			for _, s := range st.upstream.specs {
				specsMap[s.name] = s.chunkCount
				existingSpec = s
			}
			st.mu.RUnlock()
			require.NoError(t, OverwriteStoreManifest(ctx, st, cB.Hash(), specsMap, nil))

			require.NoError(t, st.BeginGC(ctx, func(hash.Hash) bool { return false }, chunks.GCMode_Full))
			sampledRoot, err := st.Root(ctx)
			require.NoError(t, err)
			require.Equal(t, cA.Hash(), sampledRoot)

			// Write table file containing only A (as GC marked for A).
			compABytes, compAAddr, err := buildTable([][]byte{cA.Data()})
			require.NoError(t, err)
			pCompA, err := st.WriteTableFile(ctx, compAAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(compABytes)), uint64(len(compABytes)), nil
			})
			require.NoError(t, err)

			// A no-work UpdateManifest during GC adopts B via installUpstreamLocked;
			// swapTables MUST still abort instead of publishing A-only tables under B.
			_, err = st.UpdateManifest(ctx, map[hash.Hash]uint32{existingSpec.name: existingSpec.chunkCount})
			require.NoError(t, err)

			err = st.swapTables(ctx, []tableSpec{{name: compAAddr, chunkCount: 1}}, chunks.GCMode_Full, nil)
			require.Error(t, err, "swapTables must abort after no-work UpdateManifest installs an unsampled root during GC")
			require.NoError(t, pCompA.Close())
			st.EndGC(chunks.GCMode_Full)

			require.NoError(t, st.PruneTableFiles(ctx))
			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())

			// Reopen after prune and verify root B and chunk B remain intact.
			q2 := NewUnlimitedMemQuotaProvider()
			st2, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dir, defaultMemTableSize, 64, q2, false)
			require.NoError(t, err)
			gotRoot, err := st2.Root(ctx)
			require.NoError(t, err)
			require.Equal(t, cB.Hash(), gotRoot)
			gotB, err := st2.Get(ctx, cB.Hash())
			require.NoError(t, err)
			require.Equal(t, cB.Data(), gotB.Data())
			require.NoError(t, st2.Close())
			require.Equal(t, uint64(0), q2.Usage())
		})

		t.Run("removing_journal_appendix_with_uncommitted_spill_after_table_add_sets_gc_expired", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)

			cA := chunks.NewChunk([]byte("rem-j-spill-A"))
			tABytes, tAAddr, err := buildTable([][]byte{cA.Data()})
			require.NoError(t, err)
			pA, err := st.WriteTableFile(ctx, tAAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(tABytes)), uint64(len(tABytes)), nil
			})
			require.NoError(t, err)
			require.NoError(t, st.AddTableFilesToManifest(ctx, map[string]int{tAAddr.String(): 1}, noopGetAddrs))
			require.NoError(t, pA.Close())

			cInit := chunks.NewChunk([]byte("rem-j-spill-init"))
			require.NoError(t, st.Put(ctx, cInit, noopGetAddrs))
			ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			// Classify journalAddr as an appendix while keeping root A and tAAddr.
			require.NoError(t, OverwriteStoreManifest(ctx, st, cA.Hash(),
				map[hash.Hash]uint32{tAAddr: 1},
				map[hash.Hash]uint32{journalAddr: 1},
			))
			require.NoError(t, st.Rebase(ctx))

			// Spill X into the published journal, then add an unrelated table T2 so
			// tables.novel becomes empty (journalAddr is already in upstream specs)
			// while j.wr still holds uncommitted X.
			cX := chunks.NewChunk([]byte("rem-j-spill-X"))
			require.NoError(t, st.Put(ctx, cX, noopGetAddrs))
			st.mu.Lock()
			ts, _, err := st.tables.append(ctx, st.fatalBehavior, st.memtable, st.refCheck, nil, st.hasCache, st.stats)
			require.NoError(t, err)
			st.tables = ts
			st.memtable = nil
			st.mu.Unlock()

			cT2 := chunks.NewChunk([]byte("rem-j-spill-T2"))
			t2Bytes, t2Addr, err := buildTable([][]byte{cT2.Data()})
			require.NoError(t, err)
			p2, err := st.WriteTableFile(ctx, t2Addr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(t2Bytes)), uint64(len(t2Bytes)), nil
			})
			require.NoError(t, err)
			require.NoError(t, st.AddTableFilesToManifest(ctx, map[string]int{t2Addr.String(): 1}, noopGetAddrs))
			require.NoError(t, p2.Close())

			st.mu.RLock()
			require.Empty(t, st.tables.novel, "precondition: tables.novel must be empty after table add")
			st.mu.RUnlock()

			// Clear appendix: removes journalAddr, retiring j.wr with uncommitted X.
			_, err = st.UpdateManifestWithAppendix(ctx, nil, ManifestAppendixOption_Set)
			require.NoError(t, err)

			// Commit(A, A) MUST return ErrGCGenerationExpired rather than (true, nil) with X dropped!
			ok, err = st.Commit(ctx, cA.Hash(), cA.Hash())
			require.ErrorIs(t, err, chunks.ErrGCGenerationExpired)
			require.False(t, ok)

			hasX, err := st.Has(ctx, cX.Hash())
			require.NoError(t, err)
			require.False(t, hasX)

			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("journal_root_errors_when_journal_and_backing_disagree_and_survives_failed_rebase", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)

			cA := chunks.NewChunk([]byte("j-disagree-A"))
			require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
			ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			cB := chunks.NewChunk([]byte("j-disagree-B"))
			require.NoError(t, st.Put(ctx, cB, noopGetAddrs))
			ok, err = st.Commit(ctx, cB.Hash(), cA.Hash())
			require.NoError(t, err)
			require.True(t, ok)

			// Publish empty root to backing manifest, then fail journal root write so
			// backing has empty while chunk_journal still ends at B.
			cj := st.chunkJournal()
			origF := cj.wr.journal.f
			roF, err := os.Open(cj.wr.path)
			require.NoError(t, err)
			cj.wr.journal.f = roF

			ok, err = st.Commit(ctx, hash.Hash{}, cB.Hash())
			require.Error(t, err)
			require.False(t, ok)

			cj.wr.journal.f = origF
			require.NoError(t, roF.Close())

			// Root() MUST return an error while chunk_journal (B) and backing (empty) disagree!
			_, err = st.Root(ctx)
			require.Error(t, err, "Root() must not report empty when immediate reopen would replay B")

			// Make Rebase() repair the journal (clearing j.backingUncertain) then fail
			// table rebase; subsequent Root() MUST still return empty (NOT stale B!).
			errRebase := errors.New("injected rebase error after journal repair")
			st.mu.Lock()
			st._testRebaseHook = func([]tableSpec) error { return errRebase }
			st.mu.Unlock()
			require.ErrorIs(t, st.Rebase(ctx), errRebase)

			st.mu.Lock()
			st._testRebaseHook = nil
			st.mu.Unlock()

			gotRoot, err := st.Root(ctx)
			require.NoError(t, err)
			require.Equal(t, hash.Hash{}, gotRoot, "Root() after failed table rebase must return repaired empty root, not stale B")

			require.NoError(t, st.Rebase(ctx))
			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("oldgen_get_many_callback_with_pending_oldgen_recovery_returns_retryable_instead_of_deadlocking", func(t *testing.T) {
			newDir := makeInitializedLocalDir(t)
			oldDir := makeInitializedLocalDir(t)
			qNew := NewUnlimitedMemQuotaProvider()
			qOld := NewUnlimitedMemQuotaProvider()

			newGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), newDir, defaultMemTableSize, 64, qNew, false)
			require.NoError(t, err)
			oldGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), oldDir, defaultMemTableSize, 64, qOld, false)
			require.NoError(t, err)
			gcs := NewGenerationalCS(oldGen, newGen, nil)

			cOld1 := chunks.NewChunk([]byte("cb-pend-old-1"))
			require.NoError(t, oldGen.Put(ctx, cOld1, noopGetAddrs))
			ok, err := oldGen.Commit(ctx, cOld1.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			// Leave a root-changing oldGen commit awaiting reconciliation.
			cOld2 := chunks.NewChunk([]byte("cb-pend-old-2"))
			require.NoError(t, oldGen.Put(ctx, cOld2, noopGetAddrs))
			errDirSync := errors.New("injected oldGen dir-sync failure")
			setTestSyncManifestDir(t, func(d, reason string) error {
				if d == oldDir && reason == "manifest_rename" {
					return errDirSync
				}
				return nil
			})
			ok, err = oldGen.Commit(ctx, cOld2.Hash(), cOld1.Hash())
			require.ErrorIs(t, err, errDirSync)
			require.False(t, ok)
			setTestSyncManifestDir(t, nil)

			inCallback := make(chan struct{})
			proceedPut := make(chan struct{})
			var cbPutErr error
			getDone := make(chan error, 1)
			go func() {
				getDone <- oldGen.GetMany(ctx, hash.NewHashSet(cOld1.Hash()), func(ctx context.Context, _ *chunks.Chunk) {
					close(inCallback)
					<-proceedPut
					cNew := chunks.NewChunk([]byte("cb-pend-new"))
					cbPutErr = gcs.Put(ctx, cNew, noopGetAddrs)
				})
			}()

			<-inCallback
			beginDone := make(chan error, 1)
			go func() {
				beginDone <- oldGen.BeginGC(ctx, func(hash.Hash) bool { return false }, chunks.GCMode_Full)
			}()

			deadline := time.Now().Add(5 * time.Second)
			for time.Now().Before(deadline) {
				oldGen.mu.RLock()
				waiting := oldGen.gcInstallPending
				oldGen.mu.RUnlock()
				if waiting {
					break
				}
				time.Sleep(5 * time.Millisecond)
			}
			close(proceedPut)

			select {
			case gerr := <-getDone:
				require.NoError(t, gerr)
			case <-time.After(10 * time.Second):
				t.Fatal("gcs.Put inside oldGen.GetMany callback deadlocked with pending oldGen recovery")
			}
			require.ErrorIs(t, cbPutErr, chunks.ErrGCGenerationExpired, "gcs.Put during active oldGen reader with pending recovery must return retryable ErrGCGenerationExpired")

			select {
			case berr := <-beginDone:
				require.NoError(t, berr)
			case <-time.After(10 * time.Second):
				t.Fatal("oldGen.BeginGC deadlocked draining reader")
			}
			oldGen.EndGC(chunks.GCMode_Full)

			// After callback exited and recovery finished, retry succeeds cleanly.
			cNew2 := chunks.NewChunk([]byte("cb-pend-new-retry"))
			require.NoError(t, gcs.Put(ctx, cNew2, noopGetAddrs))

			require.NoError(t, gcs.Close())
			require.Equal(t, uint64(0), qNew.Usage())
			require.Equal(t, uint64(0), qOld.Usage())
		})

		t.Run("write_table_file_rejects_reserved_journal_filename", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)

			cA := chunks.NewChunk([]byte("reserved-j-A"))
			require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
			ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			payload := []byte("not-a-journal")
			for _, badName := range []string{chunks.JournalFileID, chunks.JournalFileID + ArchiveFileSuffix} {
				_, werr := st.WriteTableFile(ctx, badName, 0, 1, nil, func() (io.ReadCloser, uint64, error) {
					return io.NopCloser(bytes.NewReader(payload)), uint64(len(payload)), nil
				})
				require.Error(t, werr, "WriteTableFile must reject reserved journal filename %s", badName)
			}

			// Active journal writer must remain intact and survive reopen.
			cB := chunks.NewChunk([]byte("reserved-j-B"))
			require.NoError(t, st.Put(ctx, cB, noopGetAddrs))
			ok, err = st.Commit(ctx, cB.Hash(), cA.Hash())
			require.NoError(t, err)
			require.True(t, ok)
			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())

			q2 := NewUnlimitedMemQuotaProvider()
			st2, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q2, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)
			gotRoot, err := st2.Root(ctx)
			require.NoError(t, err)
			require.Equal(t, cB.Hash(), gotRoot)
			require.NoError(t, st2.Close())
			require.Equal(t, uint64(0), q2.Usage())
		})

		t.Run("appendix_journal_removal_with_unsupported_prune_dirsync_remains_writable", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)

			cA := chunks.NewChunk([]byte("win-app-rem-A"))
			tABytes, tAAddr, err := buildTable([][]byte{cA.Data()})
			require.NoError(t, err)
			pA, err := st.WriteTableFile(ctx, tAAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(tABytes)), uint64(len(tABytes)), nil
			})
			require.NoError(t, err)
			require.NoError(t, st.AddTableFilesToManifest(ctx, map[string]int{tAAddr.String(): 1}, noopGetAddrs))
			require.NoError(t, pA.Close())

			cInit := chunks.NewChunk([]byte("win-app-rem-init"))
			require.NoError(t, st.Put(ctx, cInit, noopGetAddrs))
			ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			require.NoError(t, OverwriteStoreManifest(ctx, st, cA.Hash(),
				map[hash.Hash]uint32{tAAddr: 1},
				map[hash.Hash]uint32{journalAddr: 1},
			))
			require.NoError(t, st.Rebase(ctx))

			// Simulate Windows where prune dir sync returns ErrDirSyncUnsupported.
			setTestSyncManifestDir(t, func(d, reason string) error {
				if d == nomsDir && reason == "prune" {
					return ErrDirSyncUnsupported
				}
				return nil
			})

			// Clearing appendix must complete cleanly via unreclaimed-orphan fallback
			// without wedging subsequent Put/Commit calls!
			_, err = st.UpdateManifestWithAppendix(ctx, nil, ManifestAppendixOption_Set)
			require.NoError(t, err)

			cNext := chunks.NewChunk([]byte("win-app-rem-next"))
			require.NoError(t, st.Put(ctx, cNext, noopGetAddrs))
			ok, err = st.Commit(ctx, cNext.Hash(), cA.Hash())
			require.NoError(t, err)
			require.True(t, ok)

			setTestSyncManifestDir(t, nil)
			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("intervening_table_add_on_v5_hidden_appendix_preserves_appendix_and_defers_conjoin", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), nomsDir, defaultMemTableSize, 64, q, false)
			require.NoError(t, err)

			c1 := chunks.NewChunk([]byte("v5-add-1"))
			c2 := chunks.NewChunk([]byte("v5-add-2"))
			c3 := chunks.NewChunk([]byte("v5-add-3"))
			c4 := chunks.NewChunk([]byte("v5-add-4"))
			t1Bytes, t1Addr, err := buildTable([][]byte{c1.Data()})
			require.NoError(t, err)
			t2Bytes, t2Addr, err := buildTable([][]byte{c2.Data()})
			require.NoError(t, err)
			t3Bytes, t3Addr, err := buildTable([][]byte{c3.Data()})
			require.NoError(t, err)
			t4Bytes, t4Addr, err := buildTable([][]byte{c4.Data()})
			require.NoError(t, err)

			for _, item := range []struct {
				addr hash.Hash
				data []byte
			}{{t1Addr, t1Bytes}, {t2Addr, t2Bytes}, {t3Addr, t3Bytes}} {
				p, err := st.WriteTableFile(ctx, item.addr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
					return io.NopCloser(bytes.NewReader(item.data)), uint64(len(item.data)), nil
				})
				require.NoError(t, err)
				require.NoError(t, st.AddTableFilesToManifest(ctx, map[string]int{item.addr.String(): 1}, noopGetAddrs))
				require.NoError(t, p.Close())
			}

			op := &conjoinOperation{}
			st.mu.Lock()
			upstreamBefore := st.upstream
			require.NoError(t, op.prepareConjoin(ctx, &specificFilesConjoiner{targetStorageIds: []hash.Hash{t1Addr, t2Addr}}, upstreamBefore, st.tables))
			st.mu.Unlock()
			require.NoError(t, op.conjoin(ctx, st.fatalBehavior, st.persister, st.stats))

			// Reclassify t1 as appendix via OverwriteStoreManifest on V5 fileManifest.
			require.NoError(t, OverwriteStoreManifest(ctx, st, upstreamBefore.root, map[hash.Hash]uint32{t2Addr: 1, t3Addr: 1}, map[hash.Hash]uint32{t1Addr: 1}))

			// Adding an unrelated table T4 recovers and preserves t1 in the V5 appendix lock hash!
			p4, err := st.WriteTableFile(ctx, t4Addr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(t4Bytes)), uint64(len(t4Bytes)), nil
			})
			require.NoError(t, err)
			require.NoError(t, st.AddTableFilesToManifest(ctx, map[string]int{t4Addr.String(): 1}, noopGetAddrs))
			require.NoError(t, p4.Close())

			// Conjoin retry MUST recover t1 as an appendix from the preserved V5 lock hash and defer!
			st.mu.Lock()
			_, _, landed, err := op.updateManifest(ctx, st.fatalBehavior, upstreamBefore, st.manifest, st.stats)
			st.mu.Unlock()
			require.NoError(t, err)
			require.False(t, landed, "conjoin retry must defer after intervening table add preserves V5 appendix classification")
			if op.conjoinedSrc != nil {
				require.NoError(t, op.conjoinedSrc.close())
			}

			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("post_publication_unlock_error_on_conjoin_preserves_pending_spill", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), nomsDir, defaultMemTableSize, 64, q, false)
			require.NoError(t, err)

			c1 := chunks.NewChunk([]byte("conjoin-unlock-1"))
			c2 := chunks.NewChunk([]byte("conjoin-unlock-2"))
			c3 := chunks.NewChunk([]byte("conjoin-unlock-3"))
			t1Bytes, t1Addr, err := buildTable([][]byte{c1.Data()})
			require.NoError(t, err)
			t2Bytes, t2Addr, err := buildTable([][]byte{c2.Data()})
			require.NoError(t, err)
			t3Bytes, t3Addr, err := buildTable([][]byte{c3.Data()})
			require.NoError(t, err)
			for _, item := range []struct {
				addr hash.Hash
				data []byte
			}{{t1Addr, t1Bytes}, {t2Addr, t2Bytes}, {t3Addr, t3Bytes}} {
				p, err := st.WriteTableFile(ctx, item.addr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
					return io.NopCloser(bytes.NewReader(item.data)), uint64(len(item.data)), nil
				})
				require.NoError(t, err)
				require.NoError(t, st.AddTableFilesToManifest(ctx, map[string]int{item.addr.String(): 1}, noopGetAddrs))
				require.NoError(t, p.Close())
			}

			// Spill pending novel write X before conjoining [t1, t2].
			cX := chunks.NewChunk([]byte("conjoin-unlock-pending-X"))
			require.NoError(t, st.Put(ctx, cX, noopGetAddrs))
			st.mu.Lock()
			ts, _, err := st.tables.append(ctx, st.fatalBehavior, st.memtable, st.refCheck, nil, st.hasCache, st.stats)
			require.NoError(t, err)
			st.tables = ts
			st.memtable = nil
			st.mu.Unlock()

			// Inject post-publication unlock failure on ConjoinTableFiles([t1, t2]).
			errUnlock := errors.New("injected conjoin unlock error")
			hook := func(d string) error {
				if d == nomsDir {
					return errUnlock
				}
				return nil
			}
			_testFileManifestUnlockHook.Store(&hook)
			t.Cleanup(func() { _testFileManifestUnlockHook.Store(nil) })

			_, err = st.ConjoinTableFiles(ctx, []hash.Hash{t1Addr, t2Addr})
			require.ErrorIs(t, err, errUnlock)
			_testFileManifestUnlockHook.Store(nil)

			// Pending spill X MUST survive recovery and commit cleanly without ErrGCGenerationExpired!
			ok, err := st.Commit(ctx, cX.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("visit_journal_reader_chunks_accepts_trailing_zero_padding", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)

			cA := chunks.NewChunk([]byte("visit-zero-pad-A"))
			require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
			ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			cj := st.chunkJournal()
			rdr, sz, err := cj.wr.committedSnapshot(ctx, dherrors.FatalBehaviorError)
			require.NoError(t, err)
			raw, err := io.ReadAll(rdr)
			require.NoError(t, err)
			require.NoError(t, rdr.Close())
			require.Equal(t, int(sz), len(raw))

			// Append valid zero padding as present in a prepared journal file.
			padded := append(raw, make([]byte, 64)...)
			var visited []hash.Hash
			err = VisitJournalReaderChunks(ctx, bytes.NewReader(padded), 0, func(chk CompressedChunk) error {
				visited = append(visited, chk.H)
				return nil
			})
			require.NoError(t, err, "VisitJournalReaderChunks must preserve zero-padding acceptance")
			require.Equal(t, []hash.Hash{cA.Hash()}, visited)

			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("root_changing_overwrite_between_full_gc_swaps_is_rejected", func(t *testing.T) {
			newDir := makeInitializedLocalDir(t)
			oldDir := makeInitializedLocalDir(t)
			qNew := NewUnlimitedMemQuotaProvider()
			qOld := NewUnlimitedMemQuotaProvider()

			newGen, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), newDir, qNew, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)
			oldGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), oldDir, defaultMemTableSize, 64, qOld, false)
			require.NoError(t, err)
			gcs := NewGenerationalCS(oldGen, newGen, nil)

			// Seed oldGen with live chunk A and unreachable chunk B; newGen root is A.
			cA := chunks.NewChunk([]byte("gen-full-ovr-A"))
			cB := chunks.NewChunk([]byte("gen-full-ovr-B"))
			require.NoError(t, oldGen.Put(ctx, cA, noopGetAddrs))
			require.NoError(t, oldGen.Put(ctx, cB, noopGetAddrs))
			ok, err := oldGen.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			cNewLive := chunks.NewChunk([]byte("gen-full-ovr-new"))
			require.NoError(t, gcs.Put(ctx, cNewLive, noopGetAddrs))
			ok, err = gcs.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			require.NoError(t, gcs.BeginGC(ctx, func(hash.Hash) bool { return false }, chunks.GCMode_Full))

			// Prepare A-only compacted tables for newGen and oldGen (GC marked only A).
			newCompBytes, newCompAddr, err := buildTable([][]byte{cA.Data()})
			require.NoError(t, err)
			pNewComp, err := newGen.WriteTableFile(ctx, newCompAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(newCompBytes)), uint64(len(newCompBytes)), nil
			})
			require.NoError(t, err)
			oldCompBytes, oldCompAddr, err := buildTable([][]byte{cA.Data()})
			require.NoError(t, err)
			pOldComp, err := oldGen.WriteTableFile(ctx, oldCompAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(oldCompBytes)), uint64(len(oldCompBytes)), nil
			})
			require.NoError(t, err)

			// First full-GC finalizer swaps newGen cleanly.
			require.NoError(t, newGen.swapTables(ctx, []tableSpec{{name: newCompAddr, chunkCount: 1}}, chunks.GCMode_Full, nil))
			require.NoError(t, pNewComp.Close())

			// Pause between newGen swap and oldGen swap: root-changing OverwriteStoreManifest
			// on newGen to B (which exists only in oldGen and is about to be collected) MUST
			// be rejected BEFORE publication!
			err = OverwriteStoreManifest(ctx, newGen, cB.Hash(), map[hash.Hash]uint32{newCompAddr: 1}, nil)
			require.Error(t, err, "root-changing OverwriteStoreManifest during GC must fail before publication")

			// Complete oldGen swap and EndGC; root must remain A and stay readable across prune+reopen.
			require.NoError(t, oldGen.swapTables(ctx, []tableSpec{{name: oldCompAddr, chunkCount: 1}}, chunks.GCMode_Full, nil))
			require.NoError(t, pOldComp.Close())
			gcs.EndGC(chunks.GCMode_Full)

			require.NoError(t, gcs.PruneTableFiles(ctx))
			require.NoError(t, gcs.Close())
			require.Equal(t, uint64(0), qNew.Usage())
			require.Equal(t, uint64(0), qOld.Usage())

			qNew2 := NewUnlimitedMemQuotaProvider()
			qOld2 := NewUnlimitedMemQuotaProvider()
			newGen2, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), newDir, qNew2, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)
			oldGen2, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), oldDir, defaultMemTableSize, 64, qOld2, false)
			require.NoError(t, err)
			gcs2 := NewGenerationalCS(oldGen2, newGen2, nil)
			gotRoot, err := gcs2.Root(ctx)
			require.NoError(t, err)
			require.Equal(t, cA.Hash(), gotRoot)
			gotA, err := gcs2.Get(ctx, cA.Hash())
			require.NoError(t, err)
			require.Equal(t, cA.Data(), gotA.Data())
			require.NoError(t, gcs2.Close())
			require.Equal(t, uint64(0), qNew2.Usage())
			require.Equal(t, uint64(0), qOld2.Usage())
		})

		t.Run("oldgen_get_many_callback_concurrent_prune_does_not_deadlock", func(t *testing.T) {
			newDir := makeInitializedLocalDir(t)
			oldDir := makeInitializedLocalDir(t)
			qNew := NewUnlimitedMemQuotaProvider()
			qOld := NewUnlimitedMemQuotaProvider()

			newGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), newDir, defaultMemTableSize, 64, qNew, false)
			require.NoError(t, err)
			oldGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), oldDir, defaultMemTableSize, 64, qOld, false)
			require.NoError(t, err)
			gcs := NewGenerationalCS(oldGen, newGen, nil)

			cOld1 := chunks.NewChunk([]byte("cb-prune-old-1"))
			require.NoError(t, oldGen.Put(ctx, cOld1, noopGetAddrs))
			ok, err := oldGen.Commit(ctx, cOld1.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			// Leave a root-changing oldGen commit awaiting reconciliation.
			cOld2 := chunks.NewChunk([]byte("cb-prune-old-2"))
			require.NoError(t, oldGen.Put(ctx, cOld2, noopGetAddrs))
			errDirSync := errors.New("injected oldGen dir-sync failure for prune")
			setTestSyncManifestDir(t, func(d, reason string) error {
				if d == oldDir && reason == "manifest_rename" {
					return errDirSync
				}
				return nil
			})
			ok, err = oldGen.Commit(ctx, cOld2.Hash(), cOld1.Hash())
			require.ErrorIs(t, err, errDirSync)
			require.False(t, ok)
			setTestSyncManifestDir(t, nil)

			inCallback := make(chan struct{})
			proceedPut := make(chan struct{})
			var cbPutErr error
			getDone := make(chan error, 1)
			go func() {
				getDone <- oldGen.GetMany(ctx, hash.NewHashSet(cOld1.Hash()), func(ctx context.Context, _ *chunks.Chunk) {
					close(inCallback)
					<-proceedPut
					cNew := chunks.NewChunk([]byte("cb-prune-new"))
					cbPutErr = gcs.Put(ctx, cNew, noopGetAddrs)
				})
			}()

			<-inCallback
			pruneDone := make(chan error, 1)
			go func() {
				pruneDone <- oldGen.PruneTableFiles(ctx)
			}()

			// Wait until oldGen.PruneTableFiles finishes reconciliation and blocks in
			// oldTables.close() (tracked by pendingCloses > 0 without holding oldGen.mu).
			deadline := time.Now().Add(5 * time.Second)
			reachedClose := false
			for time.Now().Before(deadline) {
				oldGen.mu.RLock()
				reachedClose = oldGen.pendingCloses > 0
				oldGen.mu.RUnlock()
				if reachedClose {
					break
				}
				time.Sleep(5 * time.Millisecond)
			}
			require.True(t, reachedClose, "oldGen.PruneTableFiles must reach unlocked oldTables.close() while oldGen.GetMany callback is paused")
			close(proceedPut)

			select {
			case gerr := <-getDone:
				require.NoError(t, gerr)
			case <-time.After(10 * time.Second):
				t.Fatal("gcs.Put inside oldGen.GetMany callback deadlocked with concurrent oldGen.PruneTableFiles")
			}
			if cbPutErr != nil {
				require.ErrorIs(t, cbPutErr, chunks.ErrGCGenerationExpired)
			}

			select {
			case perr := <-pruneDone:
				require.NoError(t, perr)
			case <-time.After(10 * time.Second):
				t.Fatal("oldGen.PruneTableFiles deadlocked waiting for oldTables.close()")
			}

			// Subsequent write + commit must succeed cleanly.
			cNew2 := chunks.NewChunk([]byte("cb-prune-new-commit"))
			require.NoError(t, gcs.Put(ctx, cNew2, noopGetAddrs))
			ok, err = gcs.Commit(ctx, cNew2.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			require.NoError(t, gcs.Close())
			require.Equal(t, uint64(0), qNew.Usage())
			require.Equal(t, uint64(0), qOld.Usage())
		})

		t.Run("zero_chunk_journal_root_errors_when_journal_and_backing_disagree", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)

			cA := chunks.NewChunk([]byte("zero-j-disagree-A"))
			cB := chunks.NewChunk([]byte("zero-j-disagree-B"))
			require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
			require.NoError(t, st.Put(ctx, cB, noopGetAddrs))
			ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			// Compact both A and B into one table and retire the journal.
			compBytes, compAddr, err := buildTable([][]byte{cA.Data(), cB.Data()})
			require.NoError(t, err)
			pComp, err := st.WriteTableFile(ctx, compAddr.String(), 0, 2, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(compBytes)), uint64(len(compBytes)), nil
			})
			require.NoError(t, err)
			require.NoError(t, st.swapTables(ctx, []tableSpec{{name: compAddr, chunkCount: 2}}, chunks.GCMode_Full, nil))
			require.NoError(t, pComp.Close())

			// Duplicate Put(A) + Commit(A, A) initializes a 0-chunk journal whose
			// committed root is A while backing manifest specs omit journalAddr.
			require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
			ok, err = st.Commit(ctx, cA.Hash(), cA.Hash())
			require.NoError(t, err)
			require.True(t, ok)
			cj := st.chunkJournal()
			require.NotNil(t, cj.wr)
			require.Equal(t, uint32(0), cj.wr.committedCount())

			// Let Commit(B, A) publish B to the backing manifest, then fail the journal root write.
			origF := cj.wr.journal.f
			roF, err := os.Open(cj.wr.path)
			require.NoError(t, err)
			cj.wr.journal.f = roF

			ok, err = st.Commit(ctx, cB.Hash(), cA.Hash())
			require.Error(t, err)
			require.False(t, ok)

			cj.wr.journal.f = origF
			require.NoError(t, roF.Close())

			// Root() MUST return an error rather than reporting B while reopen replays A!
			_, err = st.Root(ctx)
			require.Error(t, err, "Root() must detect zero-chunk journal vs backing manifest disagreement")

			// Verify immediate crash reopen actually replays A from the 0-chunk journal.
			crashDir := copyStoreSnapshotWithoutClose(t, nomsDir)
			qCrash := NewUnlimitedMemQuotaProvider()
			reopened, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), crashDir, qCrash, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)
			crashRoot, err := reopened.Root(ctx)
			require.NoError(t, err)
			require.Equal(t, cA.Hash(), crashRoot)
			require.NoError(t, reopened.Close())
			require.Equal(t, uint64(0), qCrash.Usage())

			// Rebase reconciles the 0-chunk journal to backing root B; Root() now reports B.
			require.NoError(t, st.Rebase(ctx))
			gotRoot, err := st.Root(ctx)
			require.NoError(t, err)
			require.Equal(t, cB.Hash(), gotRoot)

			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("v5_appendix_set_append_reopen_table_add_preserves_both_members_and_unrecoverable_fails_closed", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), nomsDir, defaultMemTableSize, 64, q, false)
			require.NoError(t, err)

			cA := chunks.NewChunk([]byte("v5-app-order-A"))
			cB := chunks.NewChunk([]byte("v5-app-order-B"))
			cC := chunks.NewChunk([]byte("v5-app-order-C"))
			cD := chunks.NewChunk([]byte("v5-app-order-D"))
			tABytes, tAAddr, err := buildTable([][]byte{cA.Data()})
			require.NoError(t, err)
			tBBytes, tBAddr, err := buildTable([][]byte{cB.Data()})
			require.NoError(t, err)
			tCBytes, tCAddr, err := buildTable([][]byte{cC.Data()})
			require.NoError(t, err)
			tDBytes, tDAddr, err := buildTable([][]byte{cD.Data()})
			require.NoError(t, err)

			writeTbl := func(target *NomsBlockStore, addr hash.Hash, data []byte) io.Closer {
				p, werr := target.WriteTableFile(ctx, addr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
					return io.NopCloser(bytes.NewReader(data)), uint64(len(data)), nil
				})
				require.NoError(t, werr)
				return p
			}

			// Set(A) -> Append(B) -> close & reopen.
			pA := writeTbl(st, tAAddr, tABytes)
			_, err = st.UpdateManifestWithAppendix(ctx, map[hash.Hash]uint32{tAAddr: 1}, ManifestAppendixOption_Set)
			require.NoError(t, err)
			require.NoError(t, pA.Close())

			pB := writeTbl(st, tBAddr, tBBytes)
			_, err = st.UpdateManifestWithAppendix(ctx, map[hash.Hash]uint32{tBAddr: 1}, ManifestAppendixOption_Append)
			require.NoError(t, err)
			require.NoError(t, pB.Close())
			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())

			// Reopen and add unrelated table C; both A and B MUST remain recognized as appendix members!
			q2 := NewUnlimitedMemQuotaProvider()
			st2, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), nomsDir, defaultMemTableSize, 64, q2, false)
			require.NoError(t, err)
			pC := writeTbl(st2, tCAddr, tCBytes)
			require.NoError(t, st2.AddTableFilesToManifest(ctx, map[string]int{tCAddr.String(): 1}, noopGetAddrs))
			require.NoError(t, pC.Close())

			st2.mu.RLock()
			appSet := st2.upstream.getAppendixSet()
			st2.mu.RUnlock()
			require.Contains(t, appSet, tAAddr, "appendix member A must survive Set -> Append -> reopen -> AddTableFilesToManifest")
			require.Contains(t, appSet, tBAddr, "appendix member B must survive Set -> Append -> reopen -> AddTableFilesToManifest")
			require.NotContains(t, appSet, tCAddr)

			// Conjoin attempting to select A or B must defer/skip them.
			var op conjoinOperation
			st2.mu.Lock()
			require.NoError(t, op.prepareConjoin(ctx, &specificFilesConjoiner{targetStorageIds: []hash.Hash{tAAddr, tBAddr}}, st2.upstream, st2.tables))
			st2.mu.Unlock()
			require.Empty(t, op.conjoinees, "prepareConjoin must exclude recovered V5 appendix members A and B")
			require.NoError(t, st2.Close())
			require.Equal(t, uint64(0), q2.Usage())

			// Corrupt the on-disk V5 manifest lock to mimic a previously written
			// reversed-order appendix lock that prefix recovery cannot identify:
			// AddTableFilesToManifest MUST fail closed rather than rewriting an appendix-free lock!
			manPath := filepath.Join(nomsDir, manifestFileName)
			raw, err := os.ReadFile(manPath)
			require.NoError(t, err)
			parts := strings.Split(string(raw), ":")
			require.GreaterOrEqual(t, len(parts), 5)
			parts[2] = hash.Of([]byte("unrecoverable-v5-appendix-lock")).String()
			require.NoError(t, os.WriteFile(manPath, []byte(strings.Join(parts, ":")), 0666))

			q3 := NewUnlimitedMemQuotaProvider()
			st3, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), nomsDir, defaultMemTableSize, 64, q3, false)
			require.NoError(t, err)
			pD := writeTbl(st3, tDAddr, tDBytes)
			err = st3.AddTableFilesToManifest(ctx, map[string]int{tDAddr.String(): 1}, noopGetAddrs)
			require.Error(t, err, "AddTableFilesToManifest must fail closed when a V5 manifest lock cannot be recovered")
			require.NoError(t, pD.Close())

			require.NoError(t, st3.Close())
			require.Equal(t, uint64(0), q3.Usage())
		})

		t.Run("oldgen_get_many_callback_concurrent_update_manifest_commit_does_not_deadlock", func(t *testing.T) {
			newDir := makeInitializedLocalDir(t)
			oldDir := makeInitializedLocalDir(t)
			qNew := NewUnlimitedMemQuotaProvider()
			qOld := NewUnlimitedMemQuotaProvider()

			newGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), newDir, defaultMemTableSize, 64, qNew, false)
			require.NoError(t, err)
			oldGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), oldDir, defaultMemTableSize, 64, qOld, false)
			require.NoError(t, err)
			gcs := NewGenerationalCS(oldGen, newGen, nil)

			cOld1 := chunks.NewChunk([]byte("cb-um-old-1"))
			require.NoError(t, oldGen.Put(ctx, cOld1, noopGetAddrs))
			ok, err := oldGen.Commit(ctx, cOld1.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			// Stage an extra table file for oldGen.UpdateManifest and leave oldGen with pending recovery.
			cOldExtra := chunks.NewChunk([]byte("cb-um-old-extra"))
			extraBytes, extraAddr, err := buildTable([][]byte{cOldExtra.Data()})
			require.NoError(t, err)
			pExtra, err := oldGen.WriteTableFile(ctx, extraAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(extraBytes)), uint64(len(extraBytes)), nil
			})
			require.NoError(t, err)
			defer pExtra.Close()

			cOld2 := chunks.NewChunk([]byte("cb-um-old-2"))
			require.NoError(t, oldGen.Put(ctx, cOld2, noopGetAddrs))
			errDirSync := errors.New("injected oldGen dir-sync failure for UpdateManifest")
			setTestSyncManifestDir(t, func(d, reason string) error {
				if d == oldDir && reason == "manifest_rename" {
					return errDirSync
				}
				return nil
			})
			ok, err = oldGen.Commit(ctx, cOld2.Hash(), cOld1.Hash())
			require.ErrorIs(t, err, errDirSync)
			require.False(t, ok)
			setTestSyncManifestDir(t, nil)

			inCallback := make(chan struct{})
			proceedCommit := make(chan struct{})
			var cbCommitOK bool
			var cbCommitErr error
			getDone := make(chan error, 1)
			go func() {
				getDone <- oldGen.GetMany(ctx, hash.NewHashSet(cOld1.Hash()), func(ctx context.Context, _ *chunks.Chunk) {
					close(inCallback)
					<-proceedCommit
					cNew := chunks.NewChunk([]byte("cb-um-new-root"))
					if perr := gcs.Put(ctx, cNew, noopGetAddrs); perr != nil {
						cbCommitErr = perr
						return
					}
					cbCommitOK, cbCommitErr = gcs.Commit(ctx, cNew.Hash(), hash.Hash{})
				})
			}()

			<-inCallback
			umDone := make(chan error, 1)
			go func() {
				_, uerr := oldGen.UpdateManifest(ctx, map[hash.Hash]uint32{extraAddr: 1})
				umDone <- uerr
			}()

			// Wait until oldGen.UpdateManifest reconciles and reaches its outer unlocked
			// deferred close (after releasing BOTH oldGen.mu and oldGen.swapMu).
			deadline := time.Now().Add(5 * time.Second)
			reachedClose := false
			for time.Now().Before(deadline) {
				oldGen.mu.RLock()
				reachedClose = oldGen.pendingCloses > 0 && !oldGen.hasPendingRecoveryLocked()
				oldGen.mu.RUnlock()
				if reachedClose {
					break
				}
				time.Sleep(5 * time.Millisecond)
			}
			require.True(t, reachedClose, "oldGen.UpdateManifest must defer oldTables.close() until after releasing swapMu")
			close(proceedCommit)

			select {
			case gerr := <-getDone:
				require.NoError(t, gerr)
			case <-time.After(10 * time.Second):
				t.Fatal("gcs.Commit inside oldGen.GetMany callback deadlocked with concurrent oldGen.UpdateManifest")
			}
			require.NoError(t, cbCommitErr)
			require.True(t, cbCommitOK)

			select {
			case uerr := <-umDone:
				require.NoError(t, uerr)
			case <-time.After(10 * time.Second):
				t.Fatal("oldGen.UpdateManifest deadlocked waiting for oldTables.close()")
			}

			require.NoError(t, gcs.Close())
			require.Equal(t, uint64(0), qNew.Usage())
			require.Equal(t, uint64(0), qOld.Usage())
		})

		t.Run("oldgen_memtable_get_many_callback_put_does_not_deadlock_and_preserves_gc_barrier", func(t *testing.T) {
			newDir := makeInitializedLocalDir(t)
			oldDir := makeInitializedLocalDir(t)
			qNew := NewUnlimitedMemQuotaProvider()
			qOld := NewUnlimitedMemQuotaProvider()

			newGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), newDir, defaultMemTableSize, 64, qNew, false)
			require.NoError(t, err)
			oldGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), oldDir, defaultMemTableSize, 64, qOld, false)
			require.NoError(t, err)
			gcs := NewGenerationalCS(oldGen, newGen, nil)

			// Put into oldGen WITHOUT committing so the chunk lives strictly in oldGen.memtable.
			cMem := chunks.NewChunk([]byte("oldgen-memtable-cb-chunk"))
			require.NoError(t, oldGen.Put(ctx, cMem, noopGetAddrs))

			inCallback := make(chan struct{})
			proceed := make(chan struct{})
			var cbPutErr error
			getDone := make(chan error, 1)
			go func() {
				getDone <- oldGen.GetMany(ctx, hash.NewHashSet(cMem.Hash()), func(ctx context.Context, got *chunks.Chunk) {
					require.Equal(t, cMem.Data(), got.Data())
					close(inCallback)
					<-proceed
					cNew := chunks.NewChunk([]byte("oldgen-memtable-cb-new"))
					cbPutErr = gcs.Put(ctx, cNew, noopGetAddrs)
				})
			}()

			<-inCallback
			// BeginGC MUST block in drainOutstandingReads while memtable callback is executing,
			// proving the GC read barrier is preserved during unlocked memtable delivery!
			beginDone := make(chan error, 1)
			go func() {
				beginDone <- oldGen.BeginGC(ctx, func(hash.Hash) bool { return false }, chunks.GCMode_Full)
			}()
			deadline := time.Now().Add(5 * time.Second)
			gcWaiting := false
			for time.Now().Before(deadline) {
				oldGen.mu.RLock()
				gcWaiting = oldGen.gcInstallPending && oldGen.outstandingReads > 0
				oldGen.mu.RUnlock()
				if gcWaiting {
					break
				}
				time.Sleep(5 * time.Millisecond)
			}
			require.True(t, gcWaiting, "BeginGC must drain unlocked memtable callback delivery before installing keeper")
			select {
			case berr := <-beginDone:
				t.Fatalf("BeginGC returned early (%v) while memtable callback was still active", berr)
			default:
			}

			close(proceed)
			select {
			case gerr := <-getDone:
				require.NoError(t, gerr)
			case <-time.After(10 * time.Second):
				t.Fatal("gcs.Put inside oldGen.GetMany memtable callback deadlocked")
			}
			require.NoError(t, cbPutErr)

			select {
			case berr := <-beginDone:
				require.NoError(t, berr)
			case <-time.After(10 * time.Second):
				t.Fatal("BeginGC did not resume after memtable callback completed")
			}
			oldGen.EndGC(chunks.GCMode_Full)

			require.NoError(t, gcs.Close())
			require.Equal(t, uint64(0), qNew.Usage())
			require.Equal(t, uint64(0), qOld.Usage())
		})

		t.Run("resumed_swap_does_not_retire_replacement_journal_writer", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)

			cKeep := chunks.NewChunk([]byte("swap-retire-id-keep"))
			tKeepBytes, tKeepAddr, err := buildTable([][]byte{cKeep.Data()})
			require.NoError(t, err)
			pKeep, err := st.WriteTableFile(ctx, tKeepAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(tKeepBytes)), uint64(len(tKeepBytes)), nil
			})
			require.NoError(t, err)
			require.NoError(t, st.AddTableFilesToManifest(ctx, map[string]int{tKeepAddr.String(): 1}, noopGetAddrs))
			require.NoError(t, pKeep.Close())

			cA := chunks.NewChunk([]byte("swap-retire-id-A"))
			require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
			ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			comp1Bytes, comp1Addr, err := buildTable([][]byte{cA.Data()})
			require.NoError(t, err)
			pComp1, err := st.WriteTableFile(ctx, comp1Addr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(comp1Bytes)), uint64(len(comp1Bytes)), nil
			})
			require.NoError(t, err)
			defer pComp1.Close()

			// Hold an unlocked reader on non-journal table tKeep in the pre-swap
			// tableSet so swapTables #1 pauses in unlocked finishDeferredCloses with
			// retireID=1 without holding wr.lock.
			inReader := make(chan struct{})
			releaseReader := make(chan struct{})
			readDone := make(chan error, 1)
			go func() {
				readDone <- st.GetMany(ctx, hash.NewHashSet(cKeep.Hash()), func(ctx context.Context, _ *chunks.Chunk) {
					close(inReader)
					<-releaseReader
				})
			}()
			<-inReader

			swap1Done := make(chan error, 1)
			go func() {
				swap1Done <- st.swapTables(ctx, []tableSpec{{name: comp1Addr, chunkCount: 1}}, chunks.GCMode_Full, nil)
			}()

			// Wait until swap1 has published comp1, detached oldTables, and parked retirement #1.
			deadline := time.Now().Add(5 * time.Second)
			var swap1RetireID uint64
			for time.Now().Before(deadline) {
				st.mu.RLock()
				if st.pendingCloses > 0 && st.pendingJournalRetire != nil {
					swap1RetireID = st.pendingJournalRetire.id
				}
				st.mu.RUnlock()
				if swap1RetireID != 0 {
					break
				}
				time.Sleep(5 * time.Millisecond)
			}
			require.NotZero(t, swap1RetireID)

			// Another operation completes retirement #1, writes cB creating replacement
			// writer #2, then triggers a real journal-removing GC swap #2 whose
			// post-publication rebase fails so st.tables STILL references writer #2
			// while retirement #2 is parked in st.pendingJournalRetire.
			cj := st.chunkJournal()
			st.mu.Lock()
			firstPending := st.pendingJournalRetire
			st.pendingJournalRetire = nil
			st.mu.Unlock()
			require.NoError(t, firstPending.retire(ctx))

			cB := chunks.NewChunk([]byte("swap-retire-id-B"))
			require.NoError(t, st.Put(ctx, cB, noopGetAddrs))
			ok, err = st.Commit(ctx, cB.Hash(), cA.Hash())
			require.NoError(t, err)
			require.True(t, ok)

			comp2Bytes, comp2Addr, err := buildTable([][]byte{cA.Data(), cB.Data()})
			require.NoError(t, err)
			pComp2, err := st.WriteTableFile(ctx, comp2Addr.String(), 0, 2, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(comp2Bytes)), uint64(len(comp2Bytes)), nil
			})
			require.NoError(t, err)
			defer pComp2.Close()

			errRebase2 := errors.New("injected second swap rebase failure")
			st.mu.Lock()
			st._testRebaseHook = func([]tableSpec) error { return errRebase2 }
			st.mu.Unlock()
			err = st.swapTables(ctx, []tableSpec{{name: comp2Addr, chunkCount: 2}}, chunks.GCMode_Full, nil)
			require.ErrorIs(t, err, errRebase2)
			st.mu.Lock()
			st._testRebaseHook = nil
			secondPending := st.pendingJournalRetire
			st.mu.Unlock()
			require.NotNil(t, secondPending)
			require.NotEqual(t, swap1RetireID, secondPending.id)

			// Release swap1's reader: swap1 resumes and MUST NOT consume retirement #2
			// while st.tables still references replacement writer #2!
			close(releaseReader)
			require.NoError(t, <-readDone)
			require.NoError(t, <-swap1Done)

			st.mu.RLock()
			stillPending := st.pendingJournalRetire
			st.mu.RUnlock()
			require.NotNil(t, stillPending, "resumed swapTables must leave replacement retirement #2 intact")
			require.Equal(t, secondPending.id, stillPending.id)

			// Replacement writer #2 must still be readable through st.tables before Rebase,
			// and Rebase cleanly installs comp2 and retires writer #2.
			gotB, err := st.Get(ctx, cB.Hash())
			require.NoError(t, err)
			require.Equal(t, cB.Data(), gotB.Data())

			require.NoError(t, st.Rebase(ctx))
			require.Nil(t, cj.wr)
			gotB2, err := st.Get(ctx, cB.Hash())
			require.NoError(t, err)
			require.Equal(t, cB.Data(), gotB2.Data())

			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("close_waits_for_admitted_prune_draining_readers_during_recovery", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)

			cA := chunks.NewChunk([]byte("close-prune-drain-A"))
			require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
			ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			compBytes, compAddr, err := buildTable([][]byte{cA.Data()})
			require.NoError(t, err)
			pComp, err := st.WriteTableFile(ctx, compAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(compBytes)), uint64(len(compBytes)), nil
			})
			require.NoError(t, err)
			defer pComp.Close()

			// Fail journal retirement on swapTables by failing prune dir-sync once,
			// leaving manifest current and pendingJournalRetire parked.
			errPruneSync := errors.New("injected prune dir sync for close wait test")
			setTestSyncManifestDir(t, func(d, reason string) error {
				if d == nomsDir && reason == "prune" {
					return errPruneSync
				}
				return nil
			})
			err = st.swapTables(ctx, []tableSpec{{name: compAddr, chunkCount: 1}}, chunks.GCMode_Full, nil)
			require.ErrorIs(t, err, errPruneSync)
			setTestSyncManifestDir(t, nil)

			// Pause an active unlocked reader so PruneTableFiles enters drainOutstandingReads
			// with manifest already current and zero deferred closes.
			inReader := make(chan struct{})
			releaseReader := make(chan struct{})
			readDone := make(chan error, 1)
			go func() {
				readDone <- st.GetMany(ctx, hash.NewHashSet(cA.Hash()), func(ctx context.Context, _ *chunks.Chunk) {
					close(inReader)
					<-releaseReader
				})
			}()
			<-inReader

			pruneDone := make(chan error, 1)
			go func() {
				pruneDone <- st.PruneTableFiles(ctx)
			}()

			// Wait until PruneTableFiles reaches drainOutstandingReads.
			deadline := time.Now().Add(5 * time.Second)
			pruneWaiting := false
			for time.Now().Before(deadline) {
				st.mu.RLock()
				pruneWaiting = st.gcInstallPending && st.activePrunes > 0
				st.mu.RUnlock()
				if pruneWaiting {
					break
				}
				time.Sleep(5 * time.Millisecond)
			}
			require.True(t, pruneWaiting, "PruneTableFiles must register activePrunes before releasing mu in drainOutstandingReads")

			// Start Close() concurrently; it MUST wait for the admitted prune to finish
			// instead of closing the manifest early.
			closeWaiting := make(chan struct{}, 1)
			st.mu.Lock()
			st._testDrainWaitHook = func() {
				select {
				case closeWaiting <- struct{}{}:
				default:
				}
			}
			st.mu.Unlock()
			closeDone := make(chan error, 1)
			go func() {
				closeDone <- st.Close()
			}()

			select {
			case <-closeWaiting:
			case <-time.After(5 * time.Second):
				t.Fatal("Close() did not wait on conjoinOpCond for admitted prune draining readers")
			}

			close(releaseReader)
			require.NoError(t, <-readDone)
			require.NoError(t, <-pruneDone, "admitted PruneTableFiles must complete cleanly before Close() tears down manifest")
			require.NoError(t, <-closeDone)
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("conjoin_rechecks_pending_recovery_after_unlocked_close", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)

			cA := chunks.NewChunk([]byte("conjoin-recheck-A"))
			cB := chunks.NewChunk([]byte("conjoin-recheck-B"))
			t1Bytes, t1Addr, err := buildTable([][]byte{cA.Data()})
			require.NoError(t, err)
			t2Bytes, t2Addr, err := buildTable([][]byte{cB.Data()})
			require.NoError(t, err)
			t3Bytes, t3Addr, err := buildTable([][]byte{[]byte("conjoin-recheck-C")})
			require.NoError(t, err)
			for _, item := range []struct {
				addr hash.Hash
				data []byte
			}{{t1Addr, t1Bytes}, {t2Addr, t2Bytes}, {t3Addr, t3Bytes}} {
				p, werr := st.WriteTableFile(ctx, item.addr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
					return io.NopCloser(bytes.NewReader(item.data)), uint64(len(item.data)), nil
				})
				require.NoError(t, werr)
				require.NoError(t, st.AddTableFilesToManifest(ctx, map[string]int{item.addr.String(): 1}, noopGetAddrs))
				require.NoError(t, p.Close())
			}

			// Duplicate Put(A) + Commit(A, A) establishes a 0-chunk journal at root A
			// without journalAddr in backing specs.
			require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
			ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			// Trigger an initial pending recovery (dirSyncUncertain on t4 add) so ConjoinTableFiles
			// enters recovery, detaches oldTables, and pauses in unlocked finishDeferredCloses.
			t4Bytes, t4Addr, err := buildTable([][]byte{[]byte("conjoin-recheck-D")})
			require.NoError(t, err)
			p4, err := st.WriteTableFile(ctx, t4Addr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(t4Bytes)), uint64(len(t4Bytes)), nil
			})
			require.NoError(t, err)
			defer p4.Close()

			errDirSync := errors.New("injected dir sync for initial conjoin recovery")
			setTestSyncManifestDir(t, func(d, reason string) error {
				if d == nomsDir && reason == "manifest_rename" {
					return errDirSync
				}
				return nil
			})
			err = st.AddTableFilesToManifest(ctx, map[string]int{t4Addr.String(): 1}, noopGetAddrs)
			require.ErrorIs(t, err, errDirSync)
			setTestSyncManifestDir(t, nil)

			inReader := make(chan struct{})
			releaseReader := make(chan struct{})
			readDone := make(chan error, 1)
			go func() {
				readDone <- st.GetMany(ctx, hash.NewHashSet(cA.Hash()), func(ctx context.Context, _ *chunks.Chunk) {
					close(inReader)
					<-releaseReader
				})
			}()
			<-inReader

			conjoinDone := make(chan error, 1)
			go func() {
				_, cerr := st.ConjoinTableFiles(ctx, []hash.Hash{t1Addr, t2Addr})
				conjoinDone <- cerr
			}()

			// Wait until ConjoinTableFiles finishes initial recovery and blocks in unlocked oldTables.close().
			deadline := time.Now().Add(5 * time.Second)
			inUnlockedClose := false
			for time.Now().Before(deadline) {
				st.mu.RLock()
				inUnlockedClose = st.pendingCloses > 0 && !st.hasPendingRecoveryLocked()
				st.mu.RUnlock()
				if inUnlockedClose {
					break
				}
				time.Sleep(5 * time.Millisecond)
			}
			require.True(t, inUnlockedClose, "ConjoinTableFiles must pause in unlocked recovery close")

			// While ConjoinTableFiles holds no lock, introduce a fresh zero-chunk backing/journal
			// disagreement: publish B to backing manifest, fail journal root write so j.contents stays at A.
			cj := st.chunkJournal()
			origF := cj.wr.journal.f
			roF, err := os.Open(cj.wr.path)
			require.NoError(t, err)
			cj.wr.journal.f = roF
			ok, err = st.Commit(ctx, cB.Hash(), cA.Hash())
			require.Error(t, err)
			require.False(t, ok)
			cj.wr.journal.f = origF
			require.NoError(t, roF.Close())

			// Release the reader: ConjoinTableFiles resumes, MUST recheck pending recovery,
			// reconcile root B, and NOT overwrite B back to A!
			close(releaseReader)
			require.NoError(t, <-readDone)
			require.NoError(t, <-conjoinDone)

			gotRoot, err := st.Root(ctx)
			require.NoError(t, err)
			require.Equal(t, cB.Hash(), gotRoot, "ConjoinTableFiles must adopt fresh recovery root B rather than overwriting it with stale A")

			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("journaled_store_unrecoverable_v5_appendix_fails_closed", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)

			cA := chunks.NewChunk([]byte("j-unrec-v5-A"))
			cB := chunks.NewChunk([]byte("j-unrec-v5-B"))
			tABytes, tAAddr, err := buildTable([][]byte{cA.Data()})
			require.NoError(t, err)
			tBBytes, tBAddr, err := buildTable([][]byte{cB.Data()})
			require.NoError(t, err)

			pA, err := st.WriteTableFile(ctx, tAAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(tABytes)), uint64(len(tABytes)), nil
			})
			require.NoError(t, err)
			require.NoError(t, st.AddTableFilesToManifest(ctx, map[string]int{tAAddr.String(): 1}, noopGetAddrs))
			require.NoError(t, pA.Close())
			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())

			// (a) No active journal file: overwrite manifest lock with an unrecoverable
			// non-appendix-free V5 lock; AddTableFilesToManifest MUST fail closed and
			// preserve the original manifest bytes!
			manPath := filepath.Join(nomsDir, manifestFileName)
			raw, err := os.ReadFile(manPath)
			require.NoError(t, err)
			parts := strings.Split(string(raw), ":")
			require.GreaterOrEqual(t, len(parts), 5)
			badLock := hash.Of([]byte("unrecoverable-journaled-v5-lock")).String()
			parts[2] = badLock
			corruptedManifest := []byte(strings.Join(parts, ":"))
			require.NoError(t, os.WriteFile(manPath, corruptedManifest, 0666))

			q2 := NewUnlimitedMemQuotaProvider()
			st2, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q2, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)
			pB, err := st2.WriteTableFile(ctx, tBAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(tBBytes)), uint64(len(tBBytes)), nil
			})
			require.NoError(t, err)
			err = st2.AddTableFilesToManifest(ctx, map[string]int{tBAddr.String(): 1}, noopGetAddrs)
			require.Error(t, err, "journaled store without active journal must fail closed on unrecoverable V5 appendix lock")
			require.NoError(t, pB.Close())

			// Put + Commit on the same no-journal fixture MUST also fail closed BEFORE
			// creating chunk_journal so the store stays readable across close + reopen!
			cFresh := chunks.NewChunk([]byte("j-unrec-v5-fresh"))
			require.NoError(t, st2.Put(ctx, cFresh, noopGetAddrs))
			ok, err := st2.Commit(ctx, cFresh.Hash(), hash.Hash{})
			require.Error(t, err, "Commit on no-journal unrecoverable V5 store must fail closed before spilling")
			require.False(t, ok)
			require.NoError(t, st2.Close())
			require.Equal(t, uint64(0), q2.Usage())
			require.False(t, exists(t, filepath.Join(nomsDir, chunkJournalName)), "rejected V5 commit must not create chunk_journal")

			afterNoJournal, err := os.ReadFile(manPath)
			require.NoError(t, err)
			require.Equal(t, corruptedManifest, afterNoJournal, "failed AddTableFilesToManifest/Commit must preserve on-disk V5 lock")

			// Writable reopen after rejected commit MUST still open and read Root() cleanly.
			qReopen := NewUnlimitedMemQuotaProvider()
			stReopen, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, qReopen, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)
			reopenRoot, err := stReopen.Root(ctx)
			require.NoError(t, err, "reopen after rejected V5 commit must still serve Root()")
			require.Equal(t, hash.Hash{}, reopenRoot)
			require.NoError(t, stReopen.Close())
			require.Equal(t, uint64(0), qReopen.Usage())

			// (a2) Empty 0-byte journal left behind by a crash before its first root
			// record: writable reopen MUST serve the authoritative backing manifest
			// for Root()/Get() while keeping the V5 write guard intact and leaving
			// chunk_journal empty!
			jPath := filepath.Join(nomsDir, chunkJournalName)
			require.NoError(t, os.WriteFile(jPath, nil, 0666))

			qEmpty := NewUnlimitedMemQuotaProvider()
			stEmpty, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, qEmpty, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)
			emptyRoot, err := stEmpty.Root(ctx)
			require.NoError(t, err, "writable open with empty crash-journal on unrecoverable V5 store must still serve Root()")
			require.Equal(t, hash.Hash{}, emptyRoot)
			gotAEmpty, err := stEmpty.Get(ctx, cA.Hash())
			require.NoError(t, err)
			require.Equal(t, cA.Data(), gotAEmpty.Data())
			require.NoError(t, stEmpty.Put(ctx, cFresh, noopGetAddrs))
			ok, err = stEmpty.Commit(ctx, cFresh.Hash(), hash.Hash{})
			require.Error(t, err, "Commit on empty-journal unrecoverable V5 store must still fail closed")
			require.False(t, ok)
			require.NoError(t, stEmpty.Close())
			require.Equal(t, uint64(0), qEmpty.Usage())

			jStat, err := os.Stat(jPath)
			require.NoError(t, err)
			require.Equal(t, int64(0), jStat.Size(), "empty crash-journal must remain untouched without a root record")
			afterEmpty, err := os.ReadFile(manPath)
			require.NoError(t, err)
			require.Equal(t, corruptedManifest, afterEmpty)
			require.NoError(t, os.Remove(jPath))

			// (b) With a replayable 0-chunk journal present, writable bootstrap
			// trueUpBackingManifest MUST fail closed without rewriting the backing manifest!
			wr, err := createJournalWriter(ctx, jPath)
			require.NoError(t, err)
			require.NoError(t, wr.commitRootHash(ctx, dherrors.FatalBehaviorError, cA.Hash()))
			require.NoError(t, wr.Close())

			q3 := NewUnlimitedMemQuotaProvider()
			st3, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q3, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)
			_, err = st3.Root(ctx)
			require.Error(t, err, "writable journal bootstrap must fail closed on unrecoverable V5 appendix lock")
			require.NoError(t, st3.Close())
			require.Equal(t, uint64(0), q3.Usage())

			afterBootstrap, err := os.ReadFile(manPath)
			require.NoError(t, err)
			require.Equal(t, corruptedManifest, afterBootstrap, "failed writable bootstrap must not erase unrecoverable V5 lock")
		})

		t.Run("full_gc_oldgen_memtable_callback_put_returns_retryable_and_endgc_completes", func(t *testing.T) {
			newDir := makeInitializedLocalDir(t)
			oldDir := makeInitializedLocalDir(t)
			qNew := NewUnlimitedMemQuotaProvider()
			qOld := NewUnlimitedMemQuotaProvider()

			newGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), newDir, defaultMemTableSize, 64, qNew, false)
			require.NoError(t, err)
			oldGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), oldDir, defaultMemTableSize, 64, qOld, false)
			require.NoError(t, err)
			gcs := NewGenerationalCS(oldGen, newGen, nil)

			// Put unflushed chunk into oldGen memtable.
			cOldMem := chunks.NewChunk([]byte("full-gc-old-mem"))
			require.NoError(t, oldGen.Put(ctx, cOldMem, noopGetAddrs))
			cNewWrite := chunks.NewChunk([]byte("full-gc-new-write"))

			// Keeper admits oldGen memtable read (false) and blocks newGen write (true).
			keeper := func(h hash.Hash) bool {
				return h == cNewWrite.Hash()
			}
			require.NoError(t, gcs.BeginGC(ctx, keeper, chunks.GCMode_Full))

			inCallback := make(chan struct{})
			proceedPut := make(chan struct{})
			var cbPutErr error
			getDone := make(chan error, 1)
			go func() {
				getDone <- oldGen.GetMany(ctx, hash.NewHashSet(cOldMem.Hash()), func(ctx context.Context, got *chunks.Chunk) {
					require.Equal(t, cOldMem.Data(), got.Data())
					close(inCallback)
					<-proceedPut
					cbPutErr = gcs.Put(ctx, cNewWrite, noopGetAddrs)
				})
			}()

			<-inCallback
			// Start gcs.EndGC(GCMode_Full) concurrently; it drains oldGen readers first.
			endDone := make(chan struct{})
			go func() {
				gcs.EndGC(chunks.GCMode_Full)
				close(endDone)
			}()

			// Verify gcs.EndGC is blocked waiting for our oldGen callback (preserving read barrier).
			select {
			case <-endDone:
				t.Fatal("gcs.EndGC returned early while oldGen memtable callback was still active")
			case <-time.After(25 * time.Millisecond):
			}

			// Let callback run gcs.Put(cNewWrite): MUST return retryable ErrGCGenerationExpired
			// rather than blocking in newGen.waitForGC and deadlocking gcs.EndGC!
			close(proceedPut)
			select {
			case gerr := <-getDone:
				require.NoError(t, gerr)
			case <-time.After(10 * time.Second):
				t.Fatal("gcs.Put inside oldGen memtable callback deadlocked during full GC")
			}
			require.ErrorIs(t, cbPutErr, chunks.ErrGCGenerationExpired)

			select {
			case <-endDone:
			case <-time.After(10 * time.Second):
				t.Fatal("gcs.EndGC deadlocked after oldGen memtable callback exited")
			}

			// After EndGC finishes, retrying gcs.Put succeeds cleanly.
			require.NoError(t, gcs.Put(ctx, cNewWrite, noopGetAddrs))
			require.NoError(t, gcs.Close())
			require.Equal(t, uint64(0), qNew.Usage())
			require.Equal(t, uint64(0), qOld.Usage())
		})

		t.Run("close_drains_mixed_memtable_and_table_get_many_without_deadlock", func(t *testing.T) {
			newDir := makeInitializedLocalDir(t)
			oldDir := makeInitializedLocalDir(t)
			qNew := NewUnlimitedMemQuotaProvider()
			qOld := NewUnlimitedMemQuotaProvider()

			newGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), newDir, defaultMemTableSize, 64, qNew, false)
			require.NoError(t, err)
			oldGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), oldDir, defaultMemTableSize, 64, qOld, false)
			require.NoError(t, err)
			gcs := NewGenerationalCS(oldGen, newGen, nil)

			cDisk := chunks.NewChunk([]byte("mixed-close-old-disk"))
			require.NoError(t, oldGen.Put(ctx, cDisk, noopGetAddrs))
			ok, err := oldGen.Commit(ctx, cDisk.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			cMem := chunks.NewChunk([]byte("mixed-close-old-mem"))
			require.NoError(t, oldGen.Put(ctx, cMem, noopGetAddrs))

			inMemCallback := make(chan struct{})
			proceed := make(chan struct{})
			var cbRoot hash.Hash
			var cbRootErr error
			var cbPutErr error
			var gotMu sync.Mutex
			gotHashes := make(hash.HashSet)
			getDone := make(chan error, 1)
			go func() {
				getDone <- oldGen.GetMany(ctx, hash.NewHashSet(cMem.Hash(), cDisk.Hash()), func(ctx context.Context, got *chunks.Chunk) {
					gotMu.Lock()
					gotHashes.Insert(got.Hash())
					gotMu.Unlock()
					if got.Hash() == cMem.Hash() {
						close(inMemCallback)
						<-proceed
						cbRoot, cbRootErr = oldGen.Root(ctx)
						cbPutErr = gcs.Put(ctx, chunks.NewChunk([]byte("mixed-close-new")), noopGetAddrs)
					}
				})
			}()

			<-inMemCallback
			closeWaiting := make(chan struct{}, 1)
			oldGen.mu.Lock()
			oldGen._testDrainWaitHook = func() {
				select {
				case closeWaiting <- struct{}{}:
				default:
				}
			}
			oldGen.mu.Unlock()
			closeDone := make(chan error, 1)
			go func() {
				closeDone <- oldGen.Close()
			}()

			select {
			case <-closeWaiting:
			case <-time.After(5 * time.Second):
				t.Fatal("oldGen.Close() did not enter reader drain wait")
			}

			close(proceed)
			select {
			case gerr := <-getDone:
				require.NoError(t, gerr)
			case <-time.After(10 * time.Second):
				t.Fatal("mixed memtable+table GetMany callback deadlocked with concurrent Close()")
			}
			// oldGen.Close() has already marked the store closed while waiting
			// for in-flight reads to drain, so a new Root() call fails fast
			// with chunks.ErrStoreClosed without deadlocking, while the
			// already-admitted GetMany still completes and delivers both chunks.
			require.ErrorIs(t, cbRootErr, chunks.ErrStoreClosed)
			require.Equal(t, hash.Hash{}, cbRoot)
			require.NoError(t, cbPutErr)
			require.True(t, gotHashes.Has(cMem.Hash()))
			require.True(t, gotHashes.Has(cDisk.Hash()))

			select {
			case cerr := <-closeDone:
				require.NoError(t, cerr)
			case <-time.After(10 * time.Second):
				t.Fatal("oldGen.Close() deadlocked draining mixed GetMany")
			}
			require.NoError(t, newGen.Close())
			require.Equal(t, uint64(0), qNew.Usage())
			require.Equal(t, uint64(0), qOld.Usage())
		})

		t.Run("dirty_tail_journal_get_many_callback_root_and_concurrent_rebase_do_not_deadlock", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)

			cA := chunks.NewChunk([]byte("j-cb-dirty-A"))
			require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
			ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			cB := chunks.NewChunk([]byte("j-cb-dirty-B"))
			tBBytes, tBAddr, err := buildTable([][]byte{cB.Data()})
			require.NoError(t, err)
			pB, err := st.WriteTableFile(ctx, tBAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(tBBytes)), uint64(len(tBBytes)), nil
			})
			require.NoError(t, err)
			require.NoError(t, st.AddTableFilesToManifest(ctx, map[string]int{tBAddr.String(): 1}, noopGetAddrs))
			require.NoError(t, pB.Close())

			// Fail root-only syncData for B so dirtyTail is armed with flushed B bytes past A.
			cj := st.chunkJournal()
			errInjectedSync := errors.New("injected sync failure for journal callback test")
			cj.wr.journal._testSyncDataHook = func() error { return errInjectedSync }
			ok, err = st.Commit(ctx, cB.Hash(), cA.Hash())
			require.ErrorIs(t, err, errInjectedSync)
			require.False(t, ok)
			cj.wr.journal._testSyncDataHook = nil

			// Verify unclosed snapshot replays B before Rebase truncates dirtyTail.
			crashDir := copyStoreSnapshotWithoutClose(t, nomsDir)
			qCrash := NewUnlimitedMemQuotaProvider()
			reopenedCrash, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), crashDir, qCrash, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)
			crashRoot, err := reopenedCrash.Root(ctx)
			require.NoError(t, err)
			require.Equal(t, cB.Hash(), crashRoot)
			require.NoError(t, reopenedCrash.Close())
			require.Equal(t, uint64(0), qCrash.Usage())

			// Pause GetMany inside callback for committed journal chunk cA while
			// concurrent Rebase truncates dirtyTail under nbs.mu + wr.lock.
			inCallback := make(chan struct{})
			proceedRoot := make(chan struct{})
			var cbRoot hash.Hash
			var cbRootErr error
			getDone := make(chan error, 1)
			go func() {
				getDone <- st.GetMany(ctx, hash.NewHashSet(cA.Hash()), func(ctx context.Context, _ *chunks.Chunk) {
					close(inCallback)
					<-proceedRoot
					cbRoot, cbRootErr = st.Root(ctx)
				})
			}()

			<-inCallback
			rebaseDone := make(chan error, 1)
			go func() {
				rebaseDone <- st.Rebase(ctx)
			}()

			// Rebase MUST be able to truncate dirtyTail immediately (not blocked on
			// wr.lock held by the paused callback!).
			select {
			case rerr := <-rebaseDone:
				require.NoError(t, rerr)
			case <-time.After(10 * time.Second):
				t.Fatal("Rebase deadlocked acquiring wr.lock while journal GetMany callback was paused")
			}

			close(proceedRoot)
			select {
			case gerr := <-getDone:
				require.NoError(t, gerr)
			case <-time.After(10 * time.Second):
				t.Fatal("st.Root() inside journal GetMany callback deadlocked with concurrent Rebase")
			}
			require.NoError(t, cbRootErr)
			require.Equal(t, cA.Hash(), cbRoot)

			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("superseded_reconciler_does_not_clear_newer_recovery_obligation", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)

			cA := chunks.NewChunk([]byte("superseded-rec-A"))
			require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
			ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			compBytes, compAddr, err := buildTable([][]byte{cA.Data()})
			require.NoError(t, err)
			pComp, err := st.WriteTableFile(ctx, compAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(compBytes)), uint64(len(compBytes)), nil
			})
			require.NoError(t, err)
			defer pComp.Close()

			// Leave pendingJournalRetire parked after swapTables fails prune dir-sync once.
			errSync := errors.New("injected prune dir sync for superseded reconciler")
			setTestSyncManifestDir(t, func(d, reason string) error {
				if d == nomsDir && reason == "prune" {
					return errSync
				}
				return nil
			})
			err = st.swapTables(ctx, []tableSpec{{name: compAddr, chunkCount: 1}}, chunks.GCMode_Full, nil)
			require.ErrorIs(t, err, errSync)
			setTestSyncManifestDir(t, nil)

			// Pause a reader so Prune #1 sleeps in drainOutstandingReads.
			inReader := make(chan struct{})
			releaseReader := make(chan struct{})
			readDone := make(chan error, 1)
			go func() {
				readDone <- st.GetMany(ctx, hash.NewHashSet(cA.Hash()), func(ctx context.Context, _ *chunks.Chunk) {
					close(inReader)
					<-releaseReader
				})
			}()
			<-inReader

			pruneDone := make(chan error, 1)
			go func() {
				pruneDone <- st.PruneTableFiles(ctx)
			}()

			deadline := time.Now().Add(5 * time.Second)
			waiting := false
			for time.Now().Before(deadline) {
				st.mu.RLock()
				waiting = st.gcInstallPending && st.pendingJournalRetire != nil
				st.mu.RUnlock()
				if waiting {
					break
				}
				time.Sleep(5 * time.Millisecond)
			}
			require.True(t, waiting)

			// While Prune #1 sleeps in drainOutstandingReads, finish retirement #1
			// and publish a new table TNew whose post-publish rebase fails (setting
			// needsReconcile + retainedTableHashes = {TNew}).
			st.mu.Lock()
			firstPending := st.pendingJournalRetire
			st.pendingJournalRetire = nil
			st.mu.Unlock()
			require.NoError(t, firstPending.retire(ctx))

			cNew := chunks.NewChunk([]byte("superseded-rec-TNew"))
			tNewBytes, tNewAddr, err := buildTable([][]byte{cNew.Data()})
			require.NoError(t, err)
			pNew, err := st.WriteTableFile(ctx, tNewAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(tNewBytes)), uint64(len(tNewBytes)), nil
			})
			require.NoError(t, err)
			defer pNew.Close()

			errRebaseNew := errors.New("injected TNew rebase failure while prune #1 slept")
			st.mu.Lock()
			st._testRebaseHook = func([]tableSpec) error { return errRebaseNew }
			st.mu.Unlock()
			err = st.AddTableFilesToManifest(ctx, map[string]int{tNewAddr.String(): 1}, noopGetAddrs)
			require.ErrorIs(t, err, errRebaseNew)
			st.mu.Lock()
			st._testRebaseHook = nil
			require.True(t, st.needsReconcile)
			require.True(t, st.retainedTableHashes.Has(tNewAddr))
			st.mu.Unlock()

			// Wake Prune #1: it MUST NOT wipe needsReconcile/retainedTableHashes without
			// reconciling TNew; instead it loops, installs TNew, and leaves TNew readable!
			close(releaseReader)
			require.NoError(t, <-readDone)
			require.NoError(t, <-pruneDone)

			gotNew, err := st.Get(ctx, cNew.Hash())
			require.NoError(t, err)
			require.Equal(t, cNew.Data(), gotNew.Data(), "superseded reconciler must reconcile TNew rather than dropping it")
			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("gc_swap_unrecoverable_v5_appendix_fails_closed_plain_and_journaled", func(t *testing.T) {
			for _, journaled := range []bool{false, true} {
				mode := "plain"
				if journaled {
					mode = "journaled"
				}
				t.Run(mode, func(t *testing.T) {
					nomsDir := makeInitializedLocalDir(t)
					q := NewUnlimitedMemQuotaProvider()
					var st *NomsBlockStore
					var err error
					if journaled {
						st, err = NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, JournalParserLoggingWarningsCb)
					} else {
						st, err = NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), nomsDir, defaultMemTableSize, 64, q, false)
					}
					require.NoError(t, err)

					cA := chunks.NewChunk([]byte("gc-unrec-v5-A-" + mode))
					tABytes, tAAddr, err := buildTable([][]byte{cA.Data()})
					require.NoError(t, err)
					pA, err := st.WriteTableFile(ctx, tAAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
						return io.NopCloser(bytes.NewReader(tABytes)), uint64(len(tABytes)), nil
					})
					require.NoError(t, err)
					require.NoError(t, st.AddTableFilesToManifest(ctx, map[string]int{tAAddr.String(): 1}, noopGetAddrs))
					require.NoError(t, pA.Close())
					require.NoError(t, st.Close())
					require.Equal(t, uint64(0), q.Usage())

					manPath := filepath.Join(nomsDir, manifestFileName)
					raw, err := os.ReadFile(manPath)
					require.NoError(t, err)
					parts := strings.Split(string(raw), ":")
					require.GreaterOrEqual(t, len(parts), 5)
					parts[2] = hash.Of([]byte("unrecoverable-gc-v5-lock-" + mode)).String()
					corruptedManifest := []byte(strings.Join(parts, ":"))
					require.NoError(t, os.WriteFile(manPath, corruptedManifest, 0666))

					q2 := NewUnlimitedMemQuotaProvider()
					var st2 *NomsBlockStore
					if journaled {
						st2, err = NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q2, false, JournalParserLoggingWarningsCb)
					} else {
						st2, err = NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), nomsDir, defaultMemTableSize, 64, q2, false)
					}
					require.NoError(t, err)
					_, err = st2.Root(ctx)
					require.NoError(t, err)

					// GC swap MUST fail closed and preserve exact on-disk manifest bytes!
					err = st2.swapTables(ctx, []tableSpec{{name: tAAddr, chunkCount: 1}}, chunks.GCMode_Full, nil)
					require.Error(t, err, "%s GC swapTables must fail closed on unrecoverable V5 appendix lock", mode)

					// Also verify direct UpdateGCGen fails closed if lock became unrecoverable on disk.
					st2.mu.RLock()
					cur := st2.upstream
					st2.mu.RUnlock()
					nextGC := cur
					nextGC.appendix = nil
					nextGC.lock = generateLockHash(cur.root, cur.specs, nil, nil)
					nextGC.gcGen = generateLockHash(cur.root, cur.specs, nil, []byte("full"))
					_, err = st2.manifest.UpdateGCGen(ctx, st2.fatalBehavior, cur.lock, nextGC, st2.stats, nil)
					require.Error(t, err, "%s UpdateGCGen must fail closed on unrecoverable V5 appendix lock", mode)

					require.NoError(t, st2.Close())
					require.Equal(t, uint64(0), q2.Usage())

					afterGC, err := os.ReadFile(manPath)
					require.NoError(t, err)
					require.Equal(t, corruptedManifest, afterGC, "%s failed GC swap must preserve exact on-disk manifest bytes", mode)
				})
			}
		})

		t.Run("memtable_callback_panic_recovery_preserves_gc_read_count", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), nomsDir, defaultMemTableSize, 64, q, false)
			require.NoError(t, err)

			cDisk := chunks.NewChunk([]byte("panic-gc-disk"))
			require.NoError(t, st.Put(ctx, cDisk, noopGetAddrs))
			ok, err := st.Commit(ctx, cDisk.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			cMem := chunks.NewChunk([]byte("panic-gc-mem"))
			require.NoError(t, st.Put(ctx, cMem, noopGetAddrs))

			for _, reqSet := range []hash.HashSet{
				hash.NewHashSet(cMem.Hash()),
				hash.NewHashSet(cMem.Hash(), cDisk.Hash()),
			} {
				var recovered any
				func() {
					defer func() { recovered = recover() }()
					_ = st.GetMany(ctx, reqSet, func(ctx context.Context, _ *chunks.Chunk) {
						panic("simulated callback panic")
					})
				}()
				require.Equal(t, "simulated callback panic", recovered)

				// BeginGC + EndGC MUST complete immediately without hanging on stranded outstandingReads!
				gcDone := make(chan error, 1)
				go func() {
					if berr := st.BeginGC(ctx, func(hash.Hash) bool { return false }, chunks.GCMode_Full); berr != nil {
						gcDone <- berr
						return
					}
					st.EndGC(chunks.GCMode_Full)
					gcDone <- nil
				}()
				select {
				case gerr := <-gcDone:
					require.NoError(t, gerr)
				case <-time.After(5 * time.Second):
					t.Fatal("BeginGC/EndGC hung on stranded outstandingReads after recovered memtable callback panic")
				}
			}

			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("newgen_get_many_callback_put_during_full_gc_and_pending_retire_returns_retryable", func(t *testing.T) {
			t.Run("full_gc_newgen_memtable_callback", func(t *testing.T) {
				newDir := makeInitializedLocalDir(t)
				oldDir := makeInitializedLocalDir(t)
				qNew := NewUnlimitedMemQuotaProvider()
				qOld := NewUnlimitedMemQuotaProvider()

				newGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), newDir, defaultMemTableSize, 64, qNew, false)
				require.NoError(t, err)
				oldGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), oldDir, defaultMemTableSize, 64, qOld, false)
				require.NoError(t, err)
				gcs := NewGenerationalCS(oldGen, newGen, nil)

				cNewMem := chunks.NewChunk([]byte("full-gc-new-mem"))
				require.NoError(t, gcs.Put(ctx, cNewMem, noopGetAddrs))
				cNewWrite := chunks.NewChunk([]byte("full-gc-new-mem-write"))

				keeper := func(h hash.Hash) bool {
					return h == cNewWrite.Hash()
				}
				require.NoError(t, gcs.BeginGC(ctx, keeper, chunks.GCMode_Full))

				inCallback := make(chan struct{})
				proceedPut := make(chan struct{})
				var cbPutErr error
				getDone := make(chan error, 1)
				go func() {
					getDone <- gcs.GetMany(ctx, hash.NewHashSet(cNewMem.Hash()), func(ctx context.Context, got *chunks.Chunk) {
						require.Equal(t, cNewMem.Data(), got.Data())
						close(inCallback)
						<-proceedPut
						cbPutErr = gcs.Put(ctx, cNewWrite, noopGetAddrs)
					})
				}()

				<-inCallback
				endDone := make(chan struct{})
				go func() {
					gcs.EndGC(chunks.GCMode_Full)
					close(endDone)
				}()
				select {
				case <-endDone:
					t.Fatal("gcs.EndGC returned early while newGen memtable callback was active")
				case <-time.After(25 * time.Millisecond):
				}

				close(proceedPut)
				select {
				case gerr := <-getDone:
					require.NoError(t, gerr)
				case <-time.After(10 * time.Second):
					t.Fatal("gcs.Put inside newGen memtable callback deadlocked during full GC")
				}
				require.ErrorIs(t, cbPutErr, chunks.ErrGCGenerationExpired)

				select {
				case <-endDone:
				case <-time.After(10 * time.Second):
					t.Fatal("gcs.EndGC deadlocked after newGen memtable callback exited")
				}

				require.NoError(t, gcs.Put(ctx, cNewWrite, noopGetAddrs))
				require.NoError(t, gcs.Close())
				require.Equal(t, uint64(0), qNew.Usage())
				require.Equal(t, uint64(0), qOld.Usage())
			})

			t.Run("pending_newgen_journal_retire_callback", func(t *testing.T) {
				newDir := makeInitializedLocalDir(t)
				oldDir := makeInitializedLocalDir(t)
				qNew := NewUnlimitedMemQuotaProvider()
				qOld := NewUnlimitedMemQuotaProvider()

				newGen, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), newDir, qNew, false, JournalParserLoggingWarningsCb)
				require.NoError(t, err)
				oldGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), oldDir, defaultMemTableSize, 64, qOld, false)
				require.NoError(t, err)
				gcs := NewGenerationalCS(oldGen, newGen, nil)

				cA := chunks.NewChunk([]byte("newgen-retire-cb-A"))
				require.NoError(t, gcs.Put(ctx, cA, noopGetAddrs))
				ok, err := gcs.Commit(ctx, cA.Hash(), hash.Hash{})
				require.NoError(t, err)
				require.True(t, ok)

				compBytes, compAddr, err := buildTable([][]byte{cA.Data()})
				require.NoError(t, err)
				pComp, err := newGen.WriteTableFile(ctx, compAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
					return io.NopCloser(bytes.NewReader(compBytes)), uint64(len(compBytes)), nil
				})
				require.NoError(t, err)
				defer pComp.Close()

				// Park pendingJournalRetire on newGen by failing prune dir-sync once.
				errPruneSync := errors.New("injected newGen prune dir-sync for callback test")
				setTestSyncManifestDir(t, func(d, reason string) error {
					if d == newDir && reason == "prune" {
						return errPruneSync
					}
					return nil
				})
				err = newGen.swapTables(ctx, []tableSpec{{name: compAddr, chunkCount: 1}}, chunks.GCMode_Full, nil)
				require.ErrorIs(t, err, errPruneSync)
				setTestSyncManifestDir(t, nil)

				var cbPutErr error
				done := make(chan error, 1)
				go func() {
					done <- gcs.GetMany(ctx, hash.NewHashSet(cA.Hash()), func(ctx context.Context, _ *chunks.Chunk) {
						cbPutErr = gcs.Put(ctx, chunks.NewChunk([]byte("newgen-retire-cb-new")), noopGetAddrs)
					})
				}()

				select {
				case gerr := <-done:
					require.NoError(t, gerr)
				case <-time.After(10 * time.Second):
					t.Fatal("gcs.Put inside newGen GetMany callback deadlocked draining its own read on pendingJournalRetire")
				}
				require.ErrorIs(t, cbPutErr, chunks.ErrGCGenerationExpired)

				// After callback finishes, retry succeeds and retires the journal cleanly.
				require.NoError(t, gcs.Put(ctx, chunks.NewChunk([]byte("newgen-retire-cb-retry")), noopGetAddrs))
				require.NoError(t, gcs.Close())
				require.Equal(t, uint64(0), qNew.Usage())
				require.Equal(t, uint64(0), qOld.Usage())
			})
		})

		t.Run("close_keeps_dirty_tail_root_uncertain_for_admitted_callback", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)

			cA := chunks.NewChunk([]byte("close-dirty-root-A"))
			require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
			ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			cB := chunks.NewChunk([]byte("close-dirty-root-B"))
			tBBytes, tBAddr, err := buildTable([][]byte{cB.Data()})
			require.NoError(t, err)
			pB, err := st.WriteTableFile(ctx, tBAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(tBBytes)), uint64(len(tBBytes)), nil
			})
			require.NoError(t, err)
			require.NoError(t, st.AddTableFilesToManifest(ctx, map[string]int{tBAddr.String(): 1}, noopGetAddrs))
			require.NoError(t, pB.Close())

			// Fail root-only syncData for B so dirtyTail holds flushed B record past A.
			cj := st.chunkJournal()
			errInjectedSync := errors.New("injected sync failure for close-dirty-root test")
			cj.wr.journal._testSyncDataHook = func() error { return errInjectedSync }
			ok, err = st.Commit(ctx, cB.Hash(), cA.Hash())
			require.ErrorIs(t, err, errInjectedSync)
			require.False(t, ok)
			cj.wr.journal._testSyncDataHook = nil

			inCallback := make(chan struct{})
			proceedRoot := make(chan struct{})
			var cbRootErr error
			getDone := make(chan error, 1)
			go func() {
				getDone <- st.GetMany(ctx, hash.NewHashSet(cA.Hash()), func(ctx context.Context, _ *chunks.Chunk) {
					close(inCallback)
					<-proceedRoot
					_, cbRootErr = st.Root(ctx)
				})
			}()

			<-inCallback
			closeWaiting := make(chan struct{}, 1)
			st.mu.Lock()
			st._testDrainWaitHook = func() {
				select {
				case closeWaiting <- struct{}{}:
				default:
				}
			}
			st.mu.Unlock()
			closeDone := make(chan error, 1)
			go func() {
				closeDone <- st.Close()
			}()

			select {
			case <-closeWaiting:
			case <-time.After(5 * time.Second):
				t.Fatal("Close() did not enter reader drain wait")
			}

			// Snapshot BEFORE Close truncates dirtyTail still replays B.
			crashDir := copyStoreSnapshotWithoutClose(t, nomsDir)
			qCrash := NewUnlimitedMemQuotaProvider()
			reopenedCrash, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), crashDir, qCrash, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)
			crashRoot, err := reopenedCrash.Root(ctx)
			require.NoError(t, err)
			require.Equal(t, cB.Hash(), crashRoot)
			require.NoError(t, reopenedCrash.Close())
			require.Equal(t, uint64(0), qCrash.Usage())

			// Admitted callback calling Root() while Close() is draining MUST still
			// observe dirtyTail uncertainty and return an error (NOT A, nil)!
			close(proceedRoot)
			require.NoError(t, <-getDone)
			require.Error(t, cbRootErr, "Root() inside admitted callback during Close drain must keep dirtyTail uncertainty")
			require.NoError(t, <-closeDone)
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("get_many_gc_retry_delivers_all_chunks_exactly_once_journal_and_table", func(t *testing.T) {
			for _, journaled := range []bool{false, true} {
				mode := "table"
				if journaled {
					mode = "journal"
				}
				t.Run(mode, func(t *testing.T) {
					nomsDir := makeInitializedLocalDir(t)
					q := NewUnlimitedMemQuotaProvider()
					var st *NomsBlockStore
					var err error
					if journaled {
						st, err = NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, JournalParserLoggingWarningsCb)
					} else {
						st, err = NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), nomsDir, defaultMemTableSize, 64, q, false)
					}
					require.NoError(t, err)

					c1 := chunks.NewChunk([]byte("gc-retry-omit-1-" + mode))
					c2 := chunks.NewChunk([]byte("gc-retry-omit-2-" + mode))
					require.NoError(t, st.Put(ctx, c1, noopGetAddrs))
					require.NoError(t, st.Put(ctx, c2, noopGetAddrs))
					ok, err := st.Commit(ctx, c1.Hash(), hash.Hash{})
					require.NoError(t, err)
					require.True(t, ok)

					// Determine request scan order (sorted by hash prefix).
					reqSet := hash.NewHashSet(c1.Hash(), c2.Hash())
					ordered := toGetRecords(reqSet)
					require.Len(t, ordered, 2)
					firstHash := *ordered[0].a
					secondHash := *ordered[1].a

					// Keeper admits firstHash (false) and blocks secondHash (true).
					blocked := make(chan struct{}, 1)
					keeper := func(h hash.Hash) bool {
						if h == secondHash {
							select {
							case blocked <- struct{}{}:
							default:
							}
							return true
						}
						return false
					}
					require.NoError(t, st.BeginGC(ctx, keeper, chunks.GCMode_Full))

					var countMu sync.Mutex
					counts := make(map[hash.Hash]int)
					getDone := make(chan error, 1)
					go func() {
						getDone <- st.GetMany(ctx, reqSet, func(ctx context.Context, got *chunks.Chunk) {
							countMu.Lock()
							counts[got.Hash()]++
							countMu.Unlock()
						})
					}()

					select {
					case <-blocked:
					case <-time.After(5 * time.Second):
						t.Fatalf("%s GetMany did not hit keeper block on second chunk", mode)
					}
					// Wait until GetMany enters waitForGC (outstandingReads == 0), then end GC.
					deadline := time.Now().Add(5 * time.Second)
					for time.Now().Before(deadline) {
						st.mu.RLock()
						r := st.outstandingReads
						st.mu.RUnlock()
						if r == 0 {
							break
						}
						time.Sleep(5 * time.Millisecond)
					}
					st.EndGC(chunks.GCMode_Full)

					select {
					case gerr := <-getDone:
						require.NoError(t, gerr)
					case <-time.After(10 * time.Second):
						t.Fatalf("%s GetMany did not finish after EndGC", mode)
					}

					require.Equal(t, 1, counts[firstHash], "%s first chunk must be delivered exactly once after GC retry", mode)
					require.Equal(t, 1, counts[secondHash], "%s second chunk must be delivered exactly once after GC retry", mode)

					require.NoError(t, st.Close())
					require.Equal(t, uint64(0), q.Usage())
				})
			}
		})

		t.Run("synchronous_keeper_panic_joins_started_table_workers_before_releasing_tables", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), nomsDir, defaultMemTableSize, 64, q, false)
			require.NoError(t, err)

			// Create two distinct table files T1 and T2.
			c1 := chunks.NewChunk([]byte("panic-join-worker-T1"))
			c2 := chunks.NewChunk([]byte("panic-join-worker-T2"))
			require.NoError(t, st.Put(ctx, c1, noopGetAddrs))
			ok, err := st.Commit(ctx, c1.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)
			require.NoError(t, st.Put(ctx, c2, noopGetAddrs))
			ok, err = st.Commit(ctx, c2.Hash(), c1.Hash())
			require.NoError(t, err)
			require.True(t, ok)

			// Whichever chunk's table is scanned SECOND panics synchronously in keeper
			// while the FIRST table's async worker is paused inside found().
			workerEntered := make(chan struct{})
			releaseWorker := make(chan struct{})
			var firstKept atomic.Bool
			var panickedHash atomic.Value
			keeper := func(h hash.Hash) bool {
				if firstKept.CompareAndSwap(false, true) {
					return false
				}
				// Wait briefly so the first table's eg.Go worker has actually started!
				select {
				case <-workerEntered:
				case <-time.After(5 * time.Second):
				}
				panickedHash.Store(h)
				panic("simulated synchronous keeper panic on second table")
			}
			require.NoError(t, st.BeginGC(ctx, keeper, chunks.GCMode_Full))

			panicRecovered := make(chan any, 1)
			go func() {
				var rec any
				defer func() { panicRecovered <- rec }()
				defer func() { rec = recover() }()
				_ = st.GetMany(ctx, hash.NewHashSet(c1.Hash(), c2.Hash()), func(ctx context.Context, _ *chunks.Chunk) {
					close(workerEntered)
					<-releaseWorker
				})
			}()

			<-workerEntered
			// Launch EndGC concurrently; it MUST NOT return while worker #1 is still
			// paused inside found(), even though table #2's keeper has panicked!
			endDone := make(chan struct{})
			go func() {
				st.EndGC(chunks.GCMode_Full)
				close(endDone)
			}()
			select {
			case <-endDone:
				t.Fatal("EndGC returned while worker #1 was still active during synchronous keeper panic unwind")
			case <-time.After(50 * time.Millisecond):
			}
			select {
			case rec := <-panicRecovered:
				t.Fatalf("GetMany finished unwinding (%v) before worker #1 completed", rec)
			default:
			}

			// Release worker #1: GetMany finishes joining worker #1, propagates the
			// panic cleanly, and EndGC + Close complete without hanging or racing!
			close(releaseWorker)
			select {
			case rec := <-panicRecovered:
				require.Equal(t, "simulated synchronous keeper panic on second table", rec)
			case <-time.After(10 * time.Second):
				t.Fatal("GetMany did not finish unwinding after worker #1 exited")
			}
			select {
			case <-endDone:
			case <-time.After(10 * time.Second):
				t.Fatal("EndGC hung after synchronous keeper panic unwind")
			}
			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("journal_get_many_bounded_batches_delivers_large_set_exactly_once", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)

			const totalChunks = 45 // spans multiple journalGetManyBatchCount (16) batches
			expected := make(map[hash.Hash][]byte, totalChunks)
			reqSet := make(hash.HashSet, totalChunks)
			var lastHash hash.Hash
			for i := 0; i < totalChunks; i++ {
				c := chunks.NewChunk([]byte(fmt.Sprintf("bounded-journal-batch-chunk-%03d", i)))
				require.NoError(t, st.Put(ctx, c, noopGetAddrs))
				expected[c.Hash()] = c.Data()
				reqSet.Insert(c.Hash())
				lastHash = c.Hash()
			}
			ok, err := st.Commit(ctx, lastHash, hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			var mu sync.Mutex
			counts := make(map[hash.Hash]int, totalChunks)
			err = st.GetMany(ctx, reqSet, func(ctx context.Context, got *chunks.Chunk) {
				mu.Lock()
				counts[got.Hash()]++
				mu.Unlock()
				require.Equal(t, expected[got.Hash()], got.Data())
			})
			require.NoError(t, err)
			require.Len(t, counts, totalChunks)
			for h := range expected {
				require.Equal(t, 1, counts[h], "chunk %s must be delivered exactly once across bounded journal batches", h)
			}

			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("journal_callback_put_after_swap_rebase_failure_returns_retryable", func(t *testing.T) {
			newDir := makeInitializedLocalDir(t)
			oldDir := makeInitializedLocalDir(t)
			qNew := NewUnlimitedMemQuotaProvider()
			qOld := NewUnlimitedMemQuotaProvider()

			newGen, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), newDir, qNew, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)
			oldGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), oldDir, defaultMemTableSize, 64, qOld, false)
			require.NoError(t, err)
			gcs := NewGenerationalCS(oldGen, newGen, nil)

			cA := chunks.NewChunk([]byte("swap-rebase-fail-cb-A"))
			require.NoError(t, gcs.Put(ctx, cA, noopGetAddrs))
			ok, err := gcs.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			compBytes, compAddr, err := buildTable([][]byte{cA.Data()})
			require.NoError(t, err)
			pComp, err := newGen.WriteTableFile(ctx, compAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(compBytes)), uint64(len(compBytes)), nil
			})
			require.NoError(t, err)
			defer pComp.Close()

			// Fail post-publication rebase in journal-removing swapTables so
			// newGen.tables STILL points at the old journal tableSet while
			// pendingJournalRetire and needsReconcile are armed.
			errRebase := errors.New("injected post-publication rebase failure for callback test")
			newGen.mu.Lock()
			newGen._testRebaseHook = func([]tableSpec) error { return errRebase }
			newGen.mu.Unlock()

			err = newGen.swapTables(ctx, []tableSpec{{name: compAddr, chunkCount: 1}}, chunks.GCMode_Full, nil)
			require.ErrorIs(t, err, errRebase)

			newGen.mu.Lock()
			newGen._testRebaseHook = nil
			_, stillHasJournal := newGen.tables.upstream[journalAddr]
			hasPendingRetire := newGen.pendingJournalRetire != nil
			hasPendingRec := newGen.hasPendingRecoveryLocked()
			newGen.mu.Unlock()
			require.True(t, stillHasJournal, "failed post-publication rebase must leave old journal tableSet installed")
			require.True(t, hasPendingRetire, "pendingJournalRetire must remain armed")
			require.True(t, hasPendingRec, "pending recovery must remain armed")

			var cbPutErr error
			done := make(chan error, 1)
			go func() {
				done <- gcs.GetMany(ctx, hash.NewHashSet(cA.Hash()), func(ctx context.Context, got *chunks.Chunk) {
					require.Equal(t, cA.Data(), got.Data())
					cbPutErr = gcs.Put(ctx, chunks.NewChunk([]byte("swap-rebase-fail-cb-write")), noopGetAddrs)
				})
			}()

			select {
			case gerr := <-done:
				require.NoError(t, gerr)
			case <-time.After(10 * time.Second):
				t.Fatal("gcs.Put inside journal callback deadlocked on finishDeferredCloses after post-publication swap rebase failure")
			}
			require.ErrorIs(t, cbPutErr, chunks.ErrGCGenerationExpired)

			// After callback exits, retry reconciles, closes the old tableSet, retires
			// the journal, and accepts the write cleanly.
			cRetry := chunks.NewChunk([]byte("swap-rebase-fail-cb-retry"))
			require.NoError(t, gcs.Put(ctx, cRetry, noopGetAddrs))
			newGen.mu.RLock()
			require.Nil(t, newGen.pendingJournalRetire)
			require.False(t, newGen.hasPendingRecoveryLocked())
			newGen.mu.RUnlock()

			require.NoError(t, gcs.Close())
			require.Equal(t, uint64(0), qNew.Usage())
			require.Equal(t, uint64(0), qOld.Usage())
		})

		t.Run("newgen_callback_put_with_unobserved_oldgen_swap_returns_retryable", func(t *testing.T) {
			t.Run("uncommitted_journal_spill", func(t *testing.T) {
				newDir := makeInitializedLocalDir(t)
				oldDir := makeInitializedLocalDir(t)
				qNew := NewUnlimitedMemQuotaProvider()
				qOld := NewUnlimitedMemQuotaProvider()

				newGen, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), newDir, qNew, false, JournalParserLoggingWarningsCb)
				require.NoError(t, err)
				oldGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), oldDir, defaultMemTableSize, 64, qOld, false)
				require.NoError(t, err)
				gcs := NewGenerationalCS(oldGen, newGen, nil)

				cOld := chunks.NewChunk([]byte("oldgen-swap-spill-old"))
				require.NoError(t, oldGen.Put(ctx, cOld, noopGetAddrs))
				ok, err := oldGen.Commit(ctx, cOld.Hash(), hash.Hash{})
				require.NoError(t, err)
				require.True(t, ok)

				cBase := chunks.NewChunk([]byte("oldgen-swap-spill-base"))
				require.NoError(t, gcs.Put(ctx, cBase, noopGetAddrs))
				ok, err = gcs.Commit(ctx, cBase.Hash(), hash.Hash{})
				require.NoError(t, err)
				require.True(t, ok)

				// Spill an uncommitted chunk into newGen's journal.
				cSpill := chunks.NewChunk([]byte("oldgen-swap-spill-uncommitted"))
				require.NoError(t, gcs.Put(ctx, cSpill, noopGetAddrs))
				newGen.mu.Lock()
				ts, _, err := newGen.tables.append(ctx, newGen.fatalBehavior, newGen.memtable, gcs.refCheck, nil, newGen.hasCache, newGen.stats)
				require.NoError(t, err)
				newGen.tables = ts
				newGen.memtable = nil
				newGen.mu.Unlock()
				cj := newGen.chunkJournal()
				require.True(t, cj.hasUncommitted())

				// Advance oldGen.gcSwapCount directly so gcs.seenOldGenSwapCount lags behind.
				oldCompBytes, oldCompAddr, err := buildTable([][]byte{cOld.Data()})
				require.NoError(t, err)
				pOldComp, err := oldGen.WriteTableFile(ctx, oldCompAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
					return io.NopCloser(bytes.NewReader(oldCompBytes)), uint64(len(oldCompBytes)), nil
				})
				require.NoError(t, err)
				defer pOldComp.Close()
				require.NoError(t, oldGen.swapTables(ctx, []tableSpec{{name: oldCompAddr, chunkCount: 1}}, chunks.GCMode_Full, nil))

				var cbPutErr error
				done := make(chan error, 1)
				go func() {
					done <- gcs.GetMany(ctx, hash.NewHashSet(cBase.Hash()), func(ctx context.Context, got *chunks.Chunk) {
						require.Equal(t, cBase.Data(), got.Data())
						cbPutErr = gcs.Put(ctx, chunks.NewChunk([]byte("oldgen-swap-spill-cb-write")), noopGetAddrs)
					})
				}()

				select {
				case gerr := <-done:
					require.NoError(t, gerr)
				case <-time.After(10 * time.Second):
					t.Fatal("gcs.Put inside newGen callback deadlocked draining its own read during oldGen watermark invalidation")
				}
				require.ErrorIs(t, cbPutErr, chunks.ErrGCGenerationExpired)

				// Watermark must still be pending and uncommitted spill untouched until retry.
				oldGen.mu.RLock()
				curOldSwap := oldGen.gcSwapCount
				oldGen.mu.RUnlock()
				newGen.mu.RLock()
				require.NotEqual(t, curOldSwap, gcs.seenOldGenSwapCount)
				newGen.mu.RUnlock()
				require.True(t, cj.hasUncommitted())

				// Retry after callback finishes applies invalidation and advances the watermark.
				require.NoError(t, gcs.Put(ctx, chunks.NewChunk([]byte("oldgen-swap-spill-retry")), noopGetAddrs))
				require.False(t, cj.hasUncommitted())
				newGen.mu.RLock()
				require.Equal(t, curOldSwap, gcs.seenOldGenSwapCount)
				newGen.mu.RUnlock()

				require.NoError(t, gcs.Close())
				require.Equal(t, uint64(0), qNew.Usage())
				require.Equal(t, uint64(0), qOld.Usage())
			})

			t.Run("novel_table", func(t *testing.T) {
				newDir := makeInitializedLocalDir(t)
				oldDir := makeInitializedLocalDir(t)
				qNew := NewUnlimitedMemQuotaProvider()
				qOld := NewUnlimitedMemQuotaProvider()

				newGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), newDir, defaultMemTableSize, 64, qNew, false)
				require.NoError(t, err)
				oldGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), oldDir, defaultMemTableSize, 64, qOld, false)
				require.NoError(t, err)
				gcs := NewGenerationalCS(oldGen, newGen, nil)

				cOld := chunks.NewChunk([]byte("oldgen-swap-novel-old"))
				require.NoError(t, oldGen.Put(ctx, cOld, noopGetAddrs))
				ok, err := oldGen.Commit(ctx, cOld.Hash(), hash.Hash{})
				require.NoError(t, err)
				require.True(t, ok)

				cBase := chunks.NewChunk([]byte("oldgen-swap-novel-base"))
				require.NoError(t, gcs.Put(ctx, cBase, noopGetAddrs))
				ok, err = gcs.Commit(ctx, cBase.Hash(), hash.Hash{})
				require.NoError(t, err)
				require.True(t, ok)

				// Spill a novel table on plain newGen.
				cNovel := chunks.NewChunk([]byte("oldgen-swap-novel-uncommitted"))
				require.NoError(t, gcs.Put(ctx, cNovel, noopGetAddrs))
				newGen.mu.Lock()
				ts, _, err := newGen.tables.append(ctx, newGen.fatalBehavior, newGen.memtable, gcs.refCheck, nil, newGen.hasCache, newGen.stats)
				require.NoError(t, err)
				newGen.tables = ts
				newGen.memtable = nil
				require.NotEmpty(t, newGen.tables.novel)
				newGen.mu.Unlock()

				oldCompBytes, oldCompAddr, err := buildTable([][]byte{cOld.Data()})
				require.NoError(t, err)
				pOldComp, err := oldGen.WriteTableFile(ctx, oldCompAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
					return io.NopCloser(bytes.NewReader(oldCompBytes)), uint64(len(oldCompBytes)), nil
				})
				require.NoError(t, err)
				defer pOldComp.Close()
				require.NoError(t, oldGen.swapTables(ctx, []tableSpec{{name: oldCompAddr, chunkCount: 1}}, chunks.GCMode_Full, nil))

				var cbPutErr error
				done := make(chan error, 1)
				go func() {
					done <- gcs.GetMany(ctx, hash.NewHashSet(cBase.Hash()), func(ctx context.Context, got *chunks.Chunk) {
						require.Equal(t, cBase.Data(), got.Data())
						cbPutErr = gcs.Put(ctx, chunks.NewChunk([]byte("oldgen-swap-novel-cb-write")), noopGetAddrs)
					})
				}()

				select {
				case gerr := <-done:
					require.NoError(t, gerr)
				case <-time.After(10 * time.Second):
					t.Fatal("gcs.Put inside newGen callback deadlocked closing its own tableSet during novel-table invalidation")
				}
				require.ErrorIs(t, cbPutErr, chunks.ErrGCGenerationExpired)

				oldGen.mu.RLock()
				curOldSwap := oldGen.gcSwapCount
				oldGen.mu.RUnlock()
				newGen.mu.RLock()
				require.NotEqual(t, curOldSwap, gcs.seenOldGenSwapCount)
				require.NotEmpty(t, newGen.tables.novel)
				newGen.mu.RUnlock()

				require.NoError(t, gcs.Put(ctx, chunks.NewChunk([]byte("oldgen-swap-novel-retry")), noopGetAddrs))
				newGen.mu.RLock()
				require.Equal(t, curOldSwap, gcs.seenOldGenSwapCount)
				require.Empty(t, newGen.tables.novel)
				newGen.mu.RUnlock()

				require.NoError(t, gcs.Close())
				require.Equal(t, uint64(0), qNew.Usage())
				require.Equal(t, uint64(0), qOld.Usage())
			})
		})

		t.Run("journal_batch_revalidation_miss_falls_back_to_durable_table", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)

			// Commit 2*journalGetManyBatchCount (32) chunks + an alternate root chunk
			// into the journal so any subsequent uncommitted spill lands in Batch 3
			// while Batch 1 callbacks fill all 16 errgroup workers and park Batch 2
			// before Batch 3 revalidates the spilled chunk.
			const batchFill = 2 * journalGetManyBatchCount
			reqSet := make(hash.HashSet, batchFill+1)
			expected := make(map[hash.Hash][]byte, batchFill+1)
			var lastRoot hash.Hash
			for i := 0; i < batchFill; i++ {
				c := chunks.NewChunk([]byte(fmt.Sprintf("reval-fallback-batch-%03d", i)))
				require.NoError(t, st.Put(ctx, c, noopGetAddrs))
				reqSet.Insert(c.Hash())
				expected[c.Hash()] = c.Data()
				lastRoot = c.Hash()
			}
			cAltRoot := chunks.NewChunk([]byte("reval-fallback-alt-root"))
			require.NoError(t, st.Put(ctx, cAltRoot, noopGetAddrs))
			ok, err := st.Commit(ctx, lastRoot, hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			// Spill cTarget into the uncommitted journal tail FIRST (largest offset ->
			// Batch 3), THEN import durable table T containing cTarget so both
			// journalAddr (with uncommitted spill cTarget) and durable table T exist
			// in st.tables.upstream simultaneously.
			cTarget := chunks.NewChunk([]byte("reval-fallback-target-X"))
			reqSet.Insert(cTarget.Hash())
			expected[cTarget.Hash()] = cTarget.Data()

			require.NoError(t, st.Put(ctx, cTarget, noopGetAddrs))
			st.mu.Lock()
			ts, _, serr := st.tables.append(ctx, st.fatalBehavior, st.memtable, st.refCheck, nil, st.hasCache, st.stats)
			require.NoError(t, serr)
			st.tables = ts
			st.memtable = nil
			st.mu.Unlock()
			require.True(t, st.chunkJournal().hasUncommitted())

			tBytes, tAddr, err := buildTable([][]byte{cTarget.Data()})
			require.NoError(t, err)
			pT, err := st.WriteTableFile(ctx, tAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(tBytes)), uint64(len(tBytes)), nil
			})
			require.NoError(t, err)
			require.NoError(t, st.AddTableFilesToManifest(ctx, map[string]int{tAddr.String(): 1}, noopGetAddrs))
			require.NoError(t, pT.Close())
			require.True(t, st.chunkJournal().hasUncommitted(), "AddTableFilesToManifest keeps uncommitted journal spill intact")

			// Explicitly drive the journal source BEFORE the durable table source on
			// the shared request slice (matching the journal-first iteration order of
			// tableSet.getMany) under an active read registration, and synchronize on
			// the journal's actual batch revalidation miss hook so the test cannot
			// pass without exercising the revalidation-miss fallback path.
			cj := st.chunkJournal()
			wr := cj.wr
			var revalMissHit atomic.Bool
			wr._testOnBatchRevalidationMiss = func(h hash.Hash) {
				if h == cTarget.Hash() {
					revalMissHit.Store(true)
				}
			}
			defer func() {
				wr._testOnBatchRevalidationMiss = nil
			}()

			st.mu.Lock()
			_, endRead, _ := st.beginRead()
			tables := st.tables
			tables.acquire()
			specsMap := make(map[hash.Hash]uint32, len(st.upstream.specs))
			for _, s := range st.upstream.specs {
				specsMap[s.name] = s.chunkCount
			}
			st.mu.Unlock()
			defer func() {
				if tables != nil {
					tables.release()
				}
				if endRead != nil {
					st.mu.Lock()
					endRead()
					st.mu.Unlock()
				}
			}()

			jSrc, ok := tables.upstream[journalAddr]
			require.True(t, ok, "journal source must be present in upstream tableSet")
			tSrc, ok := tables.upstream[tAddr]
			require.True(t, ok, "durable table T must be present in upstream tableSet")

			reqs := toGetRecords(reqSet)
			targetIdx := -1
			for i := range reqs {
				if *reqs[i].a == cTarget.Hash() {
					targetIdx = i
					break
				}
			}
			require.NotEqual(t, -1, targetIdx)

			var mu sync.Mutex
			delivered := make(map[hash.Hash]int, len(reqSet))
			batch1Arrived := make(chan struct{}, journalGetManyBatchCount)
			releaseBatch1 := make(chan struct{})
			var pausedBatch1 atomic.Int32

			eg, egCtx := errgroup.WithContext(ctx)
			eg.SetLimit(journalGetManyBatchCount)
			foundFn := func(_ context.Context, got *chunks.Chunk) {
				h := got.Hash()
				mu.Lock()
				delivered[h]++
				mu.Unlock()
				if h != cTarget.Hash() && pausedBatch1.Add(1) <= journalGetManyBatchCount {
					batch1Arrived <- struct{}{}
					<-releaseBatch1
				}
			}

			type jResult struct {
				remaining bool
				gcb       gcBehavior
				err       error
			}
			jDone := make(chan jResult, 1)
			go func() {
				rem, gcb, gerr := jSrc.getMany(egCtx, eg, reqs, foundFn, nil, st.stats)
				jDone <- jResult{remaining: rem, gcb: gcb, err: gerr}
			}()

			// Wait until all 16 errgroup workers are occupied by Batch 1 callbacks,
			// deterministically parking Batch 2 before Batch 3 revalidates cTarget.
			for i := 0; i < journalGetManyBatchCount; i++ {
				select {
				case <-batch1Arrived:
				case <-time.After(5 * time.Second):
					t.Fatal("batch 1 did not fill all 16 errgroup workers")
				}
			}

			// Discard uncommitted spill cTarget via root-changing OverwriteStoreManifest
			// retaining durable table T while Batch 3 has not yet read cTarget.
			require.NoError(t, OverwriteStoreManifest(ctx, st, cAltRoot.Hash(), specsMap, nil))
			require.False(t, cj.hasUncommitted())
			close(releaseBatch1)

			var jr jResult
			select {
			case jr = <-jDone:
			case <-time.After(10 * time.Second):
				t.Fatal("journalChunkSource.getMany hung")
			}
			require.NoError(t, jr.err)
			require.Equal(t, gcBehavior_Continue, jr.gcb)
			require.True(t, revalMissHit.Load(), "journalChunkSource must have hit batch revalidation miss for cTarget")
			require.True(t, jr.remaining, "journalChunkSource must report remaining=true after revalidation miss")
			require.False(t, reqs[targetIdx].found, "journalChunkSource must clear reqs[target].found after revalidation miss")

			// Durable table T now runs after journalChunkSource and MUST satisfy cTarget.
			tRem, tGcb, tErr := tSrc.getMany(egCtx, eg, reqs, foundFn, nil, st.stats)
			require.NoError(t, tErr)
			require.Equal(t, gcBehavior_Continue, tGcb)
			require.False(t, tRem, "durable table T must satisfy the remaining cTarget request")
			require.NoError(t, eg.Wait())

			for h := range expected {
				require.Equal(t, 1, delivered[h], "chunk %s must be delivered exactly once across journal + fallback table", h)
			}

			tables.release()
			tables = nil
			st.mu.Lock()
			endRead()
			endRead = nil
			st.mu.Unlock()
			require.NoError(t, st.Rebase(ctx))
			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("independent_writer_waits_for_gc_and_completes_while_unrelated_reader_active", func(t *testing.T) {
			for _, mode := range []chunks.GCMode{chunks.GCMode_Default, chunks.GCMode_Full} {
				modeName := "default"
				if mode == chunks.GCMode_Full {
					modeName = "full"
				}
				t.Run(modeName, func(t *testing.T) {
					newDir := makeInitializedLocalDir(t)
					oldDir := makeInitializedLocalDir(t)
					qNew := NewUnlimitedMemQuotaProvider()
					qOld := NewUnlimitedMemQuotaProvider()

					newGen, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), newDir, qNew, false, JournalParserLoggingWarningsCb)
					require.NoError(t, err)
					oldGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), oldDir, defaultMemTableSize, 64, qOld, false)
					require.NoError(t, err)
					gcs := NewGenerationalCS(oldGen, newGen, nil)

					cOld := chunks.NewChunk([]byte("indep-writer-old-" + modeName))
					require.NoError(t, oldGen.Put(ctx, cOld, noopGetAddrs))
					ok, err := oldGen.Commit(ctx, cOld.Hash(), hash.Hash{})
					require.NoError(t, err)
					require.True(t, ok)

					cNew := chunks.NewChunk([]byte("indep-writer-new-" + modeName))
					require.NoError(t, gcs.Put(ctx, cNew, noopGetAddrs))
					ok, err = gcs.Commit(ctx, cNew.Hash(), hash.Hash{})
					require.NoError(t, err)
					require.True(t, ok)

					cWrite := chunks.NewChunk([]byte("indep-writer-blocked-" + modeName))
					keeper := func(h hash.Hash) bool {
						return h == cWrite.Hash()
					}
					require.NoError(t, gcs.BeginGC(ctx, keeper, mode))

					// Park an unrelated reader in newGen (and also oldGen for Full GC).
					newReaderIn := make(chan struct{})
					releaseReaders := make(chan struct{})
					newReadDone := make(chan error, 1)
					go func() {
						newReadDone <- gcs.GetMany(ctx, hash.NewHashSet(cNew.Hash()), func(ctx context.Context, _ *chunks.Chunk) {
							close(newReaderIn)
							<-releaseReaders
						})
					}()
					<-newReaderIn

					var oldReadDone chan error
					if mode == chunks.GCMode_Full {
						oldReaderIn := make(chan struct{})
						oldReadDone = make(chan error, 1)
						go func() {
							oldReadDone <- gcs.GetMany(ctx, hash.NewHashSet(cOld.Hash()), func(ctx context.Context, _ *chunks.Chunk) {
								close(oldReaderIn)
								<-releaseReaders
							})
						}()
						<-oldReaderIn
					}

					// An independent goroutine calling Put MUST wait for EndGC and NOT fail
					// with ErrGCGenerationExpired just because unrelated readers are active.
					putDone := make(chan error, 1)
					go func() {
						putDone <- gcs.Put(ctx, cWrite, noopGetAddrs)
					}()
					select {
					case perr := <-putDone:
						t.Fatalf("independent writer returned early (%v) instead of waiting for EndGC", perr)
					case <-time.After(50 * time.Millisecond):
					}

					close(releaseReaders)
					require.NoError(t, <-newReadDone)
					if oldReadDone != nil {
						require.NoError(t, <-oldReadDone)
					}
					gcs.EndGC(mode)

					select {
					case perr := <-putDone:
						require.NoError(t, perr, "independent writer must succeed once EndGC completes")
					case <-time.After(10 * time.Second):
						t.Fatal("independent writer did not complete after EndGC")
					}

					got, err := gcs.Get(ctx, cWrite.Hash())
					require.NoError(t, err)
					require.Equal(t, cWrite.Data(), got.Data())

					require.NoError(t, gcs.Close())
					require.Equal(t, uint64(0), qNew.Usage())
					require.Equal(t, uint64(0), qOld.Usage())
				})
			}
		})

		t.Run("nested_get_from_admitted_memtable_callback_proceeds_during_gc_install_pending", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), nomsDir, defaultMemTableSize, 64, q, false)
			require.NoError(t, err)

			cDisk := chunks.NewChunk([]byte("nested-get-gc-install-disk"))
			require.NoError(t, st.Put(ctx, cDisk, noopGetAddrs))
			ok, err := st.Commit(ctx, cDisk.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			// Leave cMem unflushed in memtable so GetMany delivers it via the memtable path.
			cMem := chunks.NewChunk([]byte("nested-get-gc-install-mem"))
			require.NoError(t, st.Put(ctx, cMem, noopGetAddrs))

			inCallback := make(chan struct{})
			runNested := make(chan struct{})
			nestedFinished := make(chan struct{})
			exitCallback := make(chan struct{})
			var nestedChunk chunks.Chunk
			var nestedHas bool
			var nestedErr error

			getManyDone := make(chan error, 1)
			go func() {
				getManyDone <- st.GetMany(ctx, hash.NewHashSet(cMem.Hash()), func(cbCtx context.Context, got *chunks.Chunk) {
					require.Equal(t, cMem.Data(), got.Data())
					close(inCallback)
					<-runNested
					nestedChunk, nestedErr = st.Get(cbCtx, cDisk.Hash())
					if nestedErr == nil {
						nestedHas, nestedErr = st.Has(cbCtx, cDisk.Hash())
					}
					close(nestedFinished)
					<-exitCallback
				})
			}()

			<-inCallback

			// Launch BeginGC so gcInstallPending becomes true while draining outer GetMany.
			beginDone := make(chan error, 1)
			go func() {
				beginDone <- st.BeginGC(ctx, func(hash.Hash) bool { return false }, chunks.GCMode_Full)
			}()
			deadline := time.Now().Add(5 * time.Second)
			for time.Now().Before(deadline) {
				st.mu.RLock()
				pending := st.gcInstallPending
				st.mu.RUnlock()
				if pending {
					break
				}
				time.Sleep(5 * time.Millisecond)
			}
			st.mu.RLock()
			require.True(t, st.gcInstallPending, "BeginGC must be waiting in gcInstallPending")
			st.mu.RUnlock()

			// An external Get MUST still park behind gcInstallPending.
			extDone := make(chan error, 1)
			go func() {
				_, gerr := st.Get(ctx, cDisk.Hash())
				extDone <- gerr
			}()
			select {
			case gerr := <-extDone:
				t.Fatalf("external Get bypassed gcInstallPending (%v)", gerr)
			case <-time.After(30 * time.Millisecond):
			}

			// Nested Get + Has from the admitted memtable callback MUST proceed immediately.
			close(runNested)
			select {
			case <-nestedFinished:
			case <-time.After(10 * time.Second):
				t.Fatal("nested Get/Has inside admitted memtable callback deadlocked on gcInstallPending")
			}
			require.NoError(t, nestedErr)
			require.Equal(t, cDisk.Data(), nestedChunk.Data())
			require.True(t, nestedHas)

			// Releasing the outer callback lets BeginGC finish installing and unblocks external Get.
			close(exitCallback)
			require.NoError(t, <-getManyDone)
			require.NoError(t, <-beginDone)
			require.NoError(t, <-extDone)

			st.EndGC(chunks.GCMode_Full)
			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("synchronous_keeper_panic_on_journal_and_memtable_does_not_strand_locks", func(t *testing.T) {
			t.Run("journal", func(t *testing.T) {
				nomsDir := makeInitializedLocalDir(t)
				q := NewUnlimitedMemQuotaProvider()
				st, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, JournalParserLoggingWarningsCb)
				require.NoError(t, err)

				cJ := chunks.NewChunk([]byte("keeper-panic-journal-chunk"))
				require.NoError(t, st.Put(ctx, cJ, noopGetAddrs))
				ok, err := st.Commit(ctx, cJ.Hash(), hash.Hash{})
				require.NoError(t, err)
				require.True(t, ok)

				require.NoError(t, st.BeginGC(ctx, func(h hash.Hash) bool {
					if h == cJ.Hash() {
						panic("simulated journal keeper panic")
					}
					return false
				}, chunks.GCMode_Full))

				var recovered any
				func() {
					defer func() { recovered = recover() }()
					_ = st.GetMany(ctx, hash.NewHashSet(cJ.Hash()), func(context.Context, *chunks.Chunk) {})
				}()
				require.Equal(t, "simulated journal keeper panic", recovered)

				// EndGC, subsequent journal writes (acquiring s.journal.lock.Lock()),
				// and Close must all succeed without hanging.
				done := make(chan error, 1)
				go func() {
					st.EndGC(chunks.GCMode_Full)
					cAfter := chunks.NewChunk([]byte("keeper-panic-journal-after"))
					if err := st.Put(ctx, cAfter, noopGetAddrs); err != nil {
						done <- err
						return
					}
					if _, err := st.Commit(ctx, cAfter.Hash(), cJ.Hash()); err != nil {
						done <- err
						return
					}
					done <- st.Close()
				}()
				select {
				case derr := <-done:
					require.NoError(t, derr)
				case <-time.After(10 * time.Second):
					t.Fatal("journal lock or reader count stranded after recovered keeper panic")
				}
				require.Equal(t, uint64(0), q.Usage())
			})

			t.Run("memtable", func(t *testing.T) {
				nomsDir := makeInitializedLocalDir(t)
				q := NewUnlimitedMemQuotaProvider()
				st, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), nomsDir, defaultMemTableSize, 64, q, false)
				require.NoError(t, err)

				cM := chunks.NewChunk([]byte("keeper-panic-memtable-chunk"))
				require.NoError(t, st.Put(ctx, cM, noopGetAddrs))

				require.NoError(t, st.BeginGC(ctx, func(h hash.Hash) bool {
					if h == cM.Hash() {
						panic("simulated memtable keeper panic")
					}
					return false
				}, chunks.GCMode_Full))

				var recovered any
				func() {
					defer func() { recovered = recover() }()
					_ = st.GetMany(ctx, hash.NewHashSet(cM.Hash()), func(context.Context, *chunks.Chunk) {})
				}()
				require.Equal(t, "simulated memtable keeper panic", recovered)

				// Also verify Get() on a memtable keeper panic releases nbs.mu cleanly.
				recovered = nil
				func() {
					defer func() { recovered = recover() }()
					_, _ = st.Get(ctx, cM.Hash())
				}()
				require.Equal(t, "simulated memtable keeper panic", recovered)

				// EndGC (acquires nbs.mu), Commit, and Close must all succeed without hanging.
				done := make(chan error, 1)
				go func() {
					st.EndGC(chunks.GCMode_Full)
					if _, err := st.Commit(ctx, cM.Hash(), hash.Hash{}); err != nil {
						done <- err
						return
					}
					done <- st.Close()
				}()
				select {
				case derr := <-done:
					require.NoError(t, derr)
				case <-time.After(10 * time.Second):
					t.Fatal("nbs.mu stranded after recovered memtable keeper panic")
				}
				require.Equal(t, uint64(0), q.Usage())
			})
		})

		t.Run("commit_rechecks_root_keeper_across_gc_cycle_transition_and_memtable_spill", func(t *testing.T) {
			t.Run("cycle_transition_before_update_manifest", func(t *testing.T) {
				nomsDir := makeInitializedLocalDir(t)
				q := NewUnlimitedMemQuotaProvider()
				st, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), nomsDir, defaultMemTableSize, 64, q, false)
				require.NoError(t, err)

				cA := chunks.NewChunk([]byte("commit-cycle-A"))
				cB := chunks.NewChunk([]byte("commit-cycle-B"))
				require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
				ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
				require.NoError(t, err)
				require.True(t, ok)

				// Pre-stage cB in durable table so Commit(B, A) does not block on Put.
				tBBytes, tBAddr, err := buildTable([][]byte{cB.Data()})
				require.NoError(t, err)
				pB, err := st.WriteTableFile(ctx, tBAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
					return io.NopCloser(bytes.NewReader(tBBytes)), uint64(len(tBBytes)), nil
				})
				require.NoError(t, err)
				require.NoError(t, st.AddTableFilesToManifest(ctx, map[string]int{tBAddr.String(): 1}, noopGetAddrs))
				require.NoError(t, pB.Close())

				// Cycle 1 keeper blocks root cB.
				hit1 := make(chan struct{}, 1)
				require.NoError(t, st.BeginGC(ctx, func(h hash.Hash) bool {
					if h == cB.Hash() {
						select {
						case hit1 <- struct{}{}:
						default:
						}
						return true
					}
					return false
				}, chunks.GCMode_Full))

				commitDone := make(chan error, 1)
				go func() {
					ok, cerr := st.Commit(ctx, cB.Hash(), cA.Hash())
					if cerr == nil && !ok {
						cerr = errors.New("unexpected false commit")
					}
					commitDone <- cerr
				}()

				select {
				case <-hit1:
				case <-time.After(5 * time.Second):
					t.Fatal("Commit did not hit cycle 1 root keeper")
				}

				// Atomically end cycle 1 and start cycle 2 under st.mu BEFORE Commit
				// reacquires st.mu, so Commit's waitForGC wakes up on cycle mismatch!
				hit2 := make(chan struct{}, 1)
				st.mu.Lock()
				st.lockedEndGC()
				require.NoError(t, st.lockedBeginGCWithMode(ctx, func(h hash.Hash) bool {
					if h == cB.Hash() {
						select {
						case hit2 <- struct{}{}:
						default:
						}
						return true
					}
					return false
				}, chunks.GCMode_Full))
				st.mu.Unlock()

				select {
				case <-hit2:
				case <-time.After(5 * time.Second):
					t.Fatal("Commit did not re-evaluate cycle 2 root keeper after cycle transition")
				}
				select {
				case cerr := <-commitDone:
					t.Fatalf("Commit bypassed cycle 2 root keeper and finished early (%v)", cerr)
				case <-time.After(40 * time.Millisecond):
				}

				st.EndGC(chunks.GCMode_Full)
				select {
				case cerr := <-commitDone:
					require.NoError(t, cerr)
				case <-time.After(10 * time.Second):
					t.Fatal("Commit did not complete after cycle 2 EndGC")
				}
				root, err := st.Root(ctx)
				require.NoError(t, err)
				require.Equal(t, cB.Hash(), root)

				require.NoError(t, st.Close())
				require.Equal(t, uint64(0), q.Usage())
			})

			t.Run("cycle_transition_after_memtable_spill_wait", func(t *testing.T) {
				nomsDir := makeInitializedLocalDir(t)
				q := NewUnlimitedMemQuotaProvider()
				st, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), nomsDir, defaultMemTableSize, 64, q, false)
				require.NoError(t, err)

				cA := chunks.NewChunk([]byte("commit-spill-cycle-A"))
				cB := chunks.NewChunk([]byte("commit-spill-cycle-B"))
				cMem := chunks.NewChunk([]byte("commit-spill-cycle-mem"))
				require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
				ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
				require.NoError(t, err)
				require.True(t, ok)

				// Pre-stage cB in durable table and put duplicate cA into memtable so
				// updateManifest's memtable spill deduplicates cA against durable tables
				// and invokes cycle 1's keeper(cA) -> gcBehavior_Block!
				tBBytes, tBAddr, err := buildTable([][]byte{cB.Data()})
				require.NoError(t, err)
				pB, err := st.WriteTableFile(ctx, tBAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
					return io.NopCloser(bytes.NewReader(tBBytes)), uint64(len(tBBytes)), nil
				})
				require.NoError(t, err)
				require.NoError(t, st.AddTableFilesToManifest(ctx, map[string]int{tBAddr.String(): 1}, noopGetAddrs))
				require.NoError(t, pB.Close())
				require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
				require.NoError(t, st.Put(ctx, cMem, noopGetAddrs))

				// Cycle 1 admits root cB but blocks cA during updateManifest's memtable spill!
				spillHit1 := make(chan struct{}, 1)
				require.NoError(t, st.BeginGC(ctx, func(h hash.Hash) bool {
					if h == cA.Hash() {
						select {
						case spillHit1 <- struct{}{}:
						default:
						}
						return true
					}
					return false
				}, chunks.GCMode_Full))

				commitDone := make(chan error, 1)
				go func() {
					ok, cerr := st.Commit(ctx, cB.Hash(), cA.Hash())
					if cerr == nil && !ok {
						cerr = errors.New("unexpected false commit")
					}
					commitDone <- cerr
				}()

				select {
				case <-spillHit1:
				case <-time.After(5 * time.Second):
					t.Fatal("Commit did not hit cycle 1 memtable spill keeper")
				}

				// Atomically end cycle 1 and start cycle 2 whose keeper admits cMem
				// but BLOCKS root cB!
				rootHit2 := make(chan struct{}, 1)
				st.mu.Lock()
				st.lockedEndGC()
				require.NoError(t, st.lockedBeginGCWithMode(ctx, func(h hash.Hash) bool {
					if h == cB.Hash() {
						select {
						case rootHit2 <- struct{}{}:
						default:
						}
						return true
					}
					return false
				}, chunks.GCMode_Full))
				st.mu.Unlock()

				select {
				case <-rootHit2:
				case <-time.After(5 * time.Second):
					t.Fatal("updateManifest did not re-check root keeper after memtable spill waitForGC")
				}
				select {
				case cerr := <-commitDone:
					t.Fatalf("Commit bypassed cycle 2 root keeper after memtable spill wait (%v)", cerr)
				case <-time.After(40 * time.Millisecond):
				}

				st.EndGC(chunks.GCMode_Full)
				select {
				case cerr := <-commitDone:
					require.NoError(t, cerr)
				case <-time.After(10 * time.Second):
					t.Fatal("Commit did not complete after cycle 2 EndGC")
				}
				root, err := st.Root(ctx)
				require.NoError(t, err)
				require.Equal(t, cB.Hash(), root)

				require.NoError(t, st.Close())
				require.Equal(t, uint64(0), q.Usage())
			})
		})

		t.Run("newgen_callback_oldgen_read_returns_retryable_during_full_gc", func(t *testing.T) {
			newDir := makeInitializedLocalDir(t)
			oldDir := makeInitializedLocalDir(t)
			qNew := NewUnlimitedMemQuotaProvider()
			qOld := NewUnlimitedMemQuotaProvider()

			newGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), newDir, defaultMemTableSize, 64, qNew, false)
			require.NoError(t, err)
			oldGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), oldDir, defaultMemTableSize, 64, qOld, false)
			require.NoError(t, err)
			gcs := NewGenerationalCS(oldGen, newGen, nil)

			cOld := chunks.NewChunk([]byte("newgen-cb-oldgen-read-old"))
			require.NoError(t, oldGen.Put(ctx, cOld, noopGetAddrs))
			ok, err := oldGen.Commit(ctx, cOld.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			cNew := chunks.NewChunk([]byte("newgen-cb-oldgen-read-new"))
			require.NoError(t, gcs.Put(ctx, cNew, noopGetAddrs))
			ok, err = gcs.Commit(ctx, cNew.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			// Full GC keeper admits cNew (table-backed in newGen) and blocks cOld (oldGen).
			keeper := func(h hash.Hash) bool {
				return h == cOld.Hash()
			}
			require.NoError(t, gcs.BeginGC(ctx, keeper, chunks.GCMode_Full))

			inCallback := make(chan struct{})
			proceedGet := make(chan struct{})
			var cbGetErr error
			getManyDone := make(chan error, 1)
			go func() {
				getManyDone <- gcs.GetMany(ctx, hash.NewHashSet(cNew.Hash()), func(cbCtx context.Context, got *chunks.Chunk) {
					require.Equal(t, cNew.Data(), got.Data())
					close(inCallback)
					<-proceedGet
					_, cbGetErr = gcs.Get(cbCtx, cOld.Hash())
				})
			}()

			<-inCallback
			// Simulate full GC collector running newGen swapTables before EndGC.
			compBytes, compAddr, err := buildTable([][]byte{cNew.Data()})
			require.NoError(t, err)
			pComp, err := newGen.WriteTableFile(ctx, compAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(compBytes)), uint64(len(compBytes)), nil
			})
			require.NoError(t, err)
			defer pComp.Close()

			swapAndEndDone := make(chan error, 1)
			go func() {
				serr := newGen.swapTables(ctx, []tableSpec{{name: compAddr, chunkCount: 1}}, chunks.GCMode_Full, nil)
				gcs.EndGC(chunks.GCMode_Full)
				swapAndEndDone <- serr
			}()
			select {
			case serr := <-swapAndEndDone:
				t.Fatalf("newGen.swapTables finished early (%v) while callback still held table reference", serr)
			case <-time.After(30 * time.Millisecond):
			}

			close(proceedGet)
			select {
			case gerr := <-getManyDone:
				require.NoError(t, gerr)
			case <-time.After(10 * time.Second):
				t.Fatal("gcs.Get(cbCtx, oldOnlyHash) inside newGen callback deadlocked during full GC")
			}
			require.ErrorIs(t, cbGetErr, chunks.ErrGCGenerationExpired)

			select {
			case serr := <-swapAndEndDone:
				require.NoError(t, serr)
			case <-time.After(10 * time.Second):
				t.Fatal("swapTables + EndGC deadlocked after newGen callback exited")
			}

			gotOld, err := gcs.Get(ctx, cOld.Hash())
			require.NoError(t, err)
			require.Equal(t, cOld.Data(), gotOld.Data())

			require.NoError(t, gcs.Close())
			require.Equal(t, uint64(0), qNew.Usage())
			require.Equal(t, uint64(0), qOld.Usage())
		})

		t.Run("retained_callback_context_cannot_bypass_gc_install_pending_after_read_ends", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), nomsDir, defaultMemTableSize, 64, q, false)
			require.NoError(t, err)

			cDisk := chunks.NewChunk([]byte("retained-ctx-disk"))
			require.NoError(t, st.Put(ctx, cDisk, noopGetAddrs))
			ok, err := st.Commit(ctx, cDisk.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			cMem := chunks.NewChunk([]byte("retained-ctx-mem"))
			require.NoError(t, st.Put(ctx, cMem, noopGetAddrs))

			// Capture and retain the memtable callback's context, then let GetMany return.
			var retainedCtx context.Context
			require.NoError(t, st.GetMany(ctx, hash.NewHashSet(cMem.Hash()), func(cbCtx context.Context, _ *chunks.Chunk) {
				retainedCtx = cbCtx
			}))
			require.NotNil(t, retainedCtx)
			require.False(t, st.isActiveRead(retainedCtx), "activeReadToken must be invalidated once GetMany finishes")

			// Hold an independent active read while BeginGC sets gcInstallPending.
			holdIn := make(chan struct{})
			releaseHold := make(chan struct{})
			holdDone := make(chan error, 1)
			go func() {
				holdDone <- st.GetMany(ctx, hash.NewHashSet(cDisk.Hash()), func(context.Context, *chunks.Chunk) {
					close(holdIn)
					<-releaseHold
				})
			}()
			<-holdIn

			keeperCalledForRetained := make(chan struct{}, 1)
			beginDone := make(chan error, 1)
			go func() {
				beginDone <- st.BeginGC(ctx, func(h hash.Hash) bool {
					if h == cDisk.Hash() {
						select {
						case keeperCalledForRetained <- struct{}{}:
						default:
						}
					}
					return false
				}, chunks.GCMode_Full)
			}()
			deadline := time.Now().Add(5 * time.Second)
			for time.Now().Before(deadline) {
				st.mu.RLock()
				pending := st.gcInstallPending
				st.mu.RUnlock()
				if pending {
					break
				}
				time.Sleep(5 * time.Millisecond)
			}
			st.mu.RLock()
			require.True(t, st.gcInstallPending)
			st.mu.RUnlock()

			// Reusing the retained callback context MUST park behind gcInstallPending
			// and MUST observe the newly installed keeper once BeginGC completes!
			retainedGetDone := make(chan error, 1)
			go func() {
				_, gerr := st.Get(retainedCtx, cDisk.Hash())
				retainedGetDone <- gerr
			}()
			select {
			case gerr := <-retainedGetDone:
				t.Fatalf("retained callback context bypassed gcInstallPending (%v)", gerr)
			case <-time.After(40 * time.Millisecond):
			}

			close(releaseHold)
			require.NoError(t, <-holdDone)
			require.NoError(t, <-beginDone)
			require.NoError(t, <-retainedGetDone)
			select {
			case <-keeperCalledForRetained:
			default:
				t.Fatal("Get using retained callback context did not run under newly installed keeper")
			}

			st.EndGC(chunks.GCMode_Full)
			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("callback_rebase_returns_retryable_while_independent_rebase_drains_journal_retire", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)

			cA := chunks.NewChunk([]byte("cb-rebase-swapmu-A"))
			require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
			ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			compBytes, compAddr, err := buildTable([][]byte{cA.Data()})
			require.NoError(t, err)
			pComp, err := st.WriteTableFile(ctx, compAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(compBytes)), uint64(len(compBytes)), nil
			})
			require.NoError(t, err)
			defer pComp.Close()

			// Fail post-publication rebase so old journal tableSet stays installed
			// with pendingJournalRetire armed.
			errRebase := errors.New("injected rebase failure for callback Rebase test")
			st.mu.Lock()
			st._testRebaseHook = func([]tableSpec) error { return errRebase }
			st.mu.Unlock()
			require.ErrorIs(t, st.swapTables(ctx, []tableSpec{{name: compAddr, chunkCount: 1}}, chunks.GCMode_Full, nil), errRebase)
			st.mu.Lock()
			st._testRebaseHook = nil
			st.mu.Unlock()

			inCallback := make(chan struct{})
			proceedRebase := make(chan struct{})
			var cbRebaseErr error
			getDone := make(chan error, 1)
			go func() {
				getDone <- st.GetMany(ctx, hash.NewHashSet(cA.Hash()), func(cbCtx context.Context, _ *chunks.Chunk) {
					close(inCallback)
					<-proceedRebase
					cbRebaseErr = st.Rebase(cbCtx)
				})
			}()

			<-inCallback
			// Start an independent Rebase which detaches oldTables and waits to drain
			// the active callback (without holding swapMu across the drain!).
			indepRebaseDone := make(chan error, 1)
			go func() {
				indepRebaseDone <- st.Rebase(ctx)
			}()
			select {
			case rerr := <-indepRebaseDone:
				t.Fatalf("independent Rebase finished early (%v) while journal callback was still active", rerr)
			case <-time.After(30 * time.Millisecond):
			}

			// Callback calling st.Rebase(cbCtx) MUST return ErrGCGenerationExpired
			// immediately without blocking on swapMu or finishDeferredCloses!
			close(proceedRebase)
			select {
			case gerr := <-getDone:
				require.NoError(t, gerr)
			case <-time.After(10 * time.Second):
				t.Fatal("callback Rebase deadlocked against independent Rebase")
			}
			require.ErrorIs(t, cbRebaseErr, chunks.ErrGCGenerationExpired)

			select {
			case rerr := <-indepRebaseDone:
				require.NoError(t, rerr)
			case <-time.After(10 * time.Second):
				t.Fatal("independent Rebase deadlocked after callback exited")
			}
			st.mu.RLock()
			require.Nil(t, st.pendingJournalRetire)
			st.mu.RUnlock()

			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("callback_overwrite_and_conjoin_return_retryable_without_deadlocking_table_close", func(t *testing.T) {
			t.Run("overwrite_store_manifest", func(t *testing.T) {
				nomsDir := makeInitializedLocalDir(t)
				q := NewUnlimitedMemQuotaProvider()
				st, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), nomsDir, defaultMemTableSize, 64, q, false)
				require.NoError(t, err)

				cA := chunks.NewChunk([]byte("cb-overwrite-A"))
				cB := chunks.NewChunk([]byte("cb-overwrite-B"))
				require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
				require.NoError(t, st.Put(ctx, cB, noopGetAddrs))
				ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
				require.NoError(t, err)
				require.True(t, ok)

				// Spill a novel table into st.tables.novel.
				cNovel := chunks.NewChunk([]byte("cb-overwrite-novel"))
				require.NoError(t, st.Put(ctx, cNovel, noopGetAddrs))
				st.mu.Lock()
				ts, _, err := st.tables.append(ctx, st.fatalBehavior, st.memtable, st.refCheck, nil, st.hasCache, st.stats)
				require.NoError(t, err)
				st.tables = ts
				st.memtable = nil
				specsMap := make(map[hash.Hash]uint32, len(st.upstream.specs))
				for _, s := range st.upstream.specs {
					specsMap[s.name] = s.chunkCount
				}
				st.mu.Unlock()

				var cbOvrErr error
				done := make(chan error, 1)
				go func() {
					done <- st.GetMany(ctx, hash.NewHashSet(cA.Hash()), func(cbCtx context.Context, _ *chunks.Chunk) {
						cbOvrErr = OverwriteStoreManifest(cbCtx, st, cB.Hash(), specsMap, nil)
					})
				}()
				select {
				case gerr := <-done:
					require.NoError(t, gerr)
				case <-time.After(10 * time.Second):
					t.Fatal("OverwriteStoreManifest inside GetMany callback deadlocked closing callback tableSet")
				}
				require.ErrorIs(t, cbOvrErr, chunks.ErrGCGenerationExpired)

				// After callback exits, OverwriteStoreManifest succeeds cleanly.
				require.NoError(t, OverwriteStoreManifest(ctx, st, cB.Hash(), specsMap, nil))
				require.NoError(t, st.Rebase(ctx))
				root, err := st.Root(ctx)
				require.NoError(t, err)
				require.Equal(t, cB.Hash(), root)

				require.NoError(t, st.Close())
				require.Equal(t, uint64(0), q.Usage())
			})

			t.Run("conjoin_table_files", func(t *testing.T) {
				nomsDir := makeInitializedLocalDir(t)
				q := NewUnlimitedMemQuotaProvider()
				st, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), nomsDir, defaultMemTableSize, 64, q, false)
				require.NoError(t, err)

				c1 := chunks.NewChunk([]byte("cb-conjoin-1"))
				c2 := chunks.NewChunk([]byte("cb-conjoin-2"))
				require.NoError(t, st.Put(ctx, c1, noopGetAddrs))
				ok, err := st.Commit(ctx, c1.Hash(), hash.Hash{})
				require.NoError(t, err)
				require.True(t, ok)
				require.NoError(t, st.Put(ctx, c2, noopGetAddrs))
				ok, err = st.Commit(ctx, c2.Hash(), c1.Hash())
				require.NoError(t, err)
				require.True(t, ok)

				var cbConjoinErr error
				done := make(chan error, 1)
				go func() {
					done <- st.GetMany(ctx, hash.NewHashSet(c1.Hash()), func(cbCtx context.Context, _ *chunks.Chunk) {
						_, cbConjoinErr = st.ConjoinTableFiles(cbCtx, nil)
					})
				}()
				select {
				case gerr := <-done:
					require.NoError(t, gerr)
				case <-time.After(10 * time.Second):
					t.Fatal("ConjoinTableFiles inside GetMany callback deadlocked closing callback tableSet")
				}
				require.ErrorIs(t, cbConjoinErr, chunks.ErrGCGenerationExpired)

				// After callback exits, ConjoinTableFiles succeeds cleanly.
				conjoinedHash, err := st.ConjoinTableFiles(ctx, nil)
				require.NoError(t, err)
				require.False(t, conjoinedHash.IsEmpty())

				require.NoError(t, st.Close())
				require.Equal(t, uint64(0), q.Usage())
			})
		})

		t.Run("callback_update_manifest_and_appendix_return_retryable_while_independent_update_holds_swapmu", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)

			cA := chunks.NewChunk([]byte("cb-updm-swapmu-A"))
			require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
			ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			compBytes, compAddr, err := buildTable([][]byte{cA.Data()})
			require.NoError(t, err)
			pComp, err := st.WriteTableFile(ctx, compAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(compBytes)), uint64(len(compBytes)), nil
			})
			require.NoError(t, err)
			defer pComp.Close()

			cExtra := chunks.NewChunk([]byte("cb-updm-swapmu-extra"))
			extraBytes, extraAddr, err := buildTable([][]byte{cExtra.Data()})
			require.NoError(t, err)
			pExtra, err := st.WriteTableFile(ctx, extraAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(extraBytes)), uint64(len(extraBytes)), nil
			})
			require.NoError(t, err)
			defer pExtra.Close()

			// Fail post-publication rebase in journal-removing swapTables so old
			// journal tableSet stays installed with pendingJournalRetire armed.
			errRebase := errors.New("injected rebase failure for UpdateManifest swapMu test")
			st.mu.Lock()
			st._testRebaseHook = func([]tableSpec) error { return errRebase }
			st.mu.Unlock()
			require.ErrorIs(t, st.swapTables(ctx, []tableSpec{{name: compAddr, chunkCount: 1}}, chunks.GCMode_Full, nil), errRebase)
			st.mu.Lock()
			st._testRebaseHook = nil
			st.mu.Unlock()

			inCallback := make(chan struct{})
			proceedUpdates := make(chan struct{})
			var cbUpdErr, cbAppErr error
			getDone := make(chan error, 1)
			go func() {
				getDone <- st.GetMany(ctx, hash.NewHashSet(cA.Hash()), func(cbCtx context.Context, _ *chunks.Chunk) {
					close(inCallback)
					<-proceedUpdates
					_, cbUpdErr = st.UpdateManifest(cbCtx, map[hash.Hash]uint32{extraAddr: 1})
					_, cbAppErr = st.UpdateManifestWithAppendix(cbCtx, map[hash.Hash]uint32{extraAddr: 1}, ManifestAppendixOption_Append)
				})
			}()

			<-inCallback
			// Independent UpdateManifest acquires swapMu and blocks in pre-open
			// reconciliation draining the active journal callback.
			indepDone := make(chan error, 1)
			go func() {
				_, uerr := st.UpdateManifest(ctx, map[hash.Hash]uint32{extraAddr: 1})
				indepDone <- uerr
			}()
			deadline := time.Now().Add(5 * time.Second)
			for time.Now().Before(deadline) {
				st.mu.RLock()
				draining := st.gcInstallPending
				st.mu.RUnlock()
				if draining {
					break
				}
				time.Sleep(5 * time.Millisecond)
			}
			st.mu.RLock()
			require.True(t, st.gcInstallPending, "independent UpdateManifest must be holding swapMu while draining readers")
			st.mu.RUnlock()

			close(proceedUpdates)
			select {
			case gerr := <-getDone:
				require.NoError(t, gerr)
			case <-time.After(10 * time.Second):
				t.Fatal("callback UpdateManifest/UpdateManifestWithAppendix deadlocked on swapMu")
			}
			require.ErrorIs(t, cbUpdErr, chunks.ErrGCGenerationExpired)
			require.ErrorIs(t, cbAppErr, chunks.ErrGCGenerationExpired)

			select {
			case uerr := <-indepDone:
				require.NoError(t, uerr)
			case <-time.After(10 * time.Second):
				t.Fatal("independent UpdateManifest deadlocked after callback exited")
			}
			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("callback_begin_gc_returns_retryable_on_single_and_generational_store", func(t *testing.T) {
			t.Run("single_store", func(t *testing.T) {
				nomsDir := makeInitializedLocalDir(t)
				q := NewUnlimitedMemQuotaProvider()
				st, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), nomsDir, defaultMemTableSize, 64, q, false)
				require.NoError(t, err)

				cA := chunks.NewChunk([]byte("cb-begingc-single-A"))
				require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
				ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
				require.NoError(t, err)
				require.True(t, ok)

				var cbBeginErr error
				done := make(chan error, 1)
				go func() {
					done <- st.GetMany(ctx, hash.NewHashSet(cA.Hash()), func(cbCtx context.Context, _ *chunks.Chunk) {
						cbBeginErr = st.BeginGC(cbCtx, func(hash.Hash) bool { return false }, chunks.GCMode_Full)
					})
				}()
				select {
				case gerr := <-done:
					require.NoError(t, gerr)
				case <-time.After(10 * time.Second):
					t.Fatal("BeginGC inside GetMany callback deadlocked waiting on its own read registration")
				}
				require.ErrorIs(t, cbBeginErr, chunks.ErrGCGenerationExpired)

				st.mu.RLock()
				require.False(t, st.gcInstallPending)
				require.False(t, st.gcInProgress)
				st.mu.RUnlock()

				require.NoError(t, st.BeginGC(ctx, func(hash.Hash) bool { return false }, chunks.GCMode_Full))
				st.EndGC(chunks.GCMode_Full)
				require.NoError(t, st.Close())
				require.Equal(t, uint64(0), q.Usage())
			})

			t.Run("generational_store", func(t *testing.T) {
				newDir := makeInitializedLocalDir(t)
				oldDir := makeInitializedLocalDir(t)
				qNew := NewUnlimitedMemQuotaProvider()
				qOld := NewUnlimitedMemQuotaProvider()

				newGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), newDir, defaultMemTableSize, 64, qNew, false)
				require.NoError(t, err)
				oldGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), oldDir, defaultMemTableSize, 64, qOld, false)
				require.NoError(t, err)
				gcs := NewGenerationalCS(oldGen, newGen, nil)

				cOld := chunks.NewChunk([]byte("cb-begingc-gen-old"))
				require.NoError(t, oldGen.Put(ctx, cOld, noopGetAddrs))
				ok, err := oldGen.Commit(ctx, cOld.Hash(), hash.Hash{})
				require.NoError(t, err)
				require.True(t, ok)

				cNew := chunks.NewChunk([]byte("cb-begingc-gen-new"))
				require.NoError(t, gcs.Put(ctx, cNew, noopGetAddrs))
				ok, err = gcs.Commit(ctx, cNew.Hash(), hash.Hash{})
				require.NoError(t, err)
				require.True(t, ok)

				// From oldGen callback: gcs.BeginGC(Full) must fail BEFORE installing newGen keeper.
				var cbOldErr error
				done := make(chan error, 1)
				go func() {
					done <- gcs.GetMany(ctx, hash.NewHashSet(cOld.Hash()), func(cbCtx context.Context, _ *chunks.Chunk) {
						cbOldErr = gcs.BeginGC(cbCtx, func(hash.Hash) bool { return false }, chunks.GCMode_Full)
					})
				}()
				select {
				case gerr := <-done:
					require.NoError(t, gerr)
				case <-time.After(10 * time.Second):
					t.Fatal("gcs.BeginGC(Full) inside oldGen callback deadlocked")
				}
				require.ErrorIs(t, cbOldErr, chunks.ErrGCGenerationExpired)
				newGen.mu.RLock()
				require.False(t, newGen.gcInProgress, "newGen keeper must not be left installed")
				newGen.mu.RUnlock()
				oldGen.mu.RLock()
				require.False(t, oldGen.gcInProgress)
				oldGen.mu.RUnlock()

				// From newGen callback: gcs.BeginGC(Default) must also return ErrGCGenerationExpired.
				var cbNewErr error
				done = make(chan error, 1)
				go func() {
					done <- gcs.GetMany(ctx, hash.NewHashSet(cNew.Hash()), func(cbCtx context.Context, _ *chunks.Chunk) {
						cbNewErr = gcs.BeginGC(cbCtx, func(hash.Hash) bool { return false }, chunks.GCMode_Default)
					})
				}()
				select {
				case gerr := <-done:
					require.NoError(t, gerr)
				case <-time.After(10 * time.Second):
					t.Fatal("gcs.BeginGC(Default) inside newGen callback deadlocked")
				}
				require.ErrorIs(t, cbNewErr, chunks.ErrGCGenerationExpired)

				require.NoError(t, gcs.Close())
				require.Equal(t, uint64(0), qNew.Usage())
				require.Equal(t, uint64(0), qOld.Usage())
			})
		})

		t.Run("default_gc_oldgen_callback_newgen_read_and_put_return_retryable_while_promotion_runs", func(t *testing.T) {
			newDir := makeInitializedLocalDir(t)
			oldDir := makeInitializedLocalDir(t)
			qNew := NewUnlimitedMemQuotaProvider()
			qOld := NewUnlimitedMemQuotaProvider()

			newGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), newDir, defaultMemTableSize, 64, qNew, false)
			require.NoError(t, err)
			oldGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), oldDir, defaultMemTableSize, 64, qOld, false)
			require.NoError(t, err)
			gcs := NewGenerationalCS(oldGen, newGen, nil)

			cOld := chunks.NewChunk([]byte("def-gc-promo-old"))
			require.NoError(t, oldGen.Put(ctx, cOld, noopGetAddrs))
			ok, err := oldGen.Commit(ctx, cOld.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			cNew := chunks.NewChunk([]byte("def-gc-promo-new"))
			require.NoError(t, gcs.Put(ctx, cNew, noopGetAddrs))
			ok, err = gcs.Commit(ctx, cNew.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			cWrite := chunks.NewChunk([]byte("def-gc-promo-write"))
			cIndep := chunks.NewChunk([]byte("def-gc-promo-indep"))
			keeper := func(h hash.Hash) bool {
				return h == cNew.Hash() || h == cWrite.Hash() || h == cIndep.Hash()
			}
			require.NoError(t, gcs.BeginGC(ctx, keeper, chunks.GCMode_Default))

			// Prepare a promotion table to add to oldGen before EndGC (mirroring
			// ValueStore default-mode GC's AddChunksToStore).
			promoBytes, promoAddr, err := buildTable([][]byte{cNew.Data()})
			require.NoError(t, err)
			pPromo, err := oldGen.WriteTableFile(ctx, promoAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
				return io.NopCloser(bytes.NewReader(promoBytes)), uint64(len(promoBytes)), nil
			})
			require.NoError(t, err)
			defer pPromo.Close()

			inCallback := make(chan struct{})
			proceedCb := make(chan struct{})
			var cbGetErr, cbPutErr error
			getDone := make(chan error, 1)
			go func() {
				getDone <- gcs.GetMany(ctx, hash.NewHashSet(cOld.Hash()), func(cbCtx context.Context, _ *chunks.Chunk) {
					close(inCallback)
					<-proceedCb
					_, cbGetErr = gcs.Get(cbCtx, cNew.Hash())
					cbPutErr = gcs.Put(cbCtx, cWrite, noopGetAddrs)
				})
			}()
			<-inCallback

			// Independent writer must STILL wait for EndGC and succeed.
			indepPutDone := make(chan error, 1)
			go func() {
				indepPutDone <- gcs.Put(ctx, cIndep, noopGetAddrs)
			}()

			// Collector promotes into oldGen (waiting for oldGen callback's tableSet
			// close in finishDeferredCloses) BEFORE calling EndGC(Default).
			promoAndEndDone := make(chan error, 1)
			go func() {
				perr := oldGen.AddTableFilesToManifest(ctx, map[string]int{promoAddr.String(): 1}, noopGetAddrs)
				gcs.EndGC(chunks.GCMode_Default)
				promoAndEndDone <- perr
			}()
			select {
			case perr := <-promoAndEndDone:
				t.Fatalf("oldGen promotion finished early (%v) while oldGen callback held tableSet", perr)
			case <-time.After(30 * time.Millisecond):
			}
			select {
			case ierr := <-indepPutDone:
				t.Fatalf("independent Put returned early (%v) instead of waiting for EndGC", ierr)
			default:
			}

			close(proceedCb)
			select {
			case gerr := <-getDone:
				require.NoError(t, gerr)
			case <-time.After(10 * time.Second):
				t.Fatal("oldGen callback newGen Get/Put deadlocked against default-mode promotion")
			}
			require.ErrorIs(t, cbGetErr, chunks.ErrGCGenerationExpired)
			require.ErrorIs(t, cbPutErr, chunks.ErrGCGenerationExpired)

			select {
			case perr := <-promoAndEndDone:
				require.NoError(t, perr)
			case <-time.After(10 * time.Second):
				t.Fatal("default-mode promotion + EndGC deadlocked after callback exited")
			}
			select {
			case ierr := <-indepPutDone:
				require.NoError(t, ierr)
			case <-time.After(10 * time.Second):
				t.Fatal("independent writer did not complete after EndGC")
			}

			require.NoError(t, gcs.Close())
			require.Equal(t, uint64(0), qNew.Usage())
			require.Equal(t, uint64(0), qOld.Usage())
		})

		t.Run("paired_generation_callbacks_calling_cross_generation_conjoin_return_retryable", func(t *testing.T) {
			newDir := makeInitializedLocalDir(t)
			oldDir := makeInitializedLocalDir(t)
			qNew := NewUnlimitedMemQuotaProvider()
			qOld := NewUnlimitedMemQuotaProvider()

			newGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), newDir, defaultMemTableSize, 64, qNew, false)
			require.NoError(t, err)
			oldGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), oldDir, defaultMemTableSize, 64, qOld, false)
			require.NoError(t, err)
			gcs := NewGenerationalCS(oldGen, newGen, nil)

			// Seed 2 tables in oldGen and 2 tables in newGen (no GC in progress).
			cO1 := chunks.NewChunk([]byte("cross-conjoin-old-1"))
			cO2 := chunks.NewChunk([]byte("cross-conjoin-old-2"))
			require.NoError(t, oldGen.Put(ctx, cO1, noopGetAddrs))
			ok, err := oldGen.Commit(ctx, cO1.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)
			require.NoError(t, oldGen.Put(ctx, cO2, noopGetAddrs))
			ok, err = oldGen.Commit(ctx, cO2.Hash(), cO1.Hash())
			require.NoError(t, err)
			require.True(t, ok)

			cN1 := chunks.NewChunk([]byte("cross-conjoin-new-1"))
			cN2 := chunks.NewChunk([]byte("cross-conjoin-new-2"))
			require.NoError(t, gcs.Put(ctx, cN1, noopGetAddrs))
			ok, err = gcs.Commit(ctx, cN1.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)
			require.NoError(t, gcs.Put(ctx, cN2, noopGetAddrs))
			ok, err = gcs.Commit(ctx, cN2.Hash(), cN1.Hash())
			require.NoError(t, err)
			require.True(t, ok)

			bothIn := make(chan struct{}, 2)
			release := make(chan struct{})
			var newCbErr, oldCbErr error
			newDone := make(chan error, 1)
			oldDone := make(chan error, 1)

			go func() {
				newDone <- gcs.GetMany(ctx, hash.NewHashSet(cN1.Hash()), func(cbCtx context.Context, _ *chunks.Chunk) {
					bothIn <- struct{}{}
					<-release
					_, newCbErr = oldGen.ConjoinTableFiles(cbCtx, nil)
				})
			}()
			go func() {
				oldDone <- gcs.GetMany(ctx, hash.NewHashSet(cO1.Hash()), func(cbCtx context.Context, _ *chunks.Chunk) {
					bothIn <- struct{}{}
					<-release
					_, oldCbErr = newGen.ConjoinTableFiles(cbCtx, nil)
				})
			}()

			<-bothIn
			<-bothIn
			close(release)

			select {
			case gerr := <-newDone:
				require.NoError(t, gerr)
			case <-time.After(10 * time.Second):
				t.Fatal("newGen callback calling oldGen.ConjoinTableFiles deadlocked")
			}
			select {
			case gerr := <-oldDone:
				require.NoError(t, gerr)
			case <-time.After(10 * time.Second):
				t.Fatal("oldGen callback calling newGen.ConjoinTableFiles deadlocked")
			}
			require.ErrorIs(t, newCbErr, chunks.ErrGCGenerationExpired)
			require.ErrorIs(t, oldCbErr, chunks.ErrGCGenerationExpired)

			// After callbacks exit, explicit conjoins on both generations succeed.
			hOld, err := oldGen.ConjoinTableFiles(ctx, nil)
			require.NoError(t, err)
			require.False(t, hOld.IsEmpty())
			hNew, err := newGen.ConjoinTableFiles(ctx, nil)
			require.NoError(t, err)
			require.False(t, hNew.IsEmpty())

			require.NoError(t, gcs.Close())
			require.Equal(t, uint64(0), qNew.Usage())
			require.Equal(t, uint64(0), qOld.Usage())
		})

		t.Run("incremental_gc_save_hashes_uses_owning_ctx_for_async_rotate_finalizer", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), nomsDir, defaultMemTableSize, 64, q, false)
			require.NoError(t, err)

			// Commit 24 distinct table-backed leaf chunks so SaveHashes reads them
			// through getManyCompressed's errgroup and rotates multiple incremental
			// GC files asynchronously via rotatingGCCopier.rotate.
			const numLeaves = 24
			leafHashes := make(hash.HashSet, numLeaves)
			var lastRoot hash.Hash
			for i := 0; i < numLeaves; i++ {
				c := chunks.NewChunk([]byte(fmt.Sprintf("inc-gc-rotate-leaf-%03d-%s", i, strings.Repeat("x", 128))))
				require.NoError(t, st.Put(ctx, c, noopGetAddrs))
				leafHashes.Insert(c.Hash())
				lastRoot = c.Hash()
			}
			ok, err := st.Commit(ctx, lastRoot, hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			noopGCAddrs := func(chunks.Chunk, func(hash.Hash) error) error { return nil }
			noopFilter := func(_ context.Context, hs hash.HashSet) (hash.HashSet, error) { return hs, nil }

			ms, err := st.MarkAndSweepChunks(ctx, noopGCAddrs, noopFilter, st, chunks.GCConfig{
				Mode:                chunks.GCMode_Full,
				IncrementalFileSize: 1, // force async rotation on every leaf chunk
			}, true)
			require.NoError(t, err)

			// Run SaveHashes across several waves so async rotate goroutines outlive
			// individual getManyCompressed errgroups and call addTableFilesToManifest
			// using the owning SaveHashes context (NOT the cancelled errgroup ctx).
			var wave hash.HashSet
			for h := range leafHashes {
				if wave == nil {
					wave = make(hash.HashSet, 4)
				}
				wave.Insert(h)
				if len(wave) == 4 {
					require.NoError(t, ms.SaveHashes(ctx, wave))
					wave = nil
				}
			}
			if len(wave) > 0 {
				require.NoError(t, ms.SaveHashes(ctx, wave))
			}

			fin, err := ms.Finalize(ctx)
			require.NoError(t, err)
			require.NoError(t, fin.Close())
			require.NoError(t, ms.Close(ctx))

			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("journal_get_many_decompression_errors_across_all_16_workers_do_not_deadlock", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)

			// Seed initial commit so journal writer is initialized and referenced.
			cInit := chunks.NewChunk([]byte("journal-corrupt-snappy-init"))
			require.NoError(t, st.Put(ctx, cInit, noopGetAddrs))
			ok, err := st.Commit(ctx, cInit.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			// Write 20 (> ioParallelism = 16) journal records with valid record CRC
			// and valid chunk-trailer CRC, but invalid snappy payload so every worker
			// in GetMany simultaneously hits cc.ToChunk() error!
			cj := st.chunkJournal()
			const corruptCount = 20
			reqSet := make(hash.HashSet, corruptCount)
			for i := 0; i < corruptCount; i++ {
				h := hash.Of([]byte(fmt.Sprintf("journal-corrupt-snappy-key-%02d", i)))
				// 0xff bytes form an unterminated snappy varint -> snappy.Decode always fails.
				badBody := []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, byte(i)}
				full := make([]byte, len(badBody)+checksumSize)
				copy(full, badBody)
				binary.BigEndian.PutUint32(full[len(badBody):], crc(badBody))
				cc, cerr := NewCompressedChunk(h, full)
				require.NoError(t, cerr)
				require.NoError(t, cj.wr.writeCompressedChunk(ctx, dherrors.FatalBehaviorError, cc))
				reqSet.Insert(h)
			}
			require.NoError(t, cj.wr.flushAndSync(ctx, dherrors.FatalBehaviorError))

			// First drive journalChunkSource.getMany with SetLimit(1) on a single
			// corrupt record so the sole worker slot deterministically proves the
			// decode error returns from the existing worker rather than deadlocking
			// via nested eg.Go, then also exercise 16 workers across all 20 records.
			st.mu.Lock()
			jSrc := st.tables.upstream[journalAddr]
			st.mu.Unlock()
			var singleHash hash.Hash
			for h := range reqSet {
				singleHash = h
				break
			}
			var limitOneEG errgroup.Group
			limitOneEG.SetLimit(1)
			singleReqs := toGetRecords(hash.NewHashSet(singleHash))
			singleDone := make(chan error, 1)
			go func() {
				_, _, jerr := jSrc.getMany(ctx, &limitOneEG, singleReqs, func(context.Context, *chunks.Chunk) {}, nil, st.stats)
				singleDone <- errors.Join(jerr, limitOneEG.Wait())
			}()
			select {
			case serr := <-singleDone:
				require.ErrorIs(t, serr, snappy.ErrCorrupt, "SetLimit(1) errgroup must return snappy.ErrCorrupt without nested eg.Go deadlock")
			case <-time.After(10 * time.Second):
				t.Fatal("journalChunkSource.getMany deadlocked SetLimit(1) errgroup on ToChunk error")
			}

			var nonCancelEG errgroup.Group
			nonCancelEG.SetLimit(16)
			reqs := toGetRecords(reqSet)
			directDone := make(chan error, 1)
			go func() {
				_, _, jerr := jSrc.getMany(ctx, &nonCancelEG, reqs, func(context.Context, *chunks.Chunk) {}, nil, st.stats)
				directDone <- errors.Join(jerr, nonCancelEG.Wait())
			}()
			select {
			case derr := <-directDone:
				require.ErrorIs(t, derr, snappy.ErrCorrupt, "non-cancelling 16-worker errgroup must return snappy.ErrCorrupt without deadlocking")
			case <-time.After(10 * time.Second):
				t.Fatal("journalChunkSource.getMany deadlocked non-cancelling 16-worker errgroup on simultaneous ToChunk errors")
			}

			// Also verify end-to-end st.GetMany returns snappy.ErrCorrupt cleanly.
			getDone := make(chan error, 1)
			go func() {
				getDone <- st.GetMany(ctx, reqSet, func(context.Context, *chunks.Chunk) {})
			}()
			select {
			case gerr := <-getDone:
				require.ErrorIs(t, gerr, snappy.ErrCorrupt, "GetMany must return snappy.ErrCorrupt instead of deadlocking errgroup")
			case <-time.After(10 * time.Second):
				t.Fatal("st.GetMany deadlocked bounded errgroup on simultaneous ToChunk errors")
			}

			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage())
		})

		t.Run("paired_generation_callbacks_calling_stale_commit_return_retryable", func(t *testing.T) {
			newDir := makeInitializedLocalDir(t)
			oldDir := makeInitializedLocalDir(t)
			qNew := NewUnlimitedMemQuotaProvider()
			qOld := NewUnlimitedMemQuotaProvider()

			newGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), newDir, defaultMemTableSize, 64, qNew, false)
			require.NoError(t, err)
			oldGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), oldDir, defaultMemTableSize, 64, qOld, false)
			require.NoError(t, err)
			gcs := NewGenerationalCS(oldGen, newGen, nil)

			cO := chunks.NewChunk([]byte("paired-stale-commit-old"))
			require.NoError(t, oldGen.Put(ctx, cO, noopGetAddrs))
			ok, err := oldGen.Commit(ctx, cO.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			cN := chunks.NewChunk([]byte("paired-stale-commit-new"))
			require.NoError(t, gcs.Put(ctx, cN, noopGetAddrs))
			ok, err = gcs.Commit(ctx, cN.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			// First confirm ordinary same-store no-op commit with up-to-date manifest still succeeds.
			var cleanCommitOK bool
			var cleanCommitErr error
			require.NoError(t, oldGen.GetMany(ctx, hash.NewHashSet(cO.Hash()), func(cbCtx context.Context, _ *chunks.Chunk) {
				cleanCommitOK, cleanCommitErr = newGen.Commit(cbCtx, cN.Hash(), cN.Hash())
			}))
			require.NoError(t, cleanCommitErr)
			require.True(t, cleanCommitOK)

			// Append a table to BOTH generations via OverwriteStoreManifest so both
			// handles intentionally keep stale in-memory views with the same roots.
			appendStaleTable := func(st *NomsBlockStore, payload string) {
				cExtra := chunks.NewChunk([]byte(payload))
				tBytes, tAddr, berr := buildTable([][]byte{cExtra.Data()})
				require.NoError(t, berr)
				pT, werr := st.WriteTableFile(ctx, tAddr.String(), 0, 1, nil, func() (io.ReadCloser, uint64, error) {
					return io.NopCloser(bytes.NewReader(tBytes)), uint64(len(tBytes)), nil
				})
				require.NoError(t, werr)
				defer pT.Close()
				st.mu.RLock()
				root := st.upstream.root
				specs := make(map[hash.Hash]uint32, len(st.upstream.specs)+1)
				for _, s := range st.upstream.specs {
					specs[s.name] = s.chunkCount
				}
				specs[tAddr] = 1
				st.mu.RUnlock()
				require.NoError(t, OverwriteStoreManifest(ctx, st, root, specs, nil))
			}
			appendStaleTable(oldGen, "paired-stale-commit-old-extra")
			appendStaleTable(newGen, "paired-stale-commit-new-extra")

			// Part A: Simultaneous no-op Commit(root, root) across generations.
			bothIn := make(chan struct{}, 2)
			release := make(chan struct{})
			var newCbErr, oldCbErr error
			newDone := make(chan error, 1)
			oldDone := make(chan error, 1)
			go func() {
				newDone <- gcs.GetMany(ctx, hash.NewHashSet(cN.Hash()), func(cbCtx context.Context, _ *chunks.Chunk) {
					bothIn <- struct{}{}
					<-release
					_, newCbErr = oldGen.Commit(cbCtx, cO.Hash(), cO.Hash())
				})
			}()
			go func() {
				oldDone <- gcs.GetMany(ctx, hash.NewHashSet(cO.Hash()), func(cbCtx context.Context, _ *chunks.Chunk) {
					bothIn <- struct{}{}
					<-release
					_, oldCbErr = newGen.Commit(cbCtx, cN.Hash(), cN.Hash())
				})
			}()
			<-bothIn
			<-bothIn
			close(release)
			select {
			case gerr := <-newDone:
				require.NoError(t, gerr)
			case <-time.After(10 * time.Second):
				t.Fatal("newGen callback stale no-op Commit on oldGen deadlocked")
			}
			select {
			case gerr := <-oldDone:
				require.NoError(t, gerr)
			case <-time.After(10 * time.Second):
				t.Fatal("oldGen callback stale no-op Commit on newGen deadlocked")
			}
			require.ErrorIs(t, newCbErr, chunks.ErrGCGenerationExpired)
			require.ErrorIs(t, oldCbErr, chunks.ErrGCGenerationExpired)

			// Rebase both generations cleanly, then append fresh stale tables so Part B
			// directly hits handleOptimisticLockFailure's paired guard on both stores.
			require.NoError(t, gcs.Rebase(ctx))
			appendStaleTable(oldGen, "paired-stale-conflict-old-extra")
			appendStaleTable(newGen, "paired-stale-conflict-new-extra")

			// Part B: Simultaneous optimistic-conflict Commit (with a new chunk) across generations.
			cO2 := chunks.NewChunk([]byte("paired-stale-conflict-old2"))
			cN2 := chunks.NewChunk([]byte("paired-stale-conflict-new2"))
			require.NoError(t, oldGen.Put(ctx, cO2, noopGetAddrs))
			require.NoError(t, newGen.Put(ctx, cN2, noopGetAddrs))
			bothIn = make(chan struct{}, 2)
			release = make(chan struct{})
			newCbErr, oldCbErr = nil, nil
			go func() {
				newDone <- gcs.GetMany(ctx, hash.NewHashSet(cN.Hash()), func(cbCtx context.Context, _ *chunks.Chunk) {
					bothIn <- struct{}{}
					<-release
					_, newCbErr = oldGen.Commit(cbCtx, cO2.Hash(), cO.Hash())
				})
			}()
			go func() {
				oldDone <- gcs.GetMany(ctx, hash.NewHashSet(cO.Hash()), func(cbCtx context.Context, _ *chunks.Chunk) {
					bothIn <- struct{}{}
					<-release
					_, oldCbErr = newGen.Commit(cbCtx, cN2.Hash(), cN.Hash())
				})
			}()
			<-bothIn
			<-bothIn
			close(release)
			select {
			case gerr := <-newDone:
				require.NoError(t, gerr)
			case <-time.After(10 * time.Second):
				t.Fatal("newGen callback optimistic-conflict Commit on oldGen deadlocked")
			}
			select {
			case gerr := <-oldDone:
				require.NoError(t, gerr)
			case <-time.After(10 * time.Second):
				t.Fatal("oldGen callback optimistic-conflict Commit on newGen deadlocked")
			}
			require.ErrorIs(t, newCbErr, chunks.ErrGCGenerationExpired)
			require.ErrorIs(t, oldCbErr, chunks.ErrGCGenerationExpired)

			require.NoError(t, gcs.Rebase(ctx))
			require.NoError(t, gcs.Close())
			require.Equal(t, uint64(0), qNew.Usage())
			require.Equal(t, uint64(0), qOld.Usage())
		})

		t.Run("paired_generation_callbacks_calling_cross_get_during_dual_begin_gc_return_retryable", func(t *testing.T) {
			newDir := makeInitializedLocalDir(t)
			oldDir := makeInitializedLocalDir(t)
			qNew := NewUnlimitedMemQuotaProvider()
			qOld := NewUnlimitedMemQuotaProvider()

			newGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), newDir, defaultMemTableSize, 64, qNew, false)
			require.NoError(t, err)
			oldGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), oldDir, defaultMemTableSize, 64, qOld, false)
			require.NoError(t, err)
			gcs := NewGenerationalCS(oldGen, newGen, nil)

			cO := chunks.NewChunk([]byte("dual-begingc-old"))
			require.NoError(t, oldGen.Put(ctx, cO, noopGetAddrs))
			ok, err := oldGen.Commit(ctx, cO.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			cN := chunks.NewChunk([]byte("dual-begingc-new"))
			require.NoError(t, gcs.Put(ctx, cN, noopGetAddrs))
			ok, err = gcs.Commit(ctx, cN.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			bothIn := make(chan struct{}, 2)
			proceed := make(chan struct{})
			bothCrossDone := make(chan struct{}, 2)
			allowExit := make(chan struct{})
			var newCrossErr, oldCrossErr, newSameErr error
			var newSameChunk chunks.Chunk
			newDone := make(chan error, 1)
			oldDone := make(chan error, 1)

			go func() {
				newDone <- gcs.GetMany(ctx, hash.NewHashSet(cN.Hash()), func(cbCtx context.Context, _ *chunks.Chunk) {
					bothIn <- struct{}{}
					<-proceed
					// Same-store nested Get still succeeds across own gcInstallPending.
					newSameChunk, newSameErr = newGen.Get(cbCtx, cN.Hash())
					// Paired-generation Get returns ErrGCGenerationExpired while oldGen installs.
					_, newCrossErr = oldGen.Get(cbCtx, cO.Hash())
					bothCrossDone <- struct{}{}
					<-allowExit
				})
			}()
			go func() {
				oldDone <- gcs.GetMany(ctx, hash.NewHashSet(cO.Hash()), func(cbCtx context.Context, _ *chunks.Chunk) {
					bothIn <- struct{}{}
					<-proceed
					_, oldCrossErr = newGen.Get(cbCtx, cN.Hash())
					bothCrossDone <- struct{}{}
					<-allowExit
				})
			}()
			<-bothIn
			<-bothIn

			beginNewDone := make(chan error, 1)
			beginOldDone := make(chan error, 1)
			go func() {
				beginNewDone <- newGen.BeginGC(ctx, func(hash.Hash) bool { return false }, chunks.GCMode_Full)
			}()
			go func() {
				beginOldDone <- oldGen.BeginGC(ctx, func(hash.Hash) bool { return false }, chunks.GCMode_Full)
			}()
			deadline := time.Now().Add(5 * time.Second)
			for time.Now().Before(deadline) {
				newGen.mu.RLock()
				np := newGen.gcInstallPending
				newGen.mu.RUnlock()
				oldGen.mu.RLock()
				op := oldGen.gcInstallPending
				oldGen.mu.RUnlock()
				if np && op {
					break
				}
				time.Sleep(5 * time.Millisecond)
			}
			newGen.mu.RLock()
			require.True(t, newGen.gcInstallPending)
			newGen.mu.RUnlock()
			oldGen.mu.RLock()
			require.True(t, oldGen.gcInstallPending)
			oldGen.mu.RUnlock()

			close(proceed)
			for i := 0; i < 2; i++ {
				select {
				case <-bothCrossDone:
				case <-time.After(10 * time.Second):
					t.Fatal("paired callback cross-Get deadlocked on gcInstallPending")
				}
			}
			close(allowExit)
			select {
			case gerr := <-newDone:
				require.NoError(t, gerr)
			case <-time.After(10 * time.Second):
				t.Fatal("newGen callback did not finish after cross-Get")
			}
			select {
			case gerr := <-oldDone:
				require.NoError(t, gerr)
			case <-time.After(10 * time.Second):
				t.Fatal("oldGen callback did not finish after cross-Get")
			}
			require.NoError(t, newSameErr)
			require.Equal(t, cN.Data(), newSameChunk.Data())
			require.ErrorIs(t, newCrossErr, chunks.ErrGCGenerationExpired)
			require.ErrorIs(t, oldCrossErr, chunks.ErrGCGenerationExpired)

			require.NoError(t, <-beginNewDone)
			require.NoError(t, <-beginOldDone)
			oldGen.EndGC(chunks.GCMode_Full)
			newGen.EndGC(chunks.GCMode_Full)

			require.NoError(t, gcs.Close())
			require.Equal(t, uint64(0), qNew.Usage())
			require.Equal(t, uint64(0), qOld.Usage())
		})

		t.Run("save_hashes_propagates_get_addrs_error_without_overwriting", func(t *testing.T) {
			for _, incremental := range []bool{false, true} {
				name := "standard"
				if incremental {
					name = "incremental"
				}
				t.Run(name, func(t *testing.T) {
					nomsDir := makeInitializedLocalDir(t)
					q := NewUnlimitedMemQuotaProvider()
					st, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), nomsDir, defaultMemTableSize, 64, q, false)
					require.NoError(t, err)

					cA := chunks.NewChunk([]byte("save-hashes-getaddrs-err-" + name))
					require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
					ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
					require.NoError(t, err)
					require.True(t, ok)

					errTraverse := errors.New("injected getAddrs traversal failure")
					failingGetAddrs := func(chunks.Chunk, func(hash.Hash) error) error {
						return errTraverse
					}
					noopFilter := func(_ context.Context, hs hash.HashSet) (hash.HashSet, error) { return hs, nil }
					incLimit := uint64(chunks.IncrementalGCTablesDisabled)
					if incremental {
						incLimit = 1
					}
					ms, err := st.MarkAndSweepChunks(ctx, failingGetAddrs, noopFilter, st, chunks.GCConfig{
						Mode:                chunks.GCMode_Full,
						IncrementalFileSize: incLimit,
					}, incremental)
					require.NoError(t, err)

					saveErr := ms.SaveHashes(ctx, hash.NewHashSet(cA.Hash()))
					require.ErrorIs(t, saveErr, errTraverse, "SaveHashes must not overwrite getAddrs traversal error")
					require.NoError(t, ms.Close(ctx))
					require.NoError(t, st.Close())
					require.Equal(t, uint64(0), q.Usage())
				})
			}
		})

		t.Run("incremental_gc_cancel_waits_for_surviving_rotation_workers_before_closing_sources", func(t *testing.T) {
			nomsDir := makeInitializedLocalDir(t)
			q := NewUnlimitedMemQuotaProvider()
			st, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), nomsDir, defaultMemTableSize, 64, q, false)
			require.NoError(t, err)

			const numLeaves = 24
			leafHashes := make(hash.HashSet, numLeaves)
			var lastRoot hash.Hash
			for i := 0; i < numLeaves; i++ {
				c := chunks.NewChunk([]byte(fmt.Sprintf("inc-gc-cancel-race-%03d-%s", i, strings.Repeat("y", 128))))
				require.NoError(t, st.Put(ctx, c, noopGetAddrs))
				leafHashes.Insert(c.Hash())
				lastRoot = c.Hash()
			}
			ok, err := st.Commit(ctx, lastRoot, hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			errStopMidWave := errors.New("injected mid-wave traversal failure after async rotations")
			var seen atomic.Int32
			midFailGetAddrs := func(chunks.Chunk, func(hash.Hash) error) error {
				if seen.Add(1) >= 12 {
					return errStopMidWave
				}
				return nil
			}
			noopFilter := func(_ context.Context, hs hash.HashSet) (hash.HashSet, error) { return hs, nil }

			ms, err := st.MarkAndSweepChunks(ctx, midFailGetAddrs, noopFilter, st, chunks.GCConfig{
				Mode:                chunks.GCMode_Full,
				IncrementalFileSize: 1, // trigger concurrent async rotate workers on chunks 1..11
			}, true)
			require.NoError(t, err)

			saveErr := ms.SaveHashes(ctx, leafHashes)
			require.ErrorIs(t, saveErr, errStopMidWave)

			// Immediately close/cancel while rotation workers may still be in flight:
			// cancel must wait for all rotation workers before closing sourceSet and
			// newlyWrittenSources.append must race-safely pin nbs.tables.
			require.NoError(t, ms.Close(ctx))
			require.NoError(t, st.Close())
			require.Equal(t, uint64(0), q.Usage(), "all rotation sources and table protections must be released cleanly")
		})

		t.Run("lazy_journaling_newgen_first_get_from_oldgen_callback_does_not_poison_load", func(t *testing.T) {
			newDir := makeInitializedLocalDir(t)
			oldDir := makeInitializedLocalDir(t)

			// Populate newDir as a journaling store, then close it so we can reopen lazily.
			qSeed := NewUnlimitedMemQuotaProvider()
			seedNew, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), newDir, qSeed, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)
			cNew := chunks.NewChunk([]byte("lazy-newgen-paired-cb-new"))
			require.NoError(t, seedNew.Put(ctx, cNew, noopGetAddrs))
			ok, err := seedNew.Commit(ctx, cNew.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)
			require.NoError(t, seedNew.Close())
			require.Equal(t, uint64(0), qSeed.Usage())

			// Reopen newGen lazily (unopened!) and pair with populated oldGen.
			qNew := NewUnlimitedMemQuotaProvider()
			qOld := NewUnlimitedMemQuotaProvider()
			newGen, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), newDir, qNew, false, JournalParserLoggingWarningsCb)
			require.NoError(t, err)
			oldGen, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), oldDir, defaultMemTableSize, 64, qOld, false)
			require.NoError(t, err)
			cOld := chunks.NewChunk([]byte("lazy-newgen-paired-cb-old"))
			require.NoError(t, oldGen.Put(ctx, cOld, noopGetAddrs))
			ok, err = oldGen.Commit(ctx, cOld.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			gcs := NewGenerationalCS(oldGen, newGen, nil)

			// First access to unopened lazy newGen occurs from an oldGen callback
			// passing cbCtx: lazy open MUST succeed without poisoning loadErr!
			var cbChunk chunks.Chunk
			var cbErr error
			require.NoError(t, oldGen.GetMany(ctx, hash.NewHashSet(cOld.Hash()), func(cbCtx context.Context, _ *chunks.Chunk) {
				cbChunk, cbErr = newGen.Get(cbCtx, cNew.Hash())
			}))
			require.NoError(t, cbErr)
			require.Equal(t, cNew.Data(), cbChunk.Data())

			// Subsequent independent Get on newGen MUST also succeed.
			indepChunk, err := newGen.Get(ctx, cNew.Hash())
			require.NoError(t, err)
			require.Equal(t, cNew.Data(), indepChunk.Data())

			require.NoError(t, gcs.Close())
			require.Equal(t, uint64(0), qNew.Usage())
			require.Equal(t, uint64(0), qOld.Usage())
		})

		t.Run("finalize_retains_incremental_leaf_sources_for_prune_protection_and_has_many", func(t *testing.T) {
			t.Run("swap_after_sweeper_close_and_same_handle_prune", func(t *testing.T) {
				nomsDir := makeInitializedLocalDir(t)
				q := NewUnlimitedMemQuotaProvider()
				st, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), nomsDir, defaultMemTableSize, 64, q, false)
				require.NoError(t, err)

				const numLeaves = 8
				leafHashes := make(hash.HashSet, numLeaves)
				var lastRoot hash.Hash
				for i := 0; i < numLeaves; i++ {
					c := chunks.NewChunk([]byte(fmt.Sprintf("fin-inc-prune-leaf-%02d-%s", i, strings.Repeat("z", 128))))
					require.NoError(t, st.Put(ctx, c, noopGetAddrs))
					leafHashes.Insert(c.Hash())
					lastRoot = c.Hash()
				}
				ok, err := st.Commit(ctx, lastRoot, hash.Hash{})
				require.NoError(t, err)
				require.True(t, ok)

				noopGCAddrs := func(chunks.Chunk, func(hash.Hash) error) error { return nil }
				noopFilter := func(_ context.Context, hs hash.HashSet) (hash.HashSet, error) { return hs, nil }

				ms, err := st.MarkAndSweepChunks(ctx, noopGCAddrs, noopFilter, st, chunks.GCConfig{
					Mode:                chunks.GCMode_Full,
					IncrementalFileSize: 1, // write leaves to incremental tables
				}, false /* incrementalUpdateManifest=false: unpublished until swap! */)
				require.NoError(t, err)
				require.NoError(t, ms.SaveHashes(ctx, leafHashes))

				fin, err := ms.Finalize(ctx)
				require.NoError(t, err)
				// Close sweeper BEFORE swap (matching ValueStore.gc): finalizer MUST
				// still retain cloned sources/protections for all incremental leaf tables!
				require.NoError(t, ms.Close(ctx))

				// Same-handle PruneTableFiles before SwapChunksInStore MUST NOT unlink
				// the unpublished incremental leaf tables!
				require.NoError(t, st.PruneTableFiles(ctx))
				require.NoError(t, fin.SwapChunksInStore(ctx))
				require.NoError(t, fin.Close())

				// All leaves must be readable after swap AND after closing & reopening
				// from disk (proving the incremental table files were NOT unlinked).
				for h := range leafHashes {
					has, herr := st.Has(ctx, h)
					require.NoError(t, herr)
					require.True(t, has)
				}
				require.NoError(t, st.Close())
				require.Equal(t, uint64(0), q.Usage())

				qReopen := NewUnlimitedMemQuotaProvider()
				reopened, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), nomsDir, defaultMemTableSize, 64, qReopen, false)
				require.NoError(t, err)
				for h := range leafHashes {
					got, gerr := reopened.Get(ctx, h)
					require.NoError(t, gerr)
					require.False(t, got.IsEmpty(), "reopened store must still read leaf %s from surviving incremental table", h)
				}
				require.NoError(t, reopened.Close())
				require.Equal(t, uint64(0), qReopen.Usage())
			})

			t.Run("add_chunks_to_store_has_many_includes_incremental_leaves", func(t *testing.T) {
				srcDir := makeInitializedLocalDir(t)
				dstDir := makeInitializedLocalDir(t)
				qSrc := NewUnlimitedMemQuotaProvider()
				qDst := NewUnlimitedMemQuotaProvider()
				src, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), srcDir, defaultMemTableSize, 64, qSrc, false)
				require.NoError(t, err)
				dst, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), dstDir, defaultMemTableSize, 64, qDst, false)
				require.NoError(t, err)

				const numLeaves = 6
				leafHashes := make(hash.HashSet, numLeaves)
				var lastRoot hash.Hash
				for i := 0; i < numLeaves; i++ {
					c := chunks.NewChunk([]byte(fmt.Sprintf("fin-inc-hasmany-leaf-%02d-%s", i, strings.Repeat("w", 128))))
					require.NoError(t, src.Put(ctx, c, noopGetAddrs))
					leafHashes.Insert(c.Hash())
					lastRoot = c.Hash()
				}
				ok, err := src.Commit(ctx, lastRoot, hash.Hash{})
				require.NoError(t, err)
				require.True(t, ok)

				noopGCAddrs := func(chunks.Chunk, func(hash.Hash) error) error { return nil }
				noopFilter := func(_ context.Context, hs hash.HashSet) (hash.HashSet, error) { return hs, nil }

				ms, err := src.MarkAndSweepChunks(ctx, noopGCAddrs, noopFilter, dst, chunks.GCConfig{
					Mode:                chunks.GCMode_Default,
					IncrementalFileSize: 1,
				}, false)
				require.NoError(t, err)
				require.NoError(t, ms.SaveHashes(ctx, leafHashes))

				fin, err := ms.Finalize(ctx)
				require.NoError(t, err)
				require.NoError(t, ms.Close(ctx))

				hasManyFn, err := fin.AddChunksToStore(ctx)
				require.NoError(t, err)
				absent, err := hasManyFn(ctx, leafHashes)
				require.NoError(t, err)
				require.Empty(t, absent, "AddChunksToStore HasMany filter must report all incremental leaf chunks present")

				require.NoError(t, fin.Close())
				require.NoError(t, src.Close())
				require.NoError(t, dst.Close())
				require.Equal(t, uint64(0), qSrc.Usage())
				require.Equal(t, uint64(0), qDst.Usage())
			})
		})
	})
}

func TestJournalRebaseRegressions(t *testing.T) {
	ctx := context.Background()

	t.Run("failed_bootstrap_after_replay_preserves_committed_journal", func(t *testing.T) {
		nomsDir := makeInitializedLocalDir(t)
		q := NewUnlimitedMemQuotaProvider()
		st, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, nil)
		require.NoError(t, err)

		var lastRoot hash.Hash
		committed := make([]chunks.Chunk, 0, 4)
		for i := 0; i < 4; i++ {
			c := chunks.NewChunk([]byte(fmt.Sprintf("reopen-preserve-%d", i)))
			require.NoError(t, st.Put(ctx, c, noopGetAddrs))
			committed = append(committed, c)
			lastRoot = c.Hash()
		}
		ok, err := st.Commit(ctx, lastRoot, hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)
		require.NoError(t, st.Close())

		journalPath := filepath.Join(nomsDir, chunkJournalName)
		beforeInfo, err := os.Stat(journalPath)
		require.NoError(t, err)
		require.Greater(t, beforeInfo.Size(), int64(0))

		// (a) Real post-replay failure: append an uncommitted chunk record, open
		// the journal file read-only so bootstrapJournalWithPresence replays all
		// committed records then fails on Truncate/Sync, and run abortBootstrap.
		wrTail, exists, err := openJournalWriter(ctx, journalPath)
		require.NoError(t, err)
		require.True(t, exists)
		_, err = wrTail.bootstrapJournal(ctx, true, nil, nil)
		require.NoError(t, err)
		uncommitted := ChunkToCompressedChunk(chunks.NewChunk([]byte("reopen-uncommitted-tail")))
		require.NoError(t, wrTail.writeCompressedChunk(ctx, dherrors.FatalBehaviorError, uncommitted))
		require.NoError(t, wrTail.flush(ctx, dherrors.FatalBehaviorError))
		require.NoError(t, wrTail.closeDescriptorsOnly())
		withTailInfo, err := os.Stat(journalPath)
		require.NoError(t, err)
		require.Greater(t, withTailInfo.Size(), beforeInfo.Size())

		ftp := newFSTablePersister(nomsDir, q, false).(*fsTablePersister)
		cj := &ChunkJournal{
			persister:        ftp,
			reflogRingBuffer: newReflogRingBuffer(16),
		}

		roFile, err := os.Open(journalPath)
		require.NoError(t, err)
		wrFail := &journalWriter{
			journal: newJournalFile(roFile),
			path:    journalPath,
		}
		_, _, berr := wrFail.bootstrapJournalWithPresence(ctx, true, nil, nil)
		require.Error(t, berr, "expected post-replay Truncate to fail on read-only journal fd")
		require.NoError(t, cj.abortBootstrap(ctx, wrFail, false))

		// (b) Even if a failure occurred before wr.committedOff was updated,
		// abortBootstrap closes descriptors only without truncating disk state.
		wrPartial, exists, err := openJournalWriter(ctx, journalPath)
		require.NoError(t, err)
		require.True(t, exists)
		wrPartial.off = withTailInfo.Size()
		wrPartial.committedOff = 0
		require.NoError(t, cj.abortBootstrap(ctx, wrPartial, false))
		require.NoError(t, ftp.Close())

		afterInfo, err := os.Stat(journalPath)
		require.NoError(t, err)
		require.Equal(t, withTailInfo.Size(), afterInfo.Size(), "failed bootstrap must not truncate existing journal")

		// Also verify clean reopen recovers the committed root and all chunks.
		st2, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, nil)
		require.NoError(t, err)
		gotRoot, err := st2.Root(ctx)
		require.NoError(t, err)
		require.Equal(t, lastRoot, gotRoot)
		for _, c := range committed {
			got, err := st2.Get(ctx, c.Hash())
			require.NoError(t, err)
			require.Equal(t, c.Data(), got.Data())
		}
		require.NoError(t, st2.Close())
		require.Equal(t, uint64(0), q.Usage())
	})

	t.Run("windows_gc_retires_initialized_journal_to_table_files", func(t *testing.T) {
		nomsDir := makeInitializedLocalDir(t)
		q := NewUnlimitedMemQuotaProvider()
		st, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, nil)
		require.NoError(t, err)

		keepers := commitTestChunks(t, st, 8)
		journalPath := filepath.Join(nomsDir, chunkJournalName)
		_, err = os.Stat(journalPath)
		require.NoError(t, err, "journal file should exist before GC")

		// Simulate Windows where prune directory sync returns ErrDirSyncUnsupported.
		setTestSyncManifestDir(t, func(d, reason string) error {
			if d == nomsDir && reason == "prune" {
				return ErrDirSyncUnsupported
			}
			return nil
		})
		defer setTestSyncManifestDir(t, nil)

		// Full GC retires the journal logically and falls back to table files
		// while retaining the unreclaimed orphan journal file on disk.
		runTestGC(t, st, keepers)

		_, err = os.Stat(journalPath)
		require.NoError(t, err, "orphan journal file must not be unlinked when dir sync is unsupported")
		cj := st.chunkJournal()
		require.NotNil(t, cj)
		cj.manifestMu.Lock()
		require.True(t, cj.orphanJournalUnreclaimed)
		require.Nil(t, cj.wr)
		cj.manifestMu.Unlock()

		// Subsequent commits succeed via table files and survive reopen.
		extra := chunks.NewChunk([]byte("post-win-gc-table-chunk"))
		require.NoError(t, st.Put(ctx, extra, noopGetAddrs))
		prevRoot, err := st.Root(ctx)
		require.NoError(t, err)
		ok, err := st.Commit(ctx, extra.Hash(), prevRoot)
		require.NoError(t, err)
		require.True(t, ok)

		setTestSyncManifestDir(t, nil)
		require.NoError(t, st.Close())

		st2, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, nil)
		require.NoError(t, err)
		gotRoot, err := st2.Root(ctx)
		require.NoError(t, err)
		require.Equal(t, extra.Hash(), gotRoot)
		gotExtra, err := st2.Get(ctx, extra.Hash())
		require.NoError(t, err)
		require.Equal(t, extra.Data(), gotExtra.Data())
		for h, c := range keepers {
			got, err := st2.Get(ctx, h)
			require.NoError(t, err)
			require.Equal(t, c.Data(), got.Data())
		}
		require.NoError(t, st2.Close())
		require.Equal(t, uint64(0), q.Usage())
	})

	t.Run("get_record_ranges_excludes_uncommitted_tail", func(t *testing.T) {
		wr := newTestJournalWriter(t, newTestFilePath(t))
		defer func() { _ = wr.Close() }()

		cCommitted := ChunkToCompressedChunk(chunks.NewChunk([]byte("committed-range-chunk")))
		require.NoError(t, wr.writeCompressedChunk(ctx, dherrors.FatalBehaviorError, cCommitted))
		require.NoError(t, wr.commitRootHash(ctx, dherrors.FatalBehaviorError, cCommitted.H))

		cUncommitted := ChunkToCompressedChunk(chunks.NewChunk([]byte("uncommitted-range-chunk")))
		require.NoError(t, wr.writeCompressedChunk(ctx, dherrors.FatalBehaviorError, cUncommitted))

		src := journalChunkSource{journal: wr}
		reqs := toGetRecords(hash.NewHashSet(cCommitted.H, cUncommitted.H))
		ranges, gcb, err := src.getRecordRanges(ctx, dherrors.FatalBehaviorError, reqs, nil)
		require.NoError(t, err)
		require.Equal(t, gcBehavior_Continue, gcb)
		require.Contains(t, ranges, cCommitted.H)
		require.NotContains(t, ranges, cUncommitted.H, "getRecordRanges must not advertise offsets into retractable uncommitted tail")
		for _, r := range reqs {
			if *r.a == cCommitted.H {
				require.True(t, r.found)
			} else {
				require.False(t, r.found)
			}
		}
	})

	t.Run("windows_gc_retires_root_only_journal_preserves_subsequent_commit", func(t *testing.T) {
		nomsDir := makeInitializedLocalDir(t)
		q := NewUnlimitedMemQuotaProvider()

		// Create a table-backed chunk A in a non-journal store so A lives in a table file.
		stInit, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), nomsDir, defaultMemTableSize, 64, q, false)
		require.NoError(t, err)
		cA := chunks.NewChunk([]byte("win-root-only-table-A"))
		require.NoError(t, stInit.Put(ctx, cA, noopGetAddrs))
		ok, err := stInit.Commit(ctx, cA.Hash(), hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)
		require.NoError(t, stInit.Close())

		// Reopen with journaling and do a duplicate Put + Commit of cA: this
		// initializes a root-only chunk_journal (0 chunk records, root=A).
		st, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, nil)
		require.NoError(t, err)
		require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
		ok, err = st.Commit(ctx, cA.Hash(), cA.Hash())
		require.NoError(t, err)
		require.True(t, ok)

		cj := st.chunkJournal()
		require.NotNil(t, cj)
		cj.manifestMu.Lock()
		require.NotNil(t, cj.wr)
		require.Zero(t, cj.wr.committedCount(), "expected root-only journal with zero chunks")
		cj.manifestMu.Unlock()

		// Simulate Windows where prune dir sync returns ErrDirSyncUnsupported.
		setTestSyncManifestDir(t, func(d, reason string) error {
			if d == nomsDir && reason == "prune" {
				return ErrDirSyncUnsupported
			}
			return nil
		})
		defer setTestSyncManifestDir(t, nil)

		// GC retires the root-only journal (truncating it to empty instead of unlinking).
		runTestGC(t, st, map[hash.Hash]chunks.Chunk{cA.Hash(): cA})

		// Subsequent table-file commit advances root from A to B.
		cB := chunks.NewChunk([]byte("win-root-only-after-gc-B"))
		require.NoError(t, st.Put(ctx, cB, noopGetAddrs))
		ok, err = st.Commit(ctx, cB.Hash(), cA.Hash())
		require.NoError(t, err)
		require.True(t, ok)

		setTestSyncManifestDir(t, nil)
		require.NoError(t, st.Close())

		// Reopen MUST observe root B, never rolling back to retired journal root A.
		st2, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, nil)
		require.NoError(t, err)
		gotRoot, err := st2.Root(ctx)
		require.NoError(t, err)
		require.Equal(t, cB.Hash(), gotRoot, "reopen must preserve post-GC table-file root B")
		gotB, err := st2.Get(ctx, cB.Hash())
		require.NoError(t, err)
		require.Equal(t, cB.Data(), gotB.Data())
		require.NoError(t, st2.Close())
		require.Equal(t, uint64(0), q.Usage())
	})

	t.Run("windows_root_only_retirement_recovers_after_close_error", func(t *testing.T) {
		nomsDir := makeInitializedLocalDir(t)
		q := NewUnlimitedMemQuotaProvider()

		stInit, err := NewLocalStoreWithMaxTables(ctx, types.Format_DOLT.VersionString(), nomsDir, defaultMemTableSize, 64, q, false)
		require.NoError(t, err)
		cA := chunks.NewChunk([]byte("win-retry-close-table-A"))
		require.NoError(t, stInit.Put(ctx, cA, noopGetAddrs))
		ok, err := stInit.Commit(ctx, cA.Hash(), hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)
		require.NoError(t, stInit.Close())

		st, err := NewLocalJournalingStore(ctx, types.Format_DOLT.VersionString(), nomsDir, q, false, nil)
		require.NoError(t, err)
		require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
		ok, err = st.Commit(ctx, cA.Hash(), cA.Hash())
		require.NoError(t, err)
		require.True(t, ok)

		cj := st.chunkJournal()
		require.NotNil(t, cj)
		cj.manifestMu.Lock()
		wr := cj.wr
		cj.retiringWr = wr
		cj.wr = nil
		cj.manifestMu.Unlock()
		require.NotNil(t, wr)

		setTestSyncManifestDir(t, func(d, reason string) error {
			if d == nomsDir && reason == "prune" {
				return ErrDirSyncUnsupported
			}
			return nil
		})
		defer setTestSyncManifestDir(t, nil)

		// Truncate succeeds, then close the underlying fd so the first
		// retireDeferredWriter call encounters a real Close error; retrying
		// retireDeferredWriter must complete cleanly without failing on
		// truncateToEmpty or finish on the closed fd.
		require.NoError(t, wr.truncateToEmpty())
		require.NoError(t, wr.journal.f.Close())
		require.Error(t, cj.retireDeferredWriter(ctx), "first retireDeferredWriter must surface Close error on closed fd")
		require.NoError(t, cj.retireDeferredWriter(ctx), "retry must finish retirement cleanly after Close error")

		cj.manifestMu.Lock()
		require.Nil(t, cj.retiringWr)
		require.True(t, cj.orphanJournalUnreclaimed)
		cj.manifestMu.Unlock()

		setTestSyncManifestDir(t, nil)
		require.NoError(t, st.Close())
		require.Equal(t, uint64(0), q.Usage())
	})

	t.Run("exact_journal_scanner_rejects_trailing_bytes_and_unknown_bound", func(t *testing.T) {
		wr := newTestJournalWriter(t, newTestFilePath(t))
		c := ChunkToCompressedChunk(chunks.NewChunk([]byte("exact-scan-chunk")))
		require.NoError(t, wr.writeCompressedChunk(ctx, dherrors.FatalBehaviorError, c))
		require.NoError(t, wr.commitRootHash(ctx, dherrors.FatalBehaviorError, c.H))
		snap, sz, err := wr.committedSnapshot(ctx, dherrors.FatalBehaviorError)
		require.NoError(t, err)
		raw, err := io.ReadAll(snap)
		require.NoError(t, snap.Close())
		require.NoError(t, err)
		require.Equal(t, sz, int64(len(raw)))
		require.NoError(t, wr.Close())

		// Reject negative / unknown expectedEndOff in exact mode.
		err = VisitJournalReaderChunksExact(ctx, bytes.NewReader(raw), 0, -1, func(CompressedChunk) error { return nil })
		require.Error(t, err)
		require.ErrorContains(t, err, "incomplete chunk journal scan")

		// Reject 1..3 extra trailing bytes even when expectedEndOff equals the prefix end.
		withExtra := append(append([]byte(nil), raw...), 0x01, 0x02)
		err = VisitJournalReaderChunksExact(ctx, bytes.NewReader(withExtra), 0, sz, func(CompressedChunk) error { return nil })
		require.Error(t, err)
		require.ErrorContains(t, err, "incomplete chunk journal scan")
	})

	t.Run("committed_flushed_get_many_does_not_block_writers", func(t *testing.T) {
		wr := newTestJournalWriter(t, newTestFilePath(t))
		flushed := randomCompressedChunks(24)
		var last hash.Hash
		for h, cc := range flushed {
			require.NoError(t, wr.writeCompressedChunk(ctx, dherrors.FatalBehaviorError, cc))
			last = h
		}
		require.NoError(t, wr.commitRootHash(ctx, dherrors.FatalBehaviorError, last))

		hashes := make(hash.HashSet, len(flushed))
		for h := range flushed {
			hashes.Insert(h)
		}

		// With eg.SetLimit(1), pausing the first callback lets us acquire
		// wr.lock.Lock() BEFORE releasing callback 1, proving that chunk 2's
		// File.ReadAt runs and reaches callback 2 while wr.lock is exclusively held.
		firstEntered := make(chan struct{})
		secondEntered := make(chan struct{})
		releaseFirst := make(chan struct{})
		releaseRest := make(chan struct{})
		var cbCount int32
		var mu sync.Mutex
		got := make(map[hash.Hash]CompressedChunk, len(flushed))
		readDone := make(chan error, 1)
		go func() {
			eg, ectx := errgroup.WithContext(ctx)
			eg.SetLimit(1)
			_, _, err := (journalChunkSource{journal: wr}).getManyCompressed(ectx, eg, toGetRecords(hashes), func(_ context.Context, tc ToChunker) {
				n := atomic.AddInt32(&cbCount, 1)
				if n == 1 {
					close(firstEntered)
					<-releaseFirst
				} else if n == 2 {
					close(secondEntered)
					<-releaseRest
				}
				mu.Lock()
				got[tc.Hash()] = tc.(CompressedChunk)
				mu.Unlock()
			}, nil, &Stats{})
			readDone <- errors.Join(err, eg.Wait())
		}()

		<-firstEntered

		// Hold wr.lock exclusively while releasing callback 1 so worker 2 MUST
		// execute readCompressedChunkAt without acquiring wr.lock.
		wr.lock.Lock()
		close(releaseFirst)
		select {
		case <-secondEntered:
		case <-time.After(5 * time.Second):
			wr.lock.Unlock()
			t.Fatal("committed flushed ReadAt blocked on wr.lock")
		}
		wr.lock.Unlock()

		extra := ChunkToCompressedChunk(chunks.NewChunk([]byte("concurrent-commit-during-read")))
		require.NoError(t, wr.writeCompressedChunk(ctx, dherrors.FatalBehaviorError, extra))
		require.NoError(t, wr.commitRootHash(ctx, dherrors.FatalBehaviorError, extra.H))

		closeDone := make(chan error, 1)
		go func() { closeDone <- wr.Close() }()
		select {
		case err := <-closeDone:
			t.Fatalf("Close returned before committed flushed reads finished: %v", err)
		case <-time.After(50 * time.Millisecond):
		}

		close(releaseRest)
		require.NoError(t, <-readDone)
		require.NoError(t, <-closeDone)
		require.Len(t, got, len(flushed))
		for h, cc := range flushed {
			require.Equal(t, cc.FullCompressedChunk, got[h].FullCompressedChunk)
		}
	})
}
