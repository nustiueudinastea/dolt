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

// store/types depends on go-mysql-server, which does not compile where an int has
// 32 bits. Keep tests which need it out of the other files, so that those do.

//go:build !386 && !arm && !mips && !mipsle

package nbs

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/nustiueudinastea/dolt/go/store/chunks"
	"github.com/nustiueudinastea/dolt/go/store/constants"
	"github.com/nustiueudinastea/dolt/go/store/hash"
	"github.com/nustiueudinastea/dolt/go/store/types"
)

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

// TestBlockedConjoinDoesNotStallGenerationalGC is the counterpart of
// TestBlockedConjoinDoesNotStallPruneOrDeleteActiveTemp for a GC through a ValueStore.
func TestBlockedConjoinDoesNotStallGenerationalGC(t *testing.T) {
	ctx := context.Background()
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
}
