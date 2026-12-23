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
	"math/rand"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nustiueudinastea/dolt/go/store/chunks"
	"github.com/nustiueudinastea/dolt/go/store/constants"
	"github.com/nustiueudinastea/dolt/go/store/hash"
)

var randGen = rand.New(rand.NewSource(0))

func genChunks(t *testing.T, count int, max int) []chunks.Chunk {
	chnks := make([]chunks.Chunk, count)
	for i := 0; i < count; i++ {
		bytes := make([]byte, 1+randGen.Int()%max)
		n, err := randGen.Read(bytes)
		require.NoError(t, err)
		chnks[i] = chunks.NewChunk(bytes[:n])
	}

	return chnks
}

func mergeMaps(m1, m2 map[int]bool) map[int]bool {
	m3 := make(map[int]bool)
	for k := range m1 {
		m3[k] = true
	}

	for k := range m2 {
		m3[k] = true
	}

	return m3
}

func hashesForChunks(chunks []chunks.Chunk, indexes map[int]bool) hash.HashSet {
	hashes := make(hash.HashSet)
	for idx := range indexes {
		hashes[chunks[idx].Hash()] = struct{}{}
	}

	return hashes
}

type foundHashes hash.HashSet

func (fh foundHashes) found(ctx context.Context, chk *chunks.Chunk) {
	fh[chk.Hash()] = struct{}{}
}

func requireChunks(t *testing.T, ctx context.Context, chunks []chunks.Chunk, genCS *GenerationalNBS, inOld, inNew map[int]bool) {
	// Has/Get Checks
	for i, chk := range chunks {
		has, err := genCS.oldGen.Has(ctx, chk.Hash())
		require.NoError(t, err)
		require.Equal(t, inOld[i], has, "error for index: %d", i)

		retrieved, err := genCS.oldGen.Get(ctx, chk.Hash())
		require.NoError(t, err)
		require.Equal(t, !inOld[i], retrieved.IsEmpty(), "error for index: %d", i)

		has, err = genCS.newGen.Has(ctx, chk.Hash())
		require.NoError(t, err)
		require.Equal(t, inNew[i], has, "error for index: %d", i)

		retrieved, err = genCS.newGen.Get(ctx, chk.Hash())
		require.NoError(t, err)
		require.Equal(t, !inNew[i], retrieved.IsEmpty(), "error for index: %d", i)

		has, err = genCS.Has(ctx, chk.Hash())
		require.NoError(t, err)
		require.Equal(t, inOld[i] || inNew[i], has, "error for index: %d", i)

		retrieved, err = genCS.Get(ctx, chk.Hash())
		require.NoError(t, err)
		require.Equal(t, !(inOld[i] || inNew[i]), retrieved.IsEmpty(), "error for index: %d", i)
	}

	// HasMany Checks
	absent, err := genCS.oldGen.HasMany(ctx, hashesForChunks(chunks, inOld))
	require.NoError(t, err)
	require.Len(t, absent, 0)

	absent, err = genCS.newGen.HasMany(ctx, hashesForChunks(chunks, inNew))
	require.NoError(t, err)
	require.Len(t, absent, 0)

	inUnion := mergeMaps(inOld, inNew)
	absent, err = genCS.HasMany(ctx, hashesForChunks(chunks, inUnion))
	require.NoError(t, err)
	require.Len(t, absent, 0)

	// GetMany Checks
	expected := hashesForChunks(chunks, inOld)
	received := foundHashes{}
	err = genCS.oldGen.GetMany(ctx, expected, received.found)
	require.NoError(t, err)
	require.Equal(t, expected, hash.HashSet(received))

	expected = hashesForChunks(chunks, inNew)
	received = foundHashes{}
	err = genCS.newGen.GetMany(ctx, expected, received.found)
	require.NoError(t, err)
	require.Equal(t, expected, hash.HashSet(received))

	expected = hashesForChunks(chunks, inUnion)
	received = foundHashes{}
	err = genCS.GetMany(ctx, expected, received.found)
	require.NoError(t, err)
	require.Equal(t, expected, hash.HashSet(received))
}

func putChunks(t *testing.T, ctx context.Context, chunks []chunks.Chunk, cs chunks.ChunkStore, indexesIn map[int]bool, chunkIndexes ...int) {
	for _, idx := range chunkIndexes {
		err := cs.Put(ctx, chunks[idx], noopGetAddrs)
		require.NoError(t, err)
		indexesIn[idx] = true
	}
}

func TestGenerationalCS(t *testing.T) {
	ctx := context.Background()
	oldGen, _, _ := makeTestLocalStore(t, 64)
	newGen, _, _ := makeTestLocalStore(t, 64)
	inOld := make(map[int]bool)
	inNew := make(map[int]bool)
	chnks := genChunks(t, 100, 1000)

	putChunks(t, ctx, chnks, oldGen, inOld, 0, 1, 2, 3, 4)

	cs := NewGenerationalCS(oldGen, newGen, nil) // NM4 - I guess we need more test here.
	requireChunks(t, ctx, chnks, cs, inOld, inNew)

	putChunks(t, ctx, chnks, cs, inNew, 6, 7, 8, 9)
	requireChunks(t, ctx, chnks, cs, inOld, inNew)

	err := cs.copyToOldGen(ctx, hashesForChunks(chnks, inNew))
	require.NoError(t, err)

	inOld = mergeMaps(inOld, inNew)
	requireChunks(t, ctx, chnks, cs, inOld, inNew)

	putChunks(t, ctx, chnks, cs, inNew, 10, 11, 12, 13, 14)
	requireChunks(t, ctx, chnks, cs, inOld, inNew)

	err = cs.copyToOldGen(ctx, hashesForChunks(chnks, inNew))
	require.NoError(t, err)

	inOld = mergeMaps(inOld, inNew)
	requireChunks(t, ctx, chnks, cs, inOld, inNew)

	putChunks(t, ctx, chnks, cs, inNew, 15, 16, 17, 18, 19)
	requireChunks(t, ctx, chnks, cs, inOld, inNew)
}

func TestGenerationalCSGetChunkLocationsDuplicates(t *testing.T) {
	// It is technically possible for the same chunk to be in old
	// gen and new gen.  We used to have a bug where
	// GetChunkLocations would return duplicates records if this
	// was the case. Test that we do not do that here.
	ctx := context.Background()
	oldGen, _, _ := makeTestLocalStore(t, 64)
	newGen, _, _ := makeTestLocalStore(t, 64)
	inOld := make(map[int]bool)
	inNew := make(map[int]bool)
	chnks := genChunks(t, 16, 1024)

	putChunks(t, ctx, chnks, oldGen, inOld, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15)
	oldGen.Commit(ctx, hash.Hash{}, hash.Hash{})
	putChunks(t, ctx, chnks, newGen, inNew, 0, 1, 2, 3, 4, 5, 6, 7)
	newGen.Commit(ctx, hash.Hash{}, hash.Hash{})

	cs := NewGenerationalCS(oldGen, newGen, nil)

	res, err := cs.GetChunkLocationsWithPaths(ctx, hashesForChunks(chnks, inNew))
	require.NoError(t, err)
	cnt := 0
	for _, v := range res {
		cnt += len(v)
	}
	assert.Equal(t, 8, cnt)
	res, err = cs.GetChunkLocationsWithPaths(ctx, hashesForChunks(chnks, inOld))
	require.NoError(t, err)
	cnt = 0
	for _, v := range res {
		cnt += len(v)
	}
	assert.Equal(t, 16, cnt)

	rngs, err := cs.GetChunkLocations(ctx, hashesForChunks(chnks, inNew))
	require.NoError(t, err)
	cnt = 0
	for _, v := range rngs {
		cnt += len(v)
	}
	assert.Equal(t, 8, cnt)
	rngs, err = cs.GetChunkLocations(ctx, hashesForChunks(chnks, inOld))
	require.NoError(t, err)
	cnt = 0
	for _, v := range rngs {
		cnt += len(v)
	}
	assert.Equal(t, 16, cnt)
}

func TestGenerationalCSHasManyNilGhostGen(t *testing.T) {
	// With no ghost gen, HasMany used to return a nil absent set,
	// regardless of which requested hashes were actually missing.
	ctx := context.Background()
	oldGen, _, _ := makeTestLocalStore(t, 64)
	newGen, _, _ := makeTestLocalStore(t, 64)
	inOld := make(map[int]bool)
	inNew := make(map[int]bool)
	chnks := genChunks(t, 4, 1024)

	putChunks(t, ctx, chnks, oldGen, inOld, 0)
	putChunks(t, ctx, chnks, newGen, inNew, 1)

	cs := NewGenerationalCS(oldGen, newGen, nil)

	absent, err := cs.HasMany(ctx, hashesForChunks(chnks, map[int]bool{0: true, 1: true, 2: true, 3: true}))
	require.NoError(t, err)
	assert.Equal(t, hashesForChunks(chnks, map[int]bool{2: true, 3: true}), absent)

	absent, err = cs.HasMany(ctx, hashesForChunks(chnks, map[int]bool{0: true, 1: true}))
	require.NoError(t, err)
	assert.Len(t, absent, 0)
}

// oldGen is asked directly when there are no ghosts to look for after it. The
// results have to be the same whether the ghost store is missing or just empty,
// and ghosts still have to be found when there are some.
func TestGenerationalGetManyCompressedGhosts(t *testing.T) {
	ctx := context.Background()
	inNew, inOld := chunks.NewChunk([]byte("in newGen")), chunks.NewChunk([]byte("in oldGen"))
	ghost, missing := hash.Of([]byte("ghost")), hash.Of([]byte("missing"))

	open := func(t *testing.T, c chunks.Chunk) *NomsBlockStore {
		st, err := NewLocalStore(ctx, constants.FormatDoltString, t.TempDir(), defaultMemTableSize, NewUnlimitedMemQuotaProvider(), false)
		require.NoError(t, err)
		require.NoError(t, st.Put(ctx, c, noopGetAddrs))
		ok, err := st.Commit(ctx, c.Hash(), hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)
		return st
	}

	for _, kind := range []string{"NilGhostStore", "EmptyGhostStore", "Ghosts"} {
		t.Run(kind, func(t *testing.T) {
			var ghosts *GhostBlockStore
			if kind != "NilGhostStore" {
				var err error
				ghosts, err = NewGhostBlockStore(t.TempDir())
				require.NoError(t, err)
			}
			expected := map[hash.Hash]bool{inNew.Hash(): false, inOld.Hash(): false}
			if kind == "Ghosts" {
				require.NoError(t, ghosts.PersistGhostHashes(ctx, hash.NewHashSet(ghost)))
				expected[ghost] = true
			}
			gcs := NewGenerationalCS(open(t, inOld), open(t, inNew), ghosts)
			defer gcs.Close()

			query := hash.NewHashSet(inNew.Hash(), inOld.Hash(), ghost, missing)
			var mu sync.Mutex
			got := make(map[hash.Hash]bool)
			require.NoError(t, gcs.GetManyCompressed(ctx, query, func(_ context.Context, tc ToChunker) {
				mu.Lock()
				defer mu.Unlock()
				got[tc.Hash()] = tc.IsGhost()
			}))
			require.Equal(t, expected, got)
			require.Len(t, query, 4, "the caller's set must not be modified")
		})
	}
}

// Ghosts can be persisted while others are reading. Readers must see either all
// of the old ones or all of the new ones, and nothing in between.
func TestGenerationalGhostsConcurrentPersist(t *testing.T) {
	ctx := context.Background()
	oldGen, _, _ := makeTestLocalStore(t, 64)
	newGen, _, _ := makeTestLocalStore(t, 64)
	chnks := genChunks(t, 4, 1024)
	putChunks(t, ctx, chnks, newGen, map[int]bool{}, 0, 1)
	putChunks(t, ctx, chnks, oldGen, map[int]bool{}, 2, 3)
	inOld := hash.NewHashSet(chnks[2].Hash(), chnks[3].Hash())

	// |always| is in both sets, so there is no time at which it is not a ghost.
	always, never := hash.Of([]byte("always")), hash.Of([]byte("never"))
	sets := [2]hash.HashSet{hash.NewHashSet(always), hash.NewHashSet(always)}
	for i := 0; i < 500; i++ {
		sets[i%2].Insert(hash.Of([]byte{byte(i), byte(i >> 8)}))
	}
	ghosts, err := NewGhostBlockStore(t.TempDir())
	require.NoError(t, err)
	require.NoError(t, ghosts.PersistGhostHashes(ctx, sets[0]))
	gcs := NewGenerationalCS(oldGen, newGen, ghosts)
	defer gcs.Close()

	mixed := hash.NewHashSet(always, never)
	expected := map[hash.Hash]bool{always: true}
	for _, c := range chnks {
		mixed.Insert(c.Hash())
		expected[c.Hash()] = false
	}
	collect := func(query hash.HashSet, get func(hash.HashSet, func(hash.Hash, bool)) error) (map[hash.Hash]bool, error) {
		var mu sync.Mutex
		got := make(map[hash.Hash]bool)
		err := get(query, func(h hash.Hash, ghost bool) {
			mu.Lock()
			defer mu.Unlock()
			got[h] = ghost
		})
		return got, err
	}
	compressed := func(query hash.HashSet, found func(hash.Hash, bool)) error {
		return gcs.GetManyCompressed(ctx, query, func(_ context.Context, tc ToChunker) { found(tc.Hash(), tc.IsGhost()) })
	}
	uncompressed := func(query hash.HashSet, found func(hash.Hash, bool)) error {
		return gcs.GetMany(ctx, query, func(_ context.Context, c *chunks.Chunk) { found(c.Hash(), c.IsGhost()) })
	}

	stop := make(chan struct{})
	persisted := make(chan error, 1)
	go func() {
		for i := 1; ; i++ {
			select {
			case <-stop:
				persisted <- nil
				return
			default:
			}
			if err := gcs.PersistGhostHashes(ctx, sets[i%2]); err != nil {
				persisted <- err
				return
			}
		}
	}()

	var readers sync.WaitGroup
	for _, read := range []func(){
		func() {
			got, err := collect(inOld, compressed)
			assert.NoError(t, err)
			assert.Equal(t, map[hash.Hash]bool{chnks[2].Hash(): false, chnks[3].Hash(): false}, got)
		},
		func() {
			got, err := collect(mixed, compressed)
			assert.NoError(t, err)
			assert.Equal(t, expected, got)
		},
		func() {
			got, err := collect(mixed, uncompressed)
			assert.NoError(t, err)
			assert.Equal(t, expected, got)
		},
		func() {
			absent, err := gcs.HasMany(ctx, mixed)
			assert.NoError(t, err)
			assert.Equal(t, hash.NewHashSet(never), absent)
		},
		func() {
			has, err := gcs.Has(ctx, always)
			assert.NoError(t, err)
			assert.True(t, has)
			c, err := gcs.Get(ctx, always)
			assert.NoError(t, err)
			assert.True(t, c.IsGhost())
			assert.True(t, gcs.GhostGen().HasGhosts())
		},
	} {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for i := 0; i < 200 && !t.Failed(); i++ {
				read()
			}
		}()
	}
	readers.Wait()
	close(stop)
	require.NoError(t, <-persisted)
}

// One lookup uses one set of ghosts from start to end, even if somebody replaces
// it in between. Doing so from a callback must not deadlock either.
func TestGenerationalGhostsSnapshot(t *testing.T) {
	ctx := context.Background()
	oldGen, _, _ := makeTestLocalStore(t, 64)
	newGen, _, _ := makeTestLocalStore(t, 64)
	chnks := genChunks(t, 1, 1024)
	putChunks(t, ctx, chnks, oldGen, map[int]bool{}, 0)
	before, after := hash.Of([]byte("before")), hash.Of([]byte("after"))
	ghosts, err := NewGhostBlockStore(t.TempDir())
	require.NoError(t, err)
	require.NoError(t, ghosts.PersistGhostHashes(ctx, hash.NewHashSet(before)))
	gcs := NewGenerationalCS(oldGen, newGen, ghosts)
	defer gcs.Close()

	query := hash.NewHashSet(chnks[0].Hash(), before, after)
	lookup := func() (got []hash.Hash) {
		require.NoError(t, requireWithin(t, "GetManyCompressed", func() error {
			return gcs.GetManyCompressed(ctx, query, func(_ context.Context, tc ToChunker) {
				got = append(got, tc.Hash())
				assert.NoError(t, gcs.PersistGhostHashes(ctx, hash.NewHashSet(after)))
			})
		}))
		return got
	}
	require.ElementsMatch(t, []hash.Hash{chnks[0].Hash(), before}, lookup())
	require.ElementsMatch(t, []hash.Hash{chnks[0].Hash(), after}, lookup())

	// What was persisted is a copy, which its owner can no longer change.
	mine := hash.NewHashSet(before)
	require.NoError(t, gcs.PersistGhostHashes(ctx, mine))
	mine.Insert(after)
	has, err := gcs.Has(ctx, after)
	require.NoError(t, err)
	require.False(t, has)
}
