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
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	dherrors "github.com/nustiueudinastea/dolt/go/libraries/utils/errors"
	"github.com/nustiueudinastea/dolt/go/store/chunks"
	"github.com/nustiueudinastea/dolt/go/store/hash"
)

var testChunks = [][]byte{[]byte("hello2"), []byte("goodbye2"), []byte("badbye2")}

var hasManyHasAll = func([]hasRecord) (hash.HashSet, error) {
	return hash.HashSet{}, nil
}

func TestTableSetPrependEmpty(t *testing.T) {
	hasCache, err := lru.New2Q[hash.Hash, struct{}](1024)
	require.NoError(t, err)
	ts, _, err := newFakeTableSet(&UnlimitedQuotaProvider{}).append(context.Background(), dherrors.FatalBehaviorError, newMemTable(testMemTableSize), hasManyHasAll, nil, hasCache, &Stats{})
	require.NoError(t, err)
	specs, err := ts.toSpecs()
	require.NoError(t, err)
	assert.Empty(t, specs)
}

func TestTableSetPrepend(t *testing.T) {
	assert := assert.New(t)
	ts := newFakeTableSet(&UnlimitedQuotaProvider{})
	specs, err := ts.toSpecs()
	defer func() {
		ts.close()
	}()
	require.NoError(t, err)
	assert.Empty(specs)
	mt := newMemTable(testMemTableSize)
	mt.addChunk(computeAddr(testChunks[0]), testChunks[0])
	hasCache, err := lru.New2Q[hash.Hash, struct{}](1024)
	require.NoError(t, err)
	ts, _, err = ts.append(context.Background(), dherrors.FatalBehaviorError, mt, hasManyHasAll, nil, hasCache, &Stats{})
	require.NoError(t, err)

	firstSpecs, err := ts.toSpecs()
	require.NoError(t, err)
	assert.Len(firstSpecs, 1)

	mt = newMemTable(testMemTableSize)
	mt.addChunk(computeAddr(testChunks[1]), testChunks[1])
	mt.addChunk(computeAddr(testChunks[2]), testChunks[2])
	ts, _, err = ts.append(context.Background(), dherrors.FatalBehaviorError, mt, hasManyHasAll, nil, hasCache, &Stats{})
	require.NoError(t, err)

	secondSpecs, err := ts.toSpecs()
	require.NoError(t, err)
	assert.Len(secondSpecs, 2)
	assert.Equal(firstSpecs[0], secondSpecs[0])
}

func TestTableSetToSpecsExcludesEmptyTable(t *testing.T) {
	assert := assert.New(t)
	ts := newFakeTableSet(&UnlimitedQuotaProvider{})
	defer func() {
		ts.close()
	}()
	specs, err := ts.toSpecs()
	require.NoError(t, err)
	assert.Empty(specs)
	mt := newMemTable(testMemTableSize)
	mt.addChunk(computeAddr(testChunks[0]), testChunks[0])
	hasCache, err := lru.New2Q[hash.Hash, struct{}](1024)
	require.NoError(t, err)
	ts, _, err = ts.append(context.Background(), dherrors.FatalBehaviorError, mt, hasManyHasAll, nil, hasCache, &Stats{})
	require.NoError(t, err)

	mt = newMemTable(testMemTableSize)
	ts, _, err = ts.append(context.Background(), dherrors.FatalBehaviorError, mt, hasManyHasAll, nil, hasCache, &Stats{})
	require.NoError(t, err)

	mt = newMemTable(testMemTableSize)
	mt.addChunk(computeAddr(testChunks[1]), testChunks[1])
	mt.addChunk(computeAddr(testChunks[2]), testChunks[2])
	ts, _, err = ts.append(context.Background(), dherrors.FatalBehaviorError, mt, hasManyHasAll, nil, hasCache, &Stats{})
	require.NoError(t, err)

	specs, err = ts.toSpecs()
	require.NoError(t, err)
	assert.Len(specs, 2)
}

func TestTableSetFlattenExcludesEmptyTable(t *testing.T) {
	assert := assert.New(t)
	ts := newFakeTableSet(&UnlimitedQuotaProvider{})
	defer func() {
		ts.close()
	}()
	specs, err := ts.toSpecs()
	require.NoError(t, err)
	assert.Empty(specs)
	mt := newMemTable(testMemTableSize)
	mt.addChunk(computeAddr(testChunks[0]), testChunks[0])
	hasCache, err := lru.New2Q[hash.Hash, struct{}](1024)
	require.NoError(t, err)
	ts, _, err = ts.append(context.Background(), dherrors.FatalBehaviorError, mt, hasManyHasAll, nil, hasCache, &Stats{})
	require.NoError(t, err)

	mt = newMemTable(testMemTableSize)
	ts, _, err = ts.append(context.Background(), dherrors.FatalBehaviorError, mt, hasManyHasAll, nil, hasCache, &Stats{})
	require.NoError(t, err)

	mt = newMemTable(testMemTableSize)
	mt.addChunk(computeAddr(testChunks[1]), testChunks[1])
	mt.addChunk(computeAddr(testChunks[2]), testChunks[2])
	ts, _, err = ts.append(context.Background(), dherrors.FatalBehaviorError, mt, hasManyHasAll, nil, hasCache, &Stats{})
	require.NoError(t, err)

	ts, err = ts.flatten(context.Background())
	require.NoError(t, err)
	assert.EqualValues(ts.Size(), 2)
}

func persist(t *testing.T, p tablePersister, chunks ...[]byte) {
	for _, c := range chunks {
		mt := newMemTable(testMemTableSize)
		mt.addChunk(computeAddr(c), c)
		cs, _, err := p.Persist(context.Background(), dherrors.FatalBehaviorError, mt, nil, nil, &Stats{})
		require.NoError(t, err)
		require.NoError(t, cs.close())
	}
}

func TestTableSetRebase(t *testing.T) {
	assert := assert.New(t)
	q := NewUnlimitedMemQuotaProvider()
	persister := newFakeTablePersister(q)
	hasCache, err := lru.New2Q[hash.Hash, struct{}](1024)
	require.NoError(t, err)

	insert := func(ts *tableSet, chunks ...[]byte) *tableSet {
		var err error
		for _, c := range chunks {
			mt := newMemTable(testMemTableSize)
			mt.addChunk(computeAddr(c), c)
			ts, _, err = ts.append(context.Background(), dherrors.FatalBehaviorError, mt, hasManyHasAll, nil, hasCache, &Stats{})
			require.NoError(t, err)
		}
		return ts
	}

	fullTS := newTableSet(persister, q)
	defer func() {
		require.NoError(t, fullTS.close())
	}()
	specs, err := fullTS.toSpecs()
	require.NoError(t, err)
	assert.Empty(specs)
	fullTS = insert(fullTS, testChunks...)
	fullTS, err = fullTS.flatten(context.Background())
	require.NoError(t, err)

	ts := newTableSet(persister, q)
	ts = insert(ts, testChunks[0])
	assert.Equal(1, ts.Size())
	ts, err = ts.flatten(context.Background())
	require.NoError(t, err)
	ts = insert(ts, []byte("novel"))

	specs, err = fullTS.toSpecs()
	require.NoError(t, err)
	ts2, err := ts.rebase(context.Background(), specs, nil, nil)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, ts2.close())
	}()
	err = ts.close()
	require.NoError(t, err)
	assert.Equal(4, ts2.Size())
}

func TestTableSetPhysicalLen(t *testing.T) {
	assert := assert.New(t)
	ts := newFakeTableSet(&UnlimitedQuotaProvider{})
	defer func() {
		ts.close()
	}()
	specs, err := ts.toSpecs()
	require.NoError(t, err)
	assert.Empty(specs)
	mt := newMemTable(testMemTableSize)
	mt.addChunk(computeAddr(testChunks[0]), testChunks[0])
	hasCache, err := lru.New2Q[hash.Hash, struct{}](1024)
	require.NoError(t, err)
	ts, _, err = ts.append(context.Background(), dherrors.FatalBehaviorError, mt, hasManyHasAll, nil, hasCache, &Stats{})
	require.NoError(t, err)

	mt = newMemTable(testMemTableSize)
	mt.addChunk(computeAddr(testChunks[1]), testChunks[1])
	mt.addChunk(computeAddr(testChunks[2]), testChunks[2])
	ts, _, err = ts.append(context.Background(), dherrors.FatalBehaviorError, mt, hasManyHasAll, nil, hasCache, &Stats{})
	require.NoError(t, err)

	assert.True(mustUint64(ts.physicalLen()) > indexSize(ts.count()))
}

func TestTableSetClosesOpenedChunkSourcesOnErr(t *testing.T) {
	q := NewUnlimitedMemQuotaProvider()
	p := newFakeTablePersister(q)
	persist(t, p, testChunks...)

	once := true
	var specs []tableSpec
	for a := range p.sources {
		if once {
			// map iteration is randomized
			p.sourcesToFail[a] = true
		}
		once = false
		specs = append(specs, tableSpec{a, 1})
	}

	ts := newTableSet(p, q)
	_, err := ts.rebase(context.Background(), specs, nil, &Stats{})
	require.Error(t, err)

	assert.NoError(t, ts.close())
	assert.Equal(t, 0, int(q.Usage()))
}

type concurrencyTrackingPersister struct {
	fakeTablePersister
	inFlight    *atomic.Int32
	maxInFlight *atomic.Int32
}

func (p concurrencyTrackingPersister) Open(ctx context.Context, name hash.Hash, chunkCount uint32, opts openOpts, stats *Stats) (chunkSource, error) {
	n := p.inFlight.Add(1)
	defer p.inFlight.Add(-1)
	for {
		prev := p.maxInFlight.Load()
		if n <= prev || p.maxInFlight.CompareAndSwap(prev, n) {
			break
		}
	}
	time.Sleep(time.Millisecond)
	return p.fakeTablePersister.Open(ctx, name, chunkCount, opts, stats)
}

func TestTableSetRebaseBoundsConcurrentOpens(t *testing.T) {
	q := NewUnlimitedMemQuotaProvider()
	p := concurrencyTrackingPersister{
		fakeTablePersister: newFakeTablePersister(q),
		inFlight:           &atomic.Int32{},
		maxInFlight:        &atomic.Int32{},
	}

	tableCount := maxConcurrentTableOpens * 4
	for i := 0; i < tableCount; i++ {
		persist(t, p, []byte(fmt.Sprintf("chunk-%d", i)))
	}
	var specs []tableSpec
	for a := range p.sources {
		specs = append(specs, tableSpec{a, 1})
	}
	require.Len(t, specs, tableCount)

	ts := newTableSet(p, q)
	rebased, err := ts.rebase(context.Background(), specs, nil, &Stats{})
	require.NoError(t, err)
	assert.Equal(t, tableCount, rebased.Size())
	assert.LessOrEqual(t, int(p.maxInFlight.Load()), maxConcurrentTableOpens)
	assert.Greater(t, int(p.maxInFlight.Load()), 1)

	require.NoError(t, rebased.close())
	require.NoError(t, ts.close())
}

func TestTableSetOpenForAddBoundsConcurrentOpens(t *testing.T) {
	q := NewUnlimitedMemQuotaProvider()
	p := concurrencyTrackingPersister{
		fakeTablePersister: newFakeTablePersister(q),
		inFlight:           &atomic.Int32{},
		maxInFlight:        &atomic.Int32{},
	}

	tableCount := maxConcurrentTableOpens * 4
	for i := 0; i < tableCount; i++ {
		persist(t, p, []byte(fmt.Sprintf("chunk-%d", i)))
	}
	files := make(map[hash.Hash]uint32)
	for a := range p.sources {
		files[a] = 1
	}
	require.Len(t, files, tableCount)

	ts := newTableSet(p, q)
	opened, err := ts.openForAdd(context.Background(), files, nil, openOpts{}, &Stats{})
	require.NoError(t, err)
	assert.Len(t, opened, tableCount)
	assert.LessOrEqual(t, int(p.maxInFlight.Load()), maxConcurrentTableOpens)
	assert.Greater(t, int(p.maxInFlight.Load()), 1)

	for _, cs := range opened {
		require.NoError(t, cs.close())
	}
	require.NoError(t, ts.close())
}

func TestTableSetRetireDoesNotWaitForReads(t *testing.T) {
	q := NewUnlimitedMemQuotaProvider()
	ts := newFakeTableSet(q)
	mt := newMemTable(testMemTableSize)
	mt.addChunk(computeAddr(testChunks[0]), testChunks[0])
	hasCache, err := lru.New2Q[hash.Hash, struct{}](1024)
	require.NoError(t, err)
	ts, _, err = ts.append(context.Background(), dherrors.FatalBehaviorError, mt, hasManyHasAll, nil, hasCache, &Stats{})
	require.NoError(t, err)

	// Stand in for an unlocked read in flight.
	ts.acquire()
	var closed atomic.Bool
	ts.retire(func(err error) {
		assert.NoError(t, err)
		closed.Store(true)
	})
	assert.False(t, closed.Load(), "sources closed while a read holds them")
	has, _, err := ts.has(computeAddr(testChunks[0]), nil)
	require.NoError(t, err)
	assert.True(t, has)

	ts.release()
	assert.True(t, closed.Load())
	require.NoError(t, ts.wait())
	assert.EqualValues(t, 0, q.Usage())
}

// countSource is a chunkSource which claims to have any number of chunks.
type countSource struct {
	emptyChunkSource
	n uint32
}

func (s countSource) count() uint32 { return s.n }

func countSources(counts ...uint32) chunkSourceSet {
	css := make(chunkSourceSet)
	for i, n := range counts {
		css[rawTableHash(i)] = countSource{n: n}
	}
	return css
}

func TestCountOverflow(t *testing.T) {
	ctx := context.Background()
	// withTables calls |f| while |st| has the given tables, and nothing in the memtable.
	withTables := func(st *NomsBlockStore, novel, upstream chunkSourceSet, f func()) {
		st.mu.Lock()
		tables, memtable := st.tables, st.memtable
		st.tables, st.memtable = &tableSet{novel: novel, upstream: upstream, refs: newTableSetRefs()}, nil
		st.mu.Unlock()
		defer func() {
			st.mu.Lock()
			defer st.mu.Unlock()
			st.tables, st.memtable = tables, memtable
		}()
		f()
	}
	newGen, _, _ := makeTestLocalStore(t, defaultMaxTables)
	defer newGen.Close()
	oldGen, _, _ := makeTestLocalStore(t, defaultMaxTables)
	defer oldGen.Close()
	requireCount := func(t *testing.T, cs chunks.ChunkStore, want uint64) {
		t.Helper()
		got, err := cs.(interface {
			Count(context.Context) (uint32, error)
		}).Count(ctx)
		if want > math.MaxUint32 {
			require.ErrorIs(t, err, errTooManyChunksToCount)
			require.Zero(t, got)
		} else {
			require.NoError(t, err)
			require.EqualValues(t, want, got)
		}
	}

	for _, c := range []struct {
		name            string
		novel, upstream chunkSourceSet
		want            uint64
	}{
		{"Upstream", nil, countSources(math.MaxUint32-1, 1), math.MaxUint32},
		{"UpstreamTooMany", nil, countSources(math.MaxUint32, 1), math.MaxUint32 + 1},
		{"Novel", countSources(1, math.MaxUint32-1), nil, math.MaxUint32},
		{"NovelTooMany", countSources(1, math.MaxUint32), nil, math.MaxUint32 + 1},
		// The first source of each has the same name, and only the upstream one counts.
		{"Both", countSources(5, 1), countSources(math.MaxUint32 - 1), math.MaxUint32},
		{"BothTooMany", countSources(5, 1), countSources(math.MaxUint32), math.MaxUint32 + 1},
		{"Shared", countSources(5), countSources(7), 7},
	} {
		t.Run(c.name, func(t *testing.T) {
			withTables(newGen, c.novel, c.upstream, func() {
				require.Equal(t, c.want, newGen.tables.count64())
				require.EqualValues(t, min(c.want, math.MaxUint32), newGen.tables.count())
				requireCount(t, newGen, c.want)
				require.Contains(t, newGen.StatsSummary(), fmt.Sprintf("Chunk Count %d;", c.want))
			})
		})
	}
	t.Run("Memtable", func(t *testing.T) {
		for _, tables := range []uint32{math.MaxUint32 - 1, math.MaxUint32} {
			withTables(newGen, nil, countSources(tables), func() {
				newGen.mu.Lock()
				newGen.memtable = newMemTable(testMemTableSize)
				newGen.memtable.addChunk(computeAddr(testChunks[0]), testChunks[0])
				newGen.mu.Unlock()
				requireCount(t, newGen, uint64(tables)+1)
			})
		}
	})
	t.Run("Generations", func(t *testing.T) {
		gcs := NewGenerationalCS(oldGen, newGen, nil)
		for _, old := range []uint32{math.MaxUint32 - 1, math.MaxUint32} {
			withTables(oldGen, nil, countSources(old), func() {
				withTables(newGen, nil, countSources(1), func() {
					requireCount(t, gcs, uint64(old)+1)
				})
			})
		}
	})
}

func TestCalcReadsMissing(t *testing.T) {
	ctx := context.Background()
	st, _, q := makeTestLocalStore(t, defaultMaxTables)
	missing := hash.Of([]byte("missing"))
	calc := func(hashes ...hash.Hash) (int, bool, error) {
		reads, split, gcb, err := CalcReads(st, hash.NewHashSet(hashes...), 0, nil)
		require.Equal(t, gcBehavior_Continue, gcb)
		return reads, split, err
	}
	requireMissing := func(hashes ...hash.Hash) {
		t.Helper()
		reads, split, err := calc(hashes...)
		require.ErrorContains(t, err, "failed to find all chunks")
		require.Zero(t, reads)
		require.False(t, split)
	}
	requireReads := func(want int, hashes ...hash.Hash) {
		t.Helper()
		reads, split, err := calc(hashes...)
		require.NoError(t, err)
		require.Equal(t, want, reads)
		// There is one chunk in each table.
		require.Equal(t, want > 1, split)
	}

	// An empty store
	requireReads(0)
	requireMissing(missing)

	var present []hash.Hash
	for _, name := range []string{"one", "two", "three"} {
		_, written := addSingleTableWithChunks(t, ctx, st, name, 1)
		for h := range written {
			present = append(present, h)
		}
	}
	// The tables are in no particular order.
	for range 10 {
		requireReads(0)
		for _, h := range present {
			requireReads(1, h)
		}
		requireReads(2, present[0], present[2])
		requireReads(3, present...)
		requireMissing(missing)
		requireMissing(present[0], missing)
		requireMissing(append([]hash.Hash{missing}, present...)...)
	}

	require.NoError(t, st.Close())
	require.Zero(t, q.Usage())
	_, _, err := calc(present...)
	require.ErrorIs(t, err, chunks.ErrStoreClosed)
}

func TestCalcReadsSplit(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	data := func(i int) []byte {
		data := fmt.Appendf(nil, "chunk %d", i)
		if i == 1 {
			// Too much to read just because it is in between two others.
			for range 1000 {
				h := hash.Of(data)
				data = append(data, h[:]...)
			}
		}
		return data
	}
	open := func(which ...int) *fileTableReader {
		var contents [][]byte
		for _, i := range which {
			contents = append(contents, data(i))
		}
		table, name, err := buildTable(contents)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dir, name.String()), table, 0o600))
		cs, err := newFileTableReader(ctx, dir, name, uint32(len(which)), &UnlimitedQuotaProvider{}, false, noopRefCounter{}, openOpts{}, &Stats{})
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, cs.close()) })
		return cs.(*fileTableReader)
	}
	// Chunk 3 is in both of these.
	a, b := open(0, 1, 2, 3), open(3, 4, 5)

	for _, c := range []struct {
		name   string
		chunks []int
		reads  int
		split  bool
	}{
		{"None", nil, 0, false},
		{"OneInA", []int{1}, 1, false},
		{"OneInB", []int{4}, 1, false},
		{"TogetherInA", []int{0, 1, 2}, 1, false},
		{"ApartInA", []int{0, 2}, 2, false},
		{"Both", []int{0, 4}, 2, true},
		{"ApartInAAndB", []int{0, 2, 4, 5}, 3, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			hashes := make(hash.HashSet)
			for _, i := range c.chunks {
				hashes.Insert(hash.Of(data(i)))
			}
			// Whichever comes first, and wherever it is.
			for _, names := range [][2]hash.Hash{{{1}, {2}}, {{2}, {1}}} {
				for _, ts := range []*tableSet{
					{upstream: chunkSourceSet{names[0]: a, names[1]: b}},
					{novel: chunkSourceSet{names[0]: a, names[1]: b}},
					{novel: chunkSourceSet{names[0]: a}, upstream: chunkSourceSet{names[1]: b}},
				} {
					reads, split, remaining, gcb, err := tableSetCalcReads(ts, toGetRecords(hashes), 0, nil)
					require.NoError(t, err)
					require.Equal(t, gcBehavior_Continue, gcb)
					require.False(t, remaining)
					require.Equal(t, c.reads, reads)
					require.Equal(t, c.split, split)
				}
			}
		})
	}

	t.Run("InBoth", func(t *testing.T) {
		// Chunk 3 is read from the table with the lower name, every time.
		hashes := hash.NewHashSet(hash.Of(data(3)), hash.Of(data(4)))
		for range 20 {
			for _, c := range []struct {
				a, b  hash.Hash
				split bool
			}{
				{hash.Hash{1}, hash.Hash{2}, true},
				{hash.Hash{2}, hash.Hash{1}, false},
			} {
				ts := &tableSet{upstream: chunkSourceSet{c.a: a, c.b: b}}
				_, split, remaining, _, err := tableSetCalcReads(ts, toGetRecords(hashes), 0, nil)
				require.NoError(t, err)
				require.False(t, remaining)
				require.Equal(t, c.split, split)
			}
		}
	})
}
