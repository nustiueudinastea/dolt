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
	"context"
	"encoding/binary"
	"fmt"
	"math/rand"
	"sort"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/store/hash"
)

// prefixSliceSearch is how tableReader used to look batches up: over a separate
// []uint64 copy of the index's prefixes. It is the reference the packed search
// is checked, and benchmarked, against.
type prefixSliceSearch struct {
	idx      tableIndex
	prefixes []uint64
}

func (s prefixSliceSearch) hasMany(addrs []hasRecord, keeper keeperF) (bool, gcBehavior, error) {
	filterIdx := uint32(0)
	filterLen := uint32(len(s.prefixes))
	var remaining bool
	for i, addr := range addrs {
		if addr.has {
			continue
		}
		j := filterLen
		for filterIdx < j {
			h := filterIdx + (j-filterIdx)/2
			if s.prefixes[h] < addr.prefix {
				filterIdx = h + 1
			} else {
				j = h
			}
		}
		if filterIdx >= filterLen {
			return true, gcBehavior_Continue, nil
		}
		if addr.prefix != s.prefixes[filterIdx] {
			remaining = true
			continue
		}
		for j := filterIdx; j < filterLen && addr.prefix == s.prefixes[j]; j++ {
			m, err := s.idx.entrySuffixMatches(j, addr.a)
			if err != nil {
				return false, gcBehavior_Continue, err
			}
			if m {
				if keeper != nil && keeper(*addr.a) {
					return true, gcBehavior_Block, nil
				}
				addrs[i].has = true
				break
			}
		}
		if !addrs[i].has {
			remaining = true
		}
	}
	return remaining, gcBehavior_Continue, nil
}

func (s prefixSliceSearch) findOffsets(reqs []getRecord, keeper keeperF) (ors offsetRecSlice, remaining bool, gcb gcBehavior, err error) {
	filterIdx := uint32(0)
	filterLen := uint32(len(s.prefixes))
	ors = make(offsetRecSlice, 0, len(reqs))
	matched := make([]int, 0, len(reqs))
	for i, req := range reqs {
		if req.found {
			continue
		}
		j := filterLen
		for filterIdx < j {
			h := filterIdx + (j-filterIdx)/2
			if s.prefixes[h] < req.prefix {
				filterIdx = h + 1
			} else {
				j = h
			}
		}
		if filterIdx >= filterLen {
			remaining = true
			break
		}
		if req.prefix != s.prefixes[filterIdx] {
			remaining = true
			continue
		}
		found := false
		for j := filterIdx; j < filterLen && req.prefix == s.prefixes[j]; j++ {
			m, err := s.idx.entrySuffixMatches(j, req.a)
			if err != nil {
				return nil, false, gcBehavior_Continue, err
			}
			if m {
				if keeper != nil && keeper(*req.a) {
					return nil, false, gcBehavior_Block, nil
				}
				found = true
				matched = append(matched, i)
				entry, err := s.idx.indexEntry(j, nil)
				if err != nil {
					return nil, false, gcBehavior_Continue, err
				}
				ors = append(ors, offsetRec{req.a, entry.Offset(), entry.Length()})
				break
			}
		}
		if !found {
			remaining = true
		}
	}
	for _, i := range matched {
		reqs[i].found = true
	}
	sort.Sort(ors)
	return ors, remaining, gcBehavior_Continue, nil
}

// searchTestReaders returns a tableReader over a table of |addrs|, along with
// the reference search over the same index.
func searchTestReaders(tb testing.TB, addrs []hash.Hash) (tableReader, prefixSliceSearch) {
	tb.Helper()
	ctx := context.Background()
	var data []byte
	if len(addrs) == 0 {
		// The writer refuses to produce one of these, but the format allows it.
		data = make([]byte, footerSize)
		writeFooter(data, 0, 0)
	} else {
		cs := make([]fakeChunk, len(addrs))
		for i, a := range addrs {
			// Different lengths, so that an offset identifies its chunk.
			cs[i] = fakeChunk{address: a, data: fakeData[:1+i%len(fakeData)]}
		}
		var err error
		data, _, err = buildFakeChunkTable(cs)
		require.NoError(tb, err)
	}
	idx, err := parseTableIndexByCopy(ctx, data, &UnlimitedQuotaProvider{})
	require.NoError(tb, err)
	tr, err := newTableReader(ctx, idx, tableReaderAtFromBytes(data), fileBlockSize)
	require.NoError(tb, err)
	tb.Cleanup(func() { require.NoError(tb, tr.close()) })
	prefixes, cleanup, err := idx.prefixes(ctx)
	require.NoError(tb, err)
	tb.Cleanup(cleanup)
	return tr, prefixSliceSearch{idx, prefixes}
}

type searchQuery struct {
	addr hash.Hash
	done bool // already found in some other table
}

func requireSameSearch(tb testing.TB, tr tableReader, ref prefixSliceSearch, queries []searchQuery, keeper keeperF) {
	tb.Helper()
	sort.SliceStable(queries, func(i, j int) bool { return queries[i].addr.Prefix() < queries[j].addr.Prefix() })
	hasRecs := func() []hasRecord {
		recs := make([]hasRecord, len(queries))
		for i := range queries {
			recs[i] = hasRecord{a: &queries[i].addr, prefix: queries[i].addr.Prefix(), order: i, has: queries[i].done}
		}
		return recs
	}
	getRecs := func() []getRecord {
		recs := make([]getRecord, len(queries))
		for i := range queries {
			recs[i] = getRecord{a: &queries[i].addr, prefix: queries[i].addr.Prefix(), found: queries[i].done}
		}
		return recs
	}

	expectedHas, actualHas := hasRecs(), hasRecs()
	expectedRemaining, expectedGCB, err := ref.hasMany(expectedHas, keeper)
	require.NoError(tb, err)
	remaining, gcb, err := tr.hasMany(actualHas, keeper)
	require.NoError(tb, err)
	require.Equal(tb, expectedRemaining, remaining)
	require.Equal(tb, expectedGCB, gcb)
	require.Equal(tb, expectedHas, actualHas)

	expectedGet, actualGet := getRecs(), getRecs()
	expectedOffsets, expectedRemaining, expectedGCB, err := ref.findOffsets(expectedGet, keeper)
	require.NoError(tb, err)
	offsets, remaining, gcb, err := tr.findOffsets(actualGet, keeper)
	require.NoError(tb, err)
	require.Equal(tb, expectedRemaining, remaining)
	require.Equal(tb, expectedGCB, gcb)
	require.Equal(tb, expectedGet, actualGet)
	require.Equal(tb, len(expectedOffsets), len(offsets))
	for i := range offsets {
		require.Equal(tb, expectedOffsets[i].offset, offsets[i].offset)
		require.Equal(tb, expectedOffsets[i].length, offsets[i].length)
		require.Equal(tb, *expectedOffsets[i].a, *offsets[i].a)
	}
	if gcb == gcBehavior_Block {
		require.Nil(tb, offsets)
		require.Equal(tb, getRecs(), actualGet, "a blocked search must leave every record as it was")
	}
}

// searchAddr makes an address out of a small space, so that hits, repeats and
// different addresses sharing a prefix are all common.
func searchAddr(prefix, suffix byte) (h hash.Hash) {
	h[0] = prefix >> 4
	h[hash.PrefixLen-1] = prefix & 0xf
	h[hash.ByteLen-1] = suffix
	return h
}

func FuzzTableReaderSearch(f *testing.F) {
	f.Add([]byte{}, []byte{}, byte(0))
	f.Add([]byte{}, []byte{1, 1}, byte(0))
	f.Add([]byte{1, 1}, []byte{0, 1, 1, 1, 1, 2, 2, 1}, byte(0))
	f.Add([]byte{5, 1, 5, 2, 5, 3}, []byte{5, 0, 5, 3, 5, 1, 5, 4}, byte(2))
	f.Add([]byte{0, 0, 255, 255}, []byte{255, 255, 0, 0}, byte(1))
	f.Fuzz(func(t *testing.T, table, queries []byte, keep byte) {
		var addrs []hash.Hash
		for i := 0; i+1 < len(table); i += 2 {
			addrs = append(addrs, searchAddr(table[i], table[i+1]))
		}
		var qs []searchQuery
		for i := 0; i+1 < len(queries); i += 2 {
			// The top bit says whether another table already had it.
			qs = append(qs, searchQuery{searchAddr(queries[i], queries[i+1]&0x7f), queries[i+1]&0x80 != 0})
		}
		tr, ref := searchTestReaders(t, addrs)
		requireSameSearch(t, tr, ref, qs, nil)
		requireSameSearch(t, tr, ref, qs, func(hash.Hash) bool { return false })
		requireSameSearch(t, tr, ref, qs, func(h hash.Hash) bool { return keep != 0 && h[hash.ByteLen-1]%keep == 0 })
	})
}

func TestTableReaderSearchMatchesReference(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for iter := 0; iter < 1500; iter++ {
		// Many addresses over few prefixes, or few over many.
		prefixes, suffixes := 1+rng.Intn(256), 1+rng.Intn(8)
		randAddr := func() hash.Hash {
			return searchAddr(byte(rng.Intn(prefixes)), byte(rng.Intn(suffixes)))
		}
		addrs := make([]hash.Hash, rng.Intn(120))
		for i := range addrs {
			addrs[i] = randAddr()
		}
		queries := make([]searchQuery, rng.Intn(60))
		for i := range queries {
			queries[i] = searchQuery{randAddr(), rng.Intn(5) == 0}
		}
		tr, ref := searchTestReaders(t, addrs)
		requireSameSearch(t, tr, ref, queries, nil)
		blockOn := randAddr()
		requireSameSearch(t, tr, ref, queries, func(h hash.Hash) bool { return h == blockOn })
	}
}

// A keeper which blocks part way through has already let some matches past.
// None of those may be reported, or the caller's retry would skip them.
func TestTableReaderKeeperBlockAfterPartialMatch(t *testing.T) {
	addrs := []hash.Hash{searchAddr(1, 1), searchAddr(2, 1), searchAddr(2, 2), searchAddr(3, 1)}
	tr, ref := searchTestReaders(t, addrs)
	reqs := toGetRecords(hash.NewHashSet(addrs...))
	calls := 0
	block := func(hash.Hash) bool { calls++; return calls == 3 }

	ors, _, gcb, err := tr.findOffsets(reqs, block)
	require.NoError(t, err)
	require.Equal(t, gcBehavior_Block, gcb)
	require.Equal(t, 3, calls)
	require.Nil(t, ors)
	for _, r := range reqs {
		require.False(t, r.found)
	}

	ors, remaining, gcb, err := tr.findOffsets(reqs, nil)
	require.NoError(t, err)
	require.Equal(t, gcBehavior_Continue, gcb)
	require.False(t, remaining)
	require.Len(t, ors, len(addrs))
	require.True(t, sort.IsSorted(ors))

	var queries []searchQuery
	for _, a := range addrs {
		queries = append(queries, searchQuery{addr: a})
	}
	for _, blockOn := range addrs {
		requireSameSearch(t, tr, ref, queries, func(h hash.Hash) bool { return h == blockOn })
	}
}

func TestTableReaderSeekPrefix(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for _, count := range []int{0, 1, 2, 3, 4, 7, 8, 9, 100} {
		prefixes := make([]uint64, count)
		for i := range prefixes {
			prefixes[i] = uint64(rng.Intn(2 * count))
		}
		sort.Slice(prefixes, func(i, j int) bool { return prefixes[i] < prefixes[j] })
		tuples := make([]byte, count*prefixTupleSize)
		for i, p := range prefixes {
			binary.BigEndian.PutUint64(tuples[i*prefixTupleSize:], p)
		}
		for from := 0; from <= count; from++ {
			for prefix := uint64(0); prefix <= uint64(2*count+1); prefix++ {
				expected := from + sort.Search(count-from, func(i int) bool { return prefixes[from+i] >= prefix })
				require.EqualValues(t, expected, seekPrefix(tuples, uint32(count), uint32(from), prefix), "count %d from %d prefix %d", count, from, prefix)
			}
		}
	}
}

// A table which has nothing that was asked for must not cost allocations in
// proportion to the request. A walk over many tables is mostly this.
func TestTableReaderFindOffsetsMissAllocs(t *testing.T) {
	var addrs []hash.Hash
	for i := 0; i < 200; i++ {
		addrs = append(addrs, searchAddr(byte(i), 1))
	}
	tr, _ := searchTestReaders(t, addrs)
	var reqs []getRecord
	for i := 0; i < 200; i++ {
		h := searchAddr(byte(i), 2)
		reqs = append(reqs, getRecord{a: &h, prefix: h.Prefix()})
	}
	require.Zero(t, testing.AllocsPerRun(10, func() {
		ors, remaining, _, err := tr.findOffsets(reqs, nil)
		if len(ors) != 0 || !remaining || err != nil {
			panic("unexpected result")
		}
	}))
}

func BenchmarkTableReaderSearch(b *testing.B) {
	const tableSize = 200_000
	rng := rand.New(rand.NewSource(1))
	randHash := func() (h hash.Hash) {
		rng.Read(h[:])
		return h
	}
	addrs := make([]hash.Hash, tableSize)
	for i := range addrs {
		addrs[i] = randHash()
	}
	tr, ref := searchTestReaders(b, addrs)

	for _, c := range []struct {
		name          string
		queries, hits int
	}{
		{"Dense", tableSize, tableSize},
		{"Sparse", 20_000, 200},
		{"Miss", 20_000, 0},
		{"FewQueries", 16, 16},
	} {
		hashes := make(hash.HashSet, c.queries)
		for _, i := range rng.Perm(tableSize)[:c.hits] {
			hashes.Insert(addrs[i])
		}
		for len(hashes) < c.queries {
			hashes.Insert(randHash())
		}
		hasRecs, getRecs := toHasRecords(hashes), toGetRecords(hashes)

		type searcher interface {
			hasMany([]hasRecord, keeperF) (bool, gcBehavior, error)
			findOffsets([]getRecord, keeperF) (offsetRecSlice, bool, gcBehavior, error)
		}
		for _, impl := range []struct {
			name string
			searcher
		}{{"packed", tr}, {"reference", ref}} {
			b.Run(fmt.Sprintf("hasMany/%s/%s", c.name, impl.name), func(b *testing.B) {
				b.ReportAllocs()
				for n := 0; n < b.N; n++ {
					for i := range hasRecs {
						hasRecs[i].has = false
					}
					if _, _, err := impl.hasMany(hasRecs, nil); err != nil {
						b.Fatal(err)
					}
				}
			})
			b.Run(fmt.Sprintf("findOffsets/%s/%s", c.name, impl.name), func(b *testing.B) {
				b.ReportAllocs()
				for n := 0; n < b.N; n++ {
					for i := range getRecs {
						getRecs[i].found = false
					}
					ors, _, _, err := impl.findOffsets(getRecs, nil)
					if err != nil || len(ors) != c.hits {
						b.Fatal(err, len(ors))
					}
				}
			})
		}
	}
}
