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
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	dherrors "github.com/dolthub/dolt/go/libraries/utils/errors"
	"github.com/dolthub/dolt/go/store/blobstore"
	"github.com/dolthub/dolt/go/store/chunks"
	"github.com/dolthub/dolt/go/store/constants"
	"github.com/dolthub/dolt/go/store/hash"
)

type tableSpecsByAscendingCount []tableSpec

func (ts tableSpecsByAscendingCount) Len() int { return len(ts) }
func (ts tableSpecsByAscendingCount) Less(i, j int) bool {
	tsI, tsJ := ts[i], ts[j]
	if tsI.chunkCount == tsJ.chunkCount {
		return bytes.Compare(tsI.name[:], tsJ.name[:]) < 0
	}
	return tsI.chunkCount < tsJ.chunkCount
}
func (ts tableSpecsByAscendingCount) Swap(i, j int) { ts[i], ts[j] = ts[j], ts[i] }

func makeTestSrcs(t *testing.T, tableSizes []uint32, p tableFilePersister, mode testConjoinMode) (srcs chunkSources) {
	count := uint32(0)
	nextChunk := func() (chunk []byte) {
		chunk = make([]byte, 4)
		binary.BigEndian.PutUint32(chunk, count)
		count++
		return chunk
	}

	for i, s := range tableSizes {
		if mode == testConjoinModeArchive && i%2 == 0 {
			// In Archive mode, every other file is an archive.
			// We have to use CopyTableFile to get these in, instead of Persist().
			writer, err := NewArchiveStreamWriter(t.TempDir())
			require.NoError(t, err)
			defer writer.Remove()
			for i := uint32(0); i < s; i++ {
				c := nextChunk()
				_, err = writer.AddChunk(ChunkToCompressedChunk(chunks.NewChunk(c)))
				require.NoError(t, err)
			}
			_, name, err := writer.Finish()
			require.NoError(t, err)
			reader, err := writer.Reader()
			require.NoError(t, err)
			defer reader.Close()
			splitOffset, err := writer.ChunkDataLength()
			require.NoError(t, err)
			ph, err := p.CopyTableFile(t.Context(), reader, name, writer.FullLength(), splitOffset)
			require.NoError(t, err)
			defer ph.Close()
			h := hash.Parse(strings.TrimSuffix(name, ArchiveFileSuffix))
			cs, err := p.Open(t.Context(), h, s, openOpts{}, &Stats{})
			require.NoError(t, err)
			srcs = append(srcs, cs)
		} else {
			mt := newMemTable(testMemTableSize)
			for i := uint32(0); i < s; i++ {
				c := nextChunk()
				mt.addChunk(computeAddr(c), c)
			}
			cs, _, err := p.Persist(t.Context(), dherrors.FatalBehaviorError, mt, nil, nil, &Stats{})
			require.NoError(t, err)
			c, err := cs.clone()
			require.NoError(t, err)
			srcs = append(srcs, c)
			cs.close()
		}
	}
	return
}

// Makes a tableSet with len(tableSizes) upstream tables containing tableSizes[N] unique chunks
func makeTestTableSpecs(t *testing.T, tableSizes []uint32, p tableFilePersister, mode testConjoinMode) (specs []tableSpec) {
	for _, src := range makeTestSrcs(t, tableSizes, p, mode) {
		specs = append(specs, tableSpec{src.hash(), src.count()})
		err := src.close()
		require.NoError(t, err)
	}
	return
}

func TestConjoin(t *testing.T) {
	t.Run("fake table persister", func(t *testing.T) {
		t.Parallel()
		testConjoin(t, testConjoinModeTableFile, func(*testing.T) tableFilePersister {
			return newFakeTablePersister(&UnlimitedQuotaProvider{})
		})
	})
	t.Run("in-memory blobstore persister", func(t *testing.T) {
		t.Parallel()
		t.Run("table file", func(t *testing.T) {
			t.Parallel()
			testConjoin(t, testConjoinModeTableFile, func(*testing.T) tableFilePersister {
				return &blobstorePersister{
					bs:        blobstore.NewInMemoryBlobstore(""),
					blockSize: 4096,
					q:         &UnlimitedQuotaProvider{},
				}
			})
		})
		t.Run("archive", func(t *testing.T) {
			t.Parallel()
			testConjoin(t, testConjoinModeArchive, func(*testing.T) tableFilePersister {
				return &blobstorePersister{
					bs:        blobstore.NewInMemoryBlobstore(""),
					blockSize: 4096,
					q:         &UnlimitedQuotaProvider{},
				}
			})
		})
	})
	t.Run("local fs blobstore persister", func(t *testing.T) {
		t.Parallel()
		t.Run("table file", func(t *testing.T) {
			t.Parallel()
			testConjoin(t, testConjoinModeTableFile, func(*testing.T) tableFilePersister {
				return &blobstorePersister{
					bs:        blobstore.NewLocalBlobstore(t.TempDir()),
					blockSize: 4096,
					q:         &UnlimitedQuotaProvider{},
				}
			})
		})
		t.Run("archive", func(t *testing.T) {
			t.Parallel()
			testConjoin(t, testConjoinModeArchive, func(*testing.T) tableFilePersister {
				return &blobstorePersister{
					bs:        blobstore.NewLocalBlobstore(t.TempDir()),
					blockSize: 4096,
					q:         &UnlimitedQuotaProvider{},
				}
			})
		})
	})
}

type testConjoinMode int

const (
	testConjoinModeTableFile testConjoinMode = iota
	testConjoinModeArchive
)

func testConjoin(t *testing.T, mode testConjoinMode, factory func(t *testing.T) tableFilePersister) {
	setup := func(t *testing.T, lock hash.Hash, root hash.Hash, sizes []uint32) (fm *fakeManifest, p tableFilePersister, upstream manifestContents) {
		p = factory(t)
		fm = &fakeManifest{}
		fm.set(constants.FormatDoltString, lock, root, makeTestTableSpecs(t, sizes, p, mode), nil)
		var err error
		_, upstream, err = fm.ParseIfExists(context.Background(), nil, nil)
		require.NoError(t, err)
		return
	}

	// openTableSet returns a tableSet with every spec in |upstream| open,
	// which is the state a NomsBlockStore is in when it starts a conjoin.
	openTableSet := func(t *testing.T, p tableFilePersister, upstream manifestContents) *tableSet {
		t.Helper()
		ts := newTableSet(p, &UnlimitedQuotaProvider{})
		ts.upstream = make(chunkSourceSet)
		for _, spec := range upstream.specs {
			cs, err := p.Open(context.Background(), spec.name, spec.chunkCount, openOpts{}, &Stats{})
			require.NoError(t, err)
			ts.upstream[spec.name] = cs
		}
		t.Cleanup(func() {
			require.NoError(t, ts.close())
		})
		return ts
	}

	// Returns the chunk counts of the tables in ts.compacted & ts.upstream in ascending order
	getSortedSizes := func(specs []tableSpec) (sorted []uint32) {
		all := append([]tableSpec{}, specs...)
		sort.Sort(tableSpecsByAscendingCount(all))
		for _, ts := range all {
			sorted = append(sorted, ts.chunkCount)
		}
		return
	}

	assertContainAll := func(t *testing.T, p tableFilePersister, expect, actual []tableSpec) {
		stats := &Stats{}
		open := func(specs []tableSpec) (sources chunkSources) {
			for _, sp := range specs {
				cs, err := p.Open(context.Background(), sp.name, sp.chunkCount, openOpts{}, stats)
				if err != nil {
					require.NoError(t, err)
				}
				sources = append(sources, cs)
			}
			return
		}

		expectSrcs, actualSrcs := open(expect), open(actual)
		defer func() {
			for _, s := range expectSrcs {
				s.close()
			}
			for _, s := range actualSrcs {
				s.close()
			}
		}()

		ctx := t.Context()
		for _, src := range expectSrcs {
			err := extractAllChunks(ctx, src, func(rec extractRecord) {
				var ok bool
				for _, act := range actualSrcs {
					var err error
					ok, _, err = act.has(rec.a, nil)
					require.NoError(t, err)
					var buf []byte
					if ok {
						buf, _, err = act.get(ctx, rec.a, nil, stats)
						require.NoError(t, err)
						assert.Equal(t, rec.data, buf)
						break
					}
				}
				assert.True(t, ok)
			})
			require.NoError(t, err)
		}
	}

	// Compact some tables, interloper slips in a new table
	makeExtra := func(t *testing.T, p tableFilePersister) tableSpec {
		mt := newMemTable(testMemTableSize)
		data := []byte{0xde, 0xad}
		mt.addChunk(computeAddr(data), data)
		src, _, err := p.Persist(context.Background(), dherrors.FatalBehaviorError, mt, nil, nil, &Stats{})
		require.NoError(t, err)
		defer src.close()
		return tableSpec{src.hash(), src.count()}
	}

	tc := []struct {
		name        string
		maxTables   int
		precompact  []uint32
		postcompact []uint32
	}{
		{"uniform", 3, []uint32{1, 1, 1, 1, 1}, []uint32{5}},
		{"all but last", 3, []uint32{1, 1, 1, 1, 5}, []uint32{4, 5}},
		{"all", 2, []uint32{5, 5, 5}, []uint32{15}},
		{"first four", 4, []uint32{5, 6, 10, 11, 35, 64}, []uint32{32, 35, 64}},
		{"log, until max", 3, []uint32{1, 2, 4, 8, 16, 32, 64}, []uint32{31, 32, 64}},
		{"log, all", 2, []uint32{2, 3, 4, 8, 16, 32, 64}, []uint32{129}},
	}

	startLock, startRoot := computeAddr([]byte("lock")), hash.Of([]byte("root"))
	t.Run("Success", func(t *testing.T) {
		// Compact some tables, no one interrupts
		t.Parallel()
		for _, c := range tc {
			t.Run(c.name, func(t *testing.T) {
				fm, p, upstream := setup(t, startLock, startRoot, c.precompact)

				_, _, _, err := conjoin(context.Background(), dherrors.FatalBehaviorError, inlineConjoiner{maxTables: c.maxTables}, upstream, fm, p, openTableSet(t, p, upstream), &Stats{})
				require.NoError(t, err)
				exists, newUpstream, err := fm.ParseIfExists(context.Background(), &Stats{}, nil)
				require.NoError(t, err)
				assert.True(t, exists)
				assert.Equal(t, c.postcompact, getSortedSizes(newUpstream.specs))
				assertContainAll(t, p, upstream.specs, newUpstream.specs)
			})
		}
	})

	t.Run("Retry", func(t *testing.T) {
		t.Parallel()
		for _, c := range tc {
			t.Run(c.name, func(t *testing.T) {
				fm, p, upstream := setup(t, startLock, startRoot, c.precompact)

				newTable := makeExtra(t, p)
				u := updatePreemptManifest{fm, func() {
					specs := append([]tableSpec{}, upstream.specs...)
					fm.set(constants.FormatDoltString, computeAddr([]byte("lock2")), startRoot, append(specs, newTable), nil)
				}}
				_, _, _, err := conjoin(context.Background(), dherrors.FatalBehaviorError, inlineConjoiner{maxTables: c.maxTables}, upstream, u, p, openTableSet(t, p, upstream), &Stats{})
				require.NoError(t, err)
				exists, newUpstream, err := fm.ParseIfExists(context.Background(), &Stats{}, nil)
				require.NoError(t, err)
				assert.True(t, exists)
				assert.Equal(t, append([]uint32{1}, c.postcompact...), getSortedSizes(newUpstream.specs))
				assertContainAll(t, p, append(upstream.specs, newTable), newUpstream.specs)
			})
		}
	})

	t.Run("TablesDroppedUpstream", func(t *testing.T) {
		t.Parallel()
		// Interloper drops some compactees
		for _, c := range tc {
			t.Run(c.name, func(t *testing.T) {
				fm, p, upstream := setup(t, startLock, startRoot, c.precompact)

				u := updatePreemptManifest{fm, func() {
					fm.set(constants.FormatDoltString, computeAddr([]byte("lock2")), startRoot, upstream.specs[1:], nil)
				}}
				_, _, _, err := conjoin(context.Background(), dherrors.FatalBehaviorError, inlineConjoiner{maxTables: c.maxTables}, upstream, u, p, openTableSet(t, p, upstream), &Stats{})
				require.NoError(t, err)
				exists, newUpstream, err := fm.ParseIfExists(context.Background(), &Stats{}, nil)
				require.NoError(t, err)
				assert.True(t, exists)
				assert.Equal(t, c.precompact[1:], getSortedSizes(newUpstream.specs))
			})
		}
	})

	setupAppendix := func(t *testing.T, lock hash.Hash, root hash.Hash, specSizes, appendixSizes []uint32) (fm *fakeManifest, p tableFilePersister, upstream manifestContents) {
		p = factory(t)
		fm = &fakeManifest{}
		fm.set(constants.FormatDoltString, lock, root, makeTestTableSpecs(t, specSizes, p, mode), makeTestTableSpecs(t, appendixSizes, p, mode))

		var err error
		_, upstream, err = fm.ParseIfExists(context.Background(), nil, nil)
		require.NoError(t, err)

		return
	}

	tca := []struct {
		name        string
		maxTables   int
		appendix    []uint32
		precompact  []uint32
		postcompact []uint32
	}{
		{"uniform", 3, []uint32{1}, []uint32{1, 1, 1, 1, 1}, []uint32{1, 4}},
		{"all but last", 3, []uint32{2}, []uint32{2, 1, 1, 1, 1, 5}, []uint32{2, 4, 5}},
		{"all", 2, []uint32{1, 2, 3}, []uint32{1, 2, 3, 5, 5, 5}, []uint32{1, 2, 3, 15}},
		{"first four", 4, []uint32{8, 9, 10}, []uint32{8, 9, 10, 5, 6, 10, 11, 35, 64}, []uint32{8, 9, 10, 32, 35, 64}},
		{"log, until max", 3, nil, []uint32{1, 2, 4, 8, 16, 32, 64}, []uint32{31, 32, 64}},
		{"log, all", 2, []uint32{9, 10, 11, 12}, []uint32{9, 10, 11, 12, 2, 3, 4, 8, 16, 32, 64}, []uint32{9, 10, 11, 12, 129}},
	}

	t.Run("SuccessAppendix", func(t *testing.T) {
		t.Parallel()
		// Compact some tables, no one interrupts
		for _, c := range tca {
			t.Run(c.name, func(t *testing.T) {
				fm, p, upstream := setupAppendix(t, startLock, startRoot, c.precompact, c.appendix)

				_, _, _, err := conjoin(context.Background(), dherrors.FatalBehaviorError, inlineConjoiner{maxTables: c.maxTables}, upstream, fm, p, openTableSet(t, p, upstream), &Stats{})
				require.NoError(t, err)
				exists, newUpstream, err := fm.ParseIfExists(context.Background(), &Stats{}, nil)
				require.NoError(t, err)
				assert.True(t, exists)
				assert.Equal(t, c.postcompact, getSortedSizes(newUpstream.specs))
				assert.Equal(t, c.appendix, getSortedSizes(newUpstream.appendix))
				assertContainAll(t, p, upstream.specs, newUpstream.specs)
				assertContainAll(t, p, upstream.appendix, newUpstream.appendix)
			})
		}
	})

	t.Run("RetryAppendixSpecsChange", func(t *testing.T) {
		t.Parallel()
		for _, c := range tca {
			t.Run(c.name, func(t *testing.T) {
				fm, p, upstream := setupAppendix(t, startLock, startRoot, c.precompact, c.appendix)

				newTable := makeExtra(t, p)
				u := updatePreemptManifest{fm, func() {
					specs := append([]tableSpec{}, upstream.specs...)
					fm.set(constants.FormatDoltString, computeAddr([]byte("lock2")), startRoot, append(specs, newTable), upstream.appendix)
				}}

				_, _, _, err := conjoin(context.Background(), dherrors.FatalBehaviorError, inlineConjoiner{maxTables: c.maxTables}, upstream, u, p, openTableSet(t, p, upstream), &Stats{})
				require.NoError(t, err)
				exists, newUpstream, err := fm.ParseIfExists(context.Background(), &Stats{}, nil)
				require.NoError(t, err)
				assert.True(t, exists)
				assert.Equal(t, append([]uint32{1}, c.postcompact...), getSortedSizes(newUpstream.specs))
				assert.Equal(t, c.appendix, getSortedSizes(newUpstream.appendix))
				assertContainAll(t, p, append(upstream.specs, newTable), newUpstream.specs)
				assertContainAll(t, p, upstream.appendix, newUpstream.appendix)
			})
		}
	})

	t.Run("RetryAppendixAppendixChange", func(t *testing.T) {
		t.Parallel()
		for _, c := range tca {
			t.Run(c.name, func(t *testing.T) {
				fm, p, upstream := setupAppendix(t, startLock, startRoot, c.precompact, c.appendix)

				newTable := makeExtra(t, p)
				u := updatePreemptManifest{fm, func() {
					app := append([]tableSpec{}, upstream.appendix...)
					specs := append([]tableSpec{}, newTable)
					fm.set(constants.FormatDoltString, computeAddr([]byte("lock2")), startRoot, append(specs, upstream.specs...), append(app, newTable))
				}}

				_, _, _, err := conjoin(context.Background(), dherrors.FatalBehaviorError, inlineConjoiner{maxTables: c.maxTables}, upstream, u, p, openTableSet(t, p, upstream), &Stats{})
				require.NoError(t, err)
				exists, newUpstream, err := fm.ParseIfExists(context.Background(), &Stats{}, nil)
				require.NoError(t, err)
				assert.True(t, exists)
				if newUpstream.appendix != nil {
					assert.Equal(t, append([]uint32{1}, c.appendix...), getSortedSizes(newUpstream.appendix))
					assertContainAll(t, p, append(upstream.appendix, newTable), newUpstream.appendix)
				} else {
					assert.Equal(t, upstream.appendix, newUpstream.appendix)
				}
			})
		}
	})

	t.Run("TablesDroppedUpstreamAppendixSpecChanges", func(t *testing.T) {
		t.Parallel()
		// Interloper drops some compactees
		for _, c := range tca {
			t.Run(c.name, func(t *testing.T) {
				fm, p, upstream := setupAppendix(t, startLock, startRoot, c.precompact, c.appendix)

				u := updatePreemptManifest{fm, func() {
					fm.set(constants.FormatDoltString, computeAddr([]byte("lock2")), startRoot, upstream.specs[len(c.appendix)+1:], upstream.appendix[:])
				}}
				_, _, _, err := conjoin(context.Background(), dherrors.FatalBehaviorError, inlineConjoiner{maxTables: c.maxTables}, upstream, u, p, openTableSet(t, p, upstream), &Stats{})
				require.NoError(t, err)
				exists, newUpstream, err := fm.ParseIfExists(context.Background(), &Stats{}, nil)
				require.NoError(t, err)
				assert.True(t, exists)
				assert.Equal(t, c.precompact[len(c.appendix)+1:], getSortedSizes(newUpstream.specs))
				assert.Equal(t, c.appendix, getSortedSizes(newUpstream.appendix))
			})
		}
	})

	t.Run("TablesDroppedUpstreamAppendixAppendixChanges", func(t *testing.T) {
		t.Parallel()
		// Interloper drops some compactees
		for _, c := range tca {
			t.Run(c.name, func(t *testing.T) {
				fm, p, upstream := setupAppendix(t, startLock, startRoot, c.precompact, c.appendix)

				newTable := makeExtra(t, p)
				u := updatePreemptManifest{fm, func() {
					specs := append([]tableSpec{}, newTable)
					specs = append(specs, upstream.specs[len(c.appendix)+1:]...)
					fm.set(constants.FormatDoltString, computeAddr([]byte("lock2")), startRoot, specs, append([]tableSpec{}, newTable))
				}}

				_, _, _, err := conjoin(context.Background(), dherrors.FatalBehaviorError, inlineConjoiner{maxTables: c.maxTables}, upstream, u, p, openTableSet(t, p, upstream), &Stats{})
				require.NoError(t, err)
				exists, newUpstream, err := fm.ParseIfExists(context.Background(), &Stats{}, nil)
				require.NoError(t, err)
				assert.True(t, exists)
				assert.Equal(t, append([]uint32{1}, c.precompact[len(c.appendix)+1:]...), getSortedSizes(newUpstream.specs))
				assert.Equal(t, []uint32{1}, getSortedSizes(newUpstream.appendix))
			})
		}
	})

	t.Run("ReusesOpenSources", func(t *testing.T) {
		t.Parallel()
		fm, p, upstream := setup(t, startLock, startRoot, []uint32{1, 1, 1, 1, 1})
		tables := openTableSet(t, p, upstream)
		counting := &openCountingPersister{tableFilePersister: p}

		_, _, _, err := conjoin(context.Background(), dherrors.FatalBehaviorError, inlineConjoiner{maxTables: 3}, upstream, fm, counting, tables, &Stats{})
		require.NoError(t, err)
		// Every conjoinee is cloned out of |tables|, so none of them is opened.
		for _, spec := range upstream.specs {
			assert.NotContains(t, counting.opened(), spec.name)
		}

		exists, newUpstream, err := fm.ParseIfExists(context.Background(), &Stats{}, nil)
		require.NoError(t, err)
		assert.True(t, exists)
		assert.Equal(t, []uint32{5}, getSortedSizes(newUpstream.specs))
		assertContainAll(t, p, upstream.specs, newUpstream.specs)
	})

	t.Run("OpensUnopenedSources", func(t *testing.T) {
		t.Parallel()
		fm, p, upstream := setup(t, startLock, startRoot, []uint32{1, 1, 1, 1, 1})
		counting := &openCountingPersister{tableFilePersister: p}

		// An empty tableSet leaves every conjoinee to be opened.
		empty := newTableSet(p, &UnlimitedQuotaProvider{})
		_, _, _, err := conjoin(context.Background(), dherrors.FatalBehaviorError, inlineConjoiner{maxTables: 3}, upstream, fm, counting, empty, &Stats{})
		require.NoError(t, err)
		for _, spec := range upstream.specs {
			assert.Contains(t, counting.opened(), spec.name)
		}

		exists, newUpstream, err := fm.ParseIfExists(context.Background(), &Stats{}, nil)
		require.NoError(t, err)
		assert.True(t, exists)
		assert.Equal(t, []uint32{5}, getSortedSizes(newUpstream.specs))
		assertContainAll(t, p, upstream.specs, newUpstream.specs)
	})
}

// openCountingPersister records which table files were Open'd, so tests can
// assert that conjoin reuses the chunkSources a store already has open.
type openCountingPersister struct {
	tableFilePersister
	mu    sync.Mutex
	names hash.HashSet
}

func (p *openCountingPersister) Open(ctx context.Context, name hash.Hash, chunkCount uint32, opts openOpts, stats *Stats) (chunkSource, error) {
	p.mu.Lock()
	if p.names == nil {
		p.names = hash.NewHashSet()
	}
	p.names.Insert(name)
	p.mu.Unlock()
	return p.tableFilePersister.Open(ctx, name, chunkCount, opts, stats)
}

func (p *openCountingPersister) opened() hash.HashSet {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.names.Copy()
}

type updatePreemptManifest struct {
	manifest
	preUpdate func()
}

func (u updatePreemptManifest) Update(ctx context.Context, behavior dherrors.FatalBehavior, lastLock hash.Hash, newContents manifestContents, stats *Stats, writeHook func() error) (manifestContents, error) {
	if u.preUpdate != nil {
		u.preUpdate()
	}
	return u.manifest.Update(ctx, behavior, lastLock, newContents, stats, writeHook)
}

func specsWithCounts(counts ...uint32) []tableSpec {
	specs := make([]tableSpec, len(counts))
	for i, c := range counts {
		specs[i].chunkCount = c
		// Any distinct name will do.
		binary.BigEndian.PutUint32(specs[i].name[:], uint32(i)+1)
	}
	return specs
}

func repeatCount(count uint32, n int) []uint32 {
	res := make([]uint32, n)
	for i := range res {
		res[i] = count
	}
	return res
}

func sumChunks(specs []tableSpec) (sum uint64) {
	for _, s := range specs {
		sum += uint64(s.chunkCount)
	}
	return sum
}

// conjoinHistory feeds tables of |small| chunks to a store which starts out with
// |initial|, conjoining when the store would. It returns every set of tables
// which was conjoined, and what is left.
func conjoinHistory(t *testing.T, c inlineConjoiner, initial []tableSpec, small uint32, adds int) (conjoins [][]tableSpec, specs []tableSpec) {
	specs = append(specs, initial...)
	id := uint32(1 << 20)
	next := func(count uint32) tableSpec {
		s := tableSpec{chunkCount: count}
		binary.BigEndian.PutUint32(s.name[:], id)
		id++
		return s
	}
	for range adds {
		specs = append(specs, next(small))
		for len(specs) > c.maxTables {
			conjoinees, err := c.chooseConjoinees(specs)
			require.NoError(t, err)
			require.GreaterOrEqual(t, len(conjoinees), 2)
			conjoins = append(conjoins, conjoinees)
			gone := toSpecSet(conjoinees)
			var rest []tableSpec
			for _, s := range specs {
				if _, ok := gone[s.name]; !ok {
					rest = append(rest, s)
				}
			}
			specs = append(rest, next(uint32(sumChunks(conjoinees))))
		}
	}
	return conjoins, specs
}

func TestChooseConjoineesMaxChunks(t *testing.T) {
	const full, maxTables, maxChunks = 400_000, 64, 512_000

	// The store after a GC which rotated its output, then a long stretch of
	// small additions. The full tables must be left alone throughout.
	for _, numFull := range []int{16, 32} {
		t.Run(fmt.Sprintf("%dFullTables", numFull), func(t *testing.T) {
			initial := specsWithCounts(repeatCount(full, numFull)...)
			isFull := toSpecSet(initial)
			touched := func(conjoins [][]tableSpec) (n int, largest uint64) {
				for _, conjoinees := range conjoins {
					largest = max(largest, sumChunks(conjoinees))
					for _, s := range conjoinees {
						if _, ok := isFull[s.name]; ok {
							n++
						}
					}
				}
				return n, largest
			}

			conjoins, specs := conjoinHistory(t, inlineConjoiner{maxTables: maxTables, maxChunks: maxChunks}, initial, 2_000, 2_000)
			require.NotEmpty(t, conjoins)
			n, largest := touched(conjoins)
			require.Zero(t, n, "a full table was rewritten")
			require.LessOrEqual(t, largest, uint64(maxChunks))
			require.LessOrEqual(t, len(specs), maxTables)

			// The same history without a limit is what this is protecting from.
			conjoins, _ = conjoinHistory(t, inlineConjoiner{maxTables: maxTables}, initial, 2_000, 2_000)
			n, largest = touched(conjoins)
			require.Equal(t, numFull, n)
			require.Greater(t, largest, uint64(numFull*full))
		})
	}

	// A GC interrupted after adding its output leaves the store holding both
	// that and everything it was copied from.
	t.Run("InterruptedAdd", func(t *testing.T) {
		for _, old := range [][]uint32{
			append(repeatCount(full, 15), 123_456),
			{6_100_000},
		} {
			counts := append(append([]uint32{}, old...), append(repeatCount(full, 15), 234_567)...)
			conjoins, specs := conjoinHistory(t, inlineConjoiner{maxTables: maxTables, maxChunks: maxChunks}, specsWithCounts(counts...), 2_000, 1_000)
			require.NotEmpty(t, conjoins)
			for _, conjoinees := range conjoins {
				require.LessOrEqual(t, sumChunks(conjoinees), uint64(maxChunks))
			}
			require.LessOrEqual(t, len(specs), maxTables)
		}
	})

	t.Run("MaxTablesTakesPrecedence", func(t *testing.T) {
		c := inlineConjoiner{maxTables: maxTables, maxChunks: maxChunks}
		for _, numFull := range []int{maxTables - 1, maxTables, maxTables + 1, maxTables + 40} {
			conjoinees, err := c.chooseConjoinees(specsWithCounts(repeatCount(full, numFull)...))
			require.NoError(t, err)
			require.LessOrEqual(t, numFull-len(conjoinees)+1, maxTables)
			// It takes no more than it has to: two tables, or as many as it
			// takes to be left with maxTables.
			require.Len(t, conjoinees, max(2, numFull-maxTables+1))
		}
	})

	t.Run("CapBoundary", func(t *testing.T) {
		specs := specsWithCounts(3, 4, 5, 100)
		for _, tc := range []struct {
			maxChunks uint64
			expected  int
		}{{0, 3}, {13, 3}, {12, 3}, {11, 2}, {1, 2}} {
			conjoinees, err := inlineConjoiner{maxTables: 10, maxChunks: tc.maxChunks}.chooseConjoinees(specs)
			require.NoError(t, err)
			require.Len(t, conjoinees, tc.expected, "maxChunks %d", tc.maxChunks)
		}
	})

	t.Run("UnlimitedIsUnchanged", func(t *testing.T) {
		// How conjoinees were chosen before there was a limit.
		reference := func(maxTables int, upstream []tableSpec) []tableSpec {
			sorted := append([]tableSpec{}, upstream...)
			sort.Slice(sorted, func(i, j int) bool { return sorted[i].chunkCount < sorted[j].chunkCount })
			i := 2
			sum := sorted[0].chunkCount + sorted[1].chunkCount
			for i < len(sorted) {
				next := sorted[i].chunkCount
				if sum <= next {
					if len(sorted)-i < maxTables {
						break
					}
				}
				sum += next
				i++
			}
			return sorted[:i]
		}
		rng := rand.New(rand.NewSource(1))
		for range 5000 {
			counts := make([]uint32, 2+rng.Intn(20))
			for i := range counts {
				counts[i] = 1 + uint32(rng.Intn(1<<uint(1+rng.Intn(20))))
			}
			specs := specsWithCounts(counts...)
			c := inlineConjoiner{maxTables: 2 + rng.Intn(20)}
			conjoinees, err := c.chooseConjoinees(specs)
			require.NoError(t, err)
			require.Equal(t, reference(c.maxTables, specs), conjoinees)
		}
	})

	t.Run("SumDoesNotOverflow", func(t *testing.T) {
		// One file can hold no more than this many chunks, and neither a lack
		// of a limit, a higher one, nor having too many tables changes that.
		const most = math.MaxUint32
		const half, fifth = 1 << 31, most / 5
		for _, tc := range []struct {
			name     string
			counts   []uint32
			expected int
		}{
			{"PairFits", []uint32{half - 1, half}, 2},
			{"PairDoesNotFit", []uint32{half, half}, 0},
			{"LargestPair", []uint32{most, most}, 0},
			// 3e9 + 3e9 is about 1.7e9 in a uint32.
			{"PairWraps", []uint32{3_000_000_000, 3_000_000_000, 3_500_000_000}, 0},
			{"SmallestPairFits", []uint32{most, most, 1, 2}, 2},
			{"ThirdFits", []uint32{1_000_000_000, 1_200_000_000, most - 2_200_000_000}, 3},
			{"ThirdDoesNotFit", []uint32{1_000_000_000, 1_200_000_000, most - 2_200_000_000 + 1}, 2},
			{"FiveFit", repeatCount(fifth, 5), 5},
			// The sum of all five is 4 in a uint32.
			{"FiveDoNotFit", repeatCount(fifth+1, 5), 4},
			{"ManyDoNotFit", repeatCount(fifth+1, 50), 4},
		} {
			for _, maxTables := range []int{2, 10} {
				for _, maxChunks := range []uint64{0, most, 7_000_000_000, math.MaxUint64} {
					conjoinees, err := inlineConjoiner{maxTables: maxTables, maxChunks: maxChunks}.chooseConjoinees(specsWithCounts(tc.counts...))
					if tc.expected == 0 {
						require.ErrorIs(t, err, errConjoinTooLarge, tc.name)
						require.Empty(t, conjoinees, tc.name)
						continue
					}
					require.NoError(t, err, tc.name)
					require.Len(t, conjoinees, tc.expected, tc.name)
					require.LessOrEqual(t, sumChunks(conjoinees), uint64(most), tc.name)
				}
			}
		}
	})
}
