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
	"errors"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	dherrors "github.com/nustiueudinastea/dolt/go/libraries/utils/errors"
	"github.com/nustiueudinastea/dolt/go/store/blobstore"
	"github.com/nustiueudinastea/dolt/go/store/chunks"
	"github.com/nustiueudinastea/dolt/go/store/constants"
	"github.com/nustiueudinastea/dolt/go/store/hash"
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
			conjoinees, err := c.chooseConjoinees(specs, nil)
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
			conjoinees, err := c.chooseConjoinees(specsWithCounts(repeatCount(full, numFull)...), nil)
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
			conjoinees, err := inlineConjoiner{maxTables: 10, maxChunks: tc.maxChunks}.chooseConjoinees(specs, nil)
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
			conjoinees, err := c.chooseConjoinees(specs, nil)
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
					conjoinees, err := inlineConjoiner{maxTables: maxTables, maxChunks: maxChunks}.chooseConjoinees(specsWithCounts(tc.counts...), nil)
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

// Archives cannot hold as many chunks as table files, and a conjoin which goes
// over that has to fail before it replaces anything. That goes for one somebody
// asked for as well as for one the store starts by itself, but the latter must
// not get in the way of the commit which triggered it.
func TestConjoinArchiveLimitsMaxChunks(t *testing.T) {
	if math.MaxInt == math.MaxInt32 || maxAllocSize == math.MaxUint32 {
		t.Skip("these indexes do not fit in memory at all")
	}
	ctx := context.Background()
	type counts struct{ chunks, byteSpans uint32 }

	for _, c := range []struct {
		name     string
		archives []counts
		// Whether to conjoin them with a table file of one chunk.
		withTable bool
		fits      bool
	}{
		{"MostChunks", []counts{{math.MaxInt32 - 1, 2}, {1, 2}}, false, true},
		{"TooManyChunks", []counts{{math.MaxInt32, 2}, {1, 2}}, false, false},
		{"MostSpans", []counts{{2, math.MaxUint32 - 2}, {2, 1}}, false, true},
		{"TooManySpans", []counts{{2, math.MaxUint32 - 1}, {2, 1}}, false, false},
		{"MostChunksWithTable", []counts{{math.MaxInt32 - 1, 2}}, true, true},
		{"TooManyChunksWithTable", []counts{{math.MaxInt32, 2}}, true, false},
		{"MostSpansWithTable", []counts{{2, math.MaxUint32 - 2}}, true, true},
		{"TooManySpansWithTable", []counts{{2, math.MaxUint32 - 1}}, true, false},
	} {
		for _, automatic := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/automatic=%t", c.name, automatic), func(t *testing.T) {
				dir := makeInitializedLocalDir(t)
				q := newRefusingQuota()
				st, err := newLocalStore(ctx, constants.FormatDoltString, dir, defaultMemTableSize, noopConjoiner{}, q, false)
				require.NoError(t, err)
				root := chunks.NewChunk([]byte("root"))
				require.NoError(t, st.Put(ctx, root, noopGetAddrs))
				ok, err := st.Commit(ctx, root.Hash(), hash.Hash{})
				require.NoError(t, err)
				require.True(t, ok)
				require.Len(t, st.upstream.specs, 1)

				var ids []hash.Hash
				if c.withTable {
					ids = append(ids, st.upstream.specs[0].name)
				}
				updates := make(map[hash.Hash]uint32)
				for i := range c.archives {
					ta := buildValidateTestArchive(t, 3+i)
					require.NoError(t, os.WriteFile(filepath.Join(dir, ta.name.String()+ArchiveFileSuffix), ta.data, 0o600))
					updates[ta.name] = ta.chunkCount
					ids = append(ids, ta.name)
				}
				_, err = st.UpdateManifest(ctx, updates)
				require.NoError(t, err)

				// Make the open archives claim to be larger than they are.
				st.mu.Lock()
				var numChunks, numSpans uint64
				if c.withTable {
					numChunks, numSpans = 1, 1
				}
				for i, id := range ids[len(ids)-len(c.archives):] {
					footer := &st.tables.upstream[id].(*archiveChunkSource).aRdr.footer
					footer.chunkCount, footer.byteSpanCount = c.archives[i].chunks, c.archives[i].byteSpans
					numChunks += uint64(footer.chunkCount)
					numSpans += uint64(footer.byteSpanCount)
				}
				st.mu.Unlock()
				before := tableFilesIn(t, dir)

				if automatic {
					st.conjoiner = &specificFilesConjoiner{targetStorageIds: ids}
					next := chunks.NewChunk([]byte("next"))
					require.NoError(t, st.Put(ctx, next, noopGetAddrs))
					ok, err = st.Commit(ctx, next.Hash(), root.Hash())
					require.NoError(t, err)
					require.True(t, ok)
					waitConjoinIdle(t, st)
				} else {
					_, err = st.ConjoinTableFiles(ctx, ids)
					require.Error(t, err)
				}

				require.EqualValues(t, 1, st.conjoinFailed.Load())
				if c.fits {
					// As far as it can get in a test.
					require.Contains(t, st.lastConjoinErr, errLargeAlloc.Error())
					require.Equal(t, []int{int(numSpans*uint64(byteSpanSize) + numChunks*uint64(stagedChunkRefSize))}, q.refused)
				} else {
					require.Contains(t, st.lastConjoinErr, errConjoinTooLarge.Error())
					require.Empty(t, q.refused)
				}

				after := tableFilesIn(t, dir)
				specs := toSpecSet(st.upstream.specs)
				for h := range before {
					require.True(t, after.Has(h), "lost a table file")
				}
				for _, id := range ids {
					require.Contains(t, specs, id)
				}
				require.Len(t, after, len(specs), "left something behind")
				require.NoError(t, st.Close())
				require.Zero(t, q.Usage())
			})
		}
	}
}

// tablesOfSize returns specs for tables which have to hold |sizes|, and a tableSet
// with the archives among them open.
func tablesOfSize(sizes []conjoinSize) ([]tableSpec, *tableSet) {
	specs := make([]tableSpec, len(sizes))
	tables := &tableSet{upstream: make(chunkSourceSet)}
	for i, s := range sizes {
		specs[i] = specsWithCounts(uint32(s.chunks))[0]
		binary.BigEndian.PutUint32(specs[i].name[:], uint32(i)+1)
		if s.archive {
			tables.upstream[specs[i].name] = countedArchive(uint32(s.chunks), uint32(s.byteSpans)).source
		}
	}
	return specs, tables
}

// Which tables fit in one file depends on whether there is an archive among them.
// Choosing some which do not is not just a conjoin which fails. The same ones are
// chosen again the next time, and nothing is ever conjoined.
func TestChooseConjoineesArchiveLimits(t *testing.T) {
	const million = 1_000_000
	table := func(chunks uint64) conjoinSize { return conjoinSize{chunks, chunks, false} }
	archive := func(chunks, byteSpans uint64) conjoinSize { return conjoinSize{chunks, byteSpans, true} }
	small := func(n int, large ...conjoinSize) []conjoinSize {
		for range n {
			large = append(large, table(1))
		}
		return large
	}
	sumSizes := func(sizes []conjoinSize) (sum conjoinSize) {
		for _, s := range sizes {
			sum = sum.plus(s)
		}
		return sum
	}
	choose := func(t *testing.T, c inlineConjoiner, sizes []conjoinSize) ([]conjoinSize, error) {
		t.Helper()
		specs, tables := tablesOfSize(sizes)
		conjoinees, err := c.chooseConjoinees(specs, tables)
		if err != nil {
			require.ErrorIs(t, err, errConjoinTooLarge)
			require.Empty(t, conjoinees)
			return nil, err
		}
		require.GreaterOrEqual(t, len(conjoinees), 2)
		require.Len(t, toSpecSet(conjoinees), len(conjoinees), "chose a table twice")
		var chosen []conjoinSize
		for _, s := range conjoinees {
			chosen = append(chosen, sizes[binary.BigEndian.Uint32(s.name[:])-1])
		}
		require.True(t, sumSizes(chosen).fits(), "%v", chosen)
		return chosen, nil
	}

	big := archive(800*million, 801*million)
	for _, n := range []int{0, 1, 2, 100, 1000} {
		t.Run(fmt.Sprintf("ThreeLargeArchives/%dSmall", n), func(t *testing.T) {
			chosen, err := choose(t, inlineConjoiner{maxTables: 2}, small(n, big, big, big))
			require.NoError(t, err)
			require.Equal(t, append(small(n), big, big), chosen)
		})
	}

	most, mostSpans := archive(math.MaxInt32, 1), archive(1, math.MaxUint32-1)
	for _, c := range []struct {
		name     string
		sizes    []conjoinSize
		expected []conjoinSize
	}{
		{"Exact", []conjoinSize{archive(math.MaxInt32-2, 5), table(2)}, []conjoinSize{table(2), archive(math.MaxInt32-2, 5)}},
		{"OneTooMany", []conjoinSize{archive(math.MaxInt32-1, 5), table(2)}, nil},
		{"ExactSpans", []conjoinSize{archive(5, math.MaxUint32-3), table(2)}, []conjoinSize{table(2), archive(5, math.MaxUint32-3)}},
		{"OneSpanTooMany", []conjoinSize{archive(5, math.MaxUint32-2), table(2)}, nil},
		{"FullArchive", small(3, most), small(3)},
		// This one sorts before all the others.
		{"FullArchiveWithFewChunks", []conjoinSize{mostSpans, table(2), table(3)}, []conjoinSize{table(2), table(3)}},
		// Table files on their own can still have twice as many chunks.
		{"TablesPastArchive", []conjoinSize{table(1500 * million), archive(1000*million, 5), table(1500 * million)}, []conjoinSize{table(1500 * million), table(1500 * million)}},
		{"NothingFits", []conjoinSize{archive(1200*million, 5), archive(1200*million, 5), table(1200 * million)}, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			for _, maxChunks := range []uint64{0, 1, math.MaxUint64} {
				chosen, err := choose(t, inlineConjoiner{maxTables: 2, maxChunks: maxChunks}, c.sizes)
				require.Equal(t, c.expected == nil, err != nil)
				if maxChunks != 1 {
					require.Equal(t, c.expected, chosen)
				}
			}
		})
	}

	// If any two tables fit together, there is something to conjoin.
	t.Run("Random", func(t *testing.T) {
		rng := rand.New(rand.NewSource(1))
		impossible := 0
		for range 5000 {
			sizes := make([]conjoinSize, 2+rng.Intn(6))
			for i := range sizes {
				sizes[i] = table(1 + uint64(rng.Int63n(1<<uint(1+rng.Intn(32))-1)))
				if rng.Intn(2) == 0 {
					sizes[i] = archive(1+uint64(rng.Int63n(math.MaxInt32)), 1+uint64(rng.Int63n(math.MaxUint32-1)))
				}
			}
			possible := false
			for i := range sizes {
				for _, other := range sizes[i+1:] {
					possible = possible || sizes[i].plus(other).fits()
				}
			}
			_, err := choose(t, inlineConjoiner{maxTables: 2 + rng.Intn(5)}, sizes)
			require.Equal(t, possible, err == nil, "%v", sizes)
			if !possible {
				impossible++
			}
		}
		require.Positive(t, impossible)
	})
}

// claimingPersister conjoins archives which claim to be larger than they are. It
// makes sure that this could be done if they were, and then conjoins what is there.
type claimingPersister struct {
	*fsTablePersister

	mu sync.Mutex
	// What an archive claims, and what it really has.
	claims, actual map[hash.Hash]conjoinSize
}

func (p *claimingPersister) setSizes(srcs chunkSources, sizes map[hash.Hash]conjoinSize) {
	for _, src := range srcs {
		if arc, ok := src.(*archiveChunkSource); ok {
			sz := sizes[src.hash()]
			arc.aRdr.footer.chunkCount, arc.aRdr.footer.byteSpanCount = uint32(sz.chunks), uint32(sz.byteSpans)
		}
	}
}

func (p *claimingPersister) ConjoinAll(ctx context.Context, behavior dherrors.FatalBehavior, sources chunkSources, stats *Stats) (chunkSource, cleanupFunc, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	var claimed conjoinSize
	for _, src := range sources {
		claimed = claimed.plus(conjoinSizeOf(tableSpec{src.hash(), src.count()}, &tableSet{upstream: chunkSourceSet{src.hash(): src}}))
	}
	if _, err := planRangeCopyConjoin(ctx, sources, newRefusingQuota(), stats); claimed.chunks > 1<<30 && !errors.Is(err, errLargeAlloc) {
		return nil, nil, fmt.Errorf("cannot conjoin %d chunks: %w", claimed.chunks, err)
	}

	p.setSizes(sources, p.actual)
	src, cleanup, err := p.fsTablePersister.ConjoinAll(ctx, behavior, sources, stats)
	if err != nil {
		return nil, nil, err
	}
	if arc, ok := src.(*archiveChunkSource); ok {
		p.claims[src.hash()] = claimed
		p.actual[src.hash()] = conjoinSize{uint64(arc.aRdr.footer.chunkCount), uint64(arc.aRdr.footer.byteSpanCount), true}
	}
	return src, cleanup, nil
}

// A store with three archives, any two of which can be conjoined but not all of
// them, has to keep the number of its tables down like any other.
func TestInlineConjoinerLargeArchivesMakeProgress(t *testing.T) {
	if math.MaxInt == math.MaxInt32 || maxAllocSize == math.MaxUint32 {
		t.Skip("these indexes do not fit in memory at all")
	}
	ctx := context.Background()
	const maxTables, large = 2, 800_000_000

	dir := makeInitializedLocalDir(t)
	q := NewUnlimitedMemQuotaProvider()
	st, err := newLocalStore(ctx, constants.FormatDoltString, dir, defaultMemTableSize, noopConjoiner{}, q, false)
	require.NoError(t, err)

	p := &claimingPersister{
		fsTablePersister: st.persister.(*fsTablePersister),
		claims:           make(map[hash.Hash]conjoinSize),
		actual:           make(map[hash.Hash]conjoinSize),
	}
	contents := make(map[hash.Hash][]byte)
	updates := make(map[hash.Hash]uint32)
	for i := range 3 {
		ta := buildValidateTestArchive(t, 3+i)
		require.NoError(t, os.WriteFile(filepath.Join(dir, ta.name.String()+ArchiveFileSuffix), ta.data, 0o600))
		updates[ta.name] = ta.chunkCount
		p.actual[ta.name] = conjoinSize{uint64(ta.chunkCount), uint64(ta.byteSpanCount), true}
		p.claims[ta.name] = conjoinSize{large, large + 1, true}

		ar, err := ta.open(t, openOpts{})
		require.NoError(t, err)
		for j := range ta.chunkCount {
			h := reconstructHashFromPrefixAndSuffix(ar.indexReader.getPrefix(j), ar.indexReader.getSuffix(j))
			contents[h], err = ar.get(ctx, h, &Stats{})
			require.NoError(t, err)
		}
		require.NoError(t, ar.close())
	}
	_, err = st.UpdateManifest(ctx, updates)
	require.NoError(t, err)

	claim := func() {
		st.mu.Lock()
		defer st.mu.Unlock()
		p.mu.Lock()
		defer p.mu.Unlock()
		for _, src := range st.tables.upstream {
			p.setSizes(chunkSources{src}, p.claims)
		}
	}
	claim()
	st.persister = p
	st.conjoiner = inlineConjoiner{maxTables: maxTables}

	const adds = 8
	for i := range adds {
		_, written := addSingleTableWithChunks(t, ctx, st, fmt.Sprintf("small-%d", i), 1)
		mergeChunkMaps(contents, written)
		waitConjoinIdle(t, st)
		claim()
		require.Empty(t, st.lastConjoinErr)
		require.Zero(t, st.ConjoinStats().Failed)
		require.EqualValues(t, i+1, st.ConjoinStats().Completed)
		// The conjoin starts before the new table is added.
		require.LessOrEqual(t, len(st.upstream.specs), maxTables+1)
	}
	var claimed []uint64
	for _, spec := range st.upstream.specs {
		if sz, ok := p.claims[spec.name]; ok {
			claimed = append(claimed, sz.chunks)
		} else {
			claimed = append(claimed, uint64(spec.chunkCount))
		}
	}
	require.ElementsMatch(t, []uint64{2 * large, large + adds - 1, 1}, claimed)

	require.NoError(t, st.Close())
	require.Zero(t, q.Usage())
	verifyAllChunksReadable(t, ctx, dir, contents)
}
