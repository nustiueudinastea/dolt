package types

import (
	"testing"

	fb "github.com/dolthub/flatbuffers/v23/go"
	"github.com/stretchr/testify/require"

	"github.com/nustiueudinastea/dolt/go/gen/fb/serial"
	"github.com/nustiueudinastea/dolt/go/store/hash"
)

func TestWorkingSetWalkAddrsIncludesMergePreHeadAndRebaseTargets(t *testing.T) {
	workAddr := hash.Of([]byte("working-root"))
	stagedAddr := hash.Of([]byte("staged-root"))
	preMergeWork := hash.Of([]byte("pre-merge-working"))
	fromCommit := hash.Of([]byte("merge-from-commit"))
	preMergeHead := hash.Of([]byte("pre-merge-head-commit"))
	preRebaseWork := hash.Of([]byte("pre-rebase-working"))
	ontoCommit := hash.Of([]byte("rebase-onto-commit"))

	b := fb.NewBuilder(512)
	pmwOff := b.CreateByteVector(preMergeWork[:])
	fcOff := b.CreateByteVector(fromCommit[:])
	pmhOff := b.CreateByteVector(preMergeHead[:])
	serial.MergeStateStart(b)
	serial.MergeStateAddPreWorkingRootAddr(b, pmwOff)
	serial.MergeStateAddFromCommitAddr(b, fcOff)
	serial.MergeStateAddPreMergeHeadCommitAddr(b, pmhOff)
	msOff := serial.MergeStateEnd(b)

	prwOff := b.CreateByteVector(preRebaseWork[:])
	brOff := b.CreateByteVector([]byte("main"))
	ocOff := b.CreateByteVector(ontoCommit[:])
	serial.RebaseStateStart(b)
	serial.RebaseStateAddPreWorkingRootAddr(b, prwOff)
	serial.RebaseStateAddBranch(b, brOff)
	serial.RebaseStateAddOntoCommitAddr(b, ocOff)
	rsOff := serial.RebaseStateEnd(b)

	wOff := b.CreateByteVector(workAddr[:])
	sOff := b.CreateByteVector(stagedAddr[:])
	serial.WorkingSetStart(b)
	serial.WorkingSetAddWorkingRootAddr(b, wOff)
	serial.WorkingSetAddStagedRootAddr(b, sOff)
	serial.WorkingSetAddMergeState(b, msOff)
	serial.WorkingSetAddRebaseState(b, rsOff)
	sm := SerialMessage(serial.FinishMessage(b, serial.WorkingSetEnd(b), []byte(serial.WorkingSetFileID)))

	var got []hash.Hash
	err := sm.WalkAddrs(Format_DOLT, func(h hash.Hash) error {
		got = append(got, h)
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, []hash.Hash{
		workAddr,
		stagedAddr,
		preMergeWork,
		fromCommit,
		preMergeHead,
		preRebaseWork,
		ontoCommit,
	}, got)
}
