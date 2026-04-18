package consensus

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	cstypes "github.com/cometbft/cometbft/consensus/types"
	cmtmath "github.com/cometbft/cometbft/libs/math"
	cmtpubsub "github.com/cometbft/cometbft/libs/pubsub"
	cmtproto "github.com/cometbft/cometbft/proto/tendermint/types"
	"github.com/cometbft/cometbft/types"
)

func subscribeBuffered(eventBus *types.EventBus, q cmtpubsub.Query, capacity int) <-chan cmtpubsub.Message {
	sub, err := eventBus.SubscribeUnbuffered(context.Background(), testSubscriber, q)
	if err != nil {
		panic(err)
	}

	ch := make(chan cmtpubsub.Message, capacity)
	go func() {
		for msg := range sub.Out() {
			ch <- msg
		}
	}()
	return ch
}

func subscribeBufferedToVoter(cs *State, addr []byte, capacity int) <-chan cmtpubsub.Message {
	sub, err := cs.eventBus.SubscribeUnbuffered(context.Background(), testSubscriber, types.EventQueryVote)
	if err != nil {
		panic(err)
	}

	ch := make(chan cmtpubsub.Message, capacity)
	go func() {
		for msg := range sub.Out() {
			vote := msg.Data().(types.EventDataVote)
			if string(vote.Vote.ValidatorAddress) == string(addr) {
				ch <- msg
			}
		}
	}()
	return ch
}

func cleanupSemanticState(tb testing.TB, cs *State) {
	tb.Helper()

	if cs.IsRunning() {
		require.NoError(tb, cs.Stop())
		cs.Wait()
	}
	require.NoError(tb, cs.eventBus.Stop())
	require.NoError(tb, os.RemoveAll(cs.config.RootDir))
}

func setupProposalMajorityPrevoteScenario(tb testing.TB) (*State, *types.Vote, <-chan cmtpubsub.Message) {
	tb.Helper()

	cs, vss := randState(4)
	vs2, vs3 := vss[1], vss[2]
	height, round := cs.Height, cs.Round
	pv0, err := vss[0].GetPubKey()
	require.NoError(tb, err)

	voteCh := subscribeBufferedToVoter(cs, pv0.Address(), 8)
	proposalCh := subscribe(cs.eventBus, types.EventQueryCompleteProposal)
	newRoundCh := subscribe(cs.eventBus, types.EventQueryNewRound)

	startTestRound(cs, height, round)
	ensureNewRound(newRoundCh, height, round)
	ensureNewProposal(proposalCh, height, round)
	ensurePrevote(voteCh, height, round)

	rs := cs.GetRoundState()
	blockHash := rs.ProposalBlock.Hash()
	blockParts := rs.ProposalBlockParts.Header()

	added, err := cs.addVote(signVote(vs2, cmtproto.PrevoteType, blockHash, blockParts, false), "")
	require.NoError(tb, err)
	require.True(tb, added)

	return cs, signVote(vs3, cmtproto.PrevoteType, blockHash, blockParts, false), voteCh
}

func setupProposalMajorityPrecommitScenario(tb testing.TB) (*State, *types.Vote) {
	tb.Helper()

	cs, vss := randState(4)
	vs2, vs3, vs4 := vss[1], vss[2], vss[3]
	height, round := cs.Height, cs.Round
	pv0, err := vss[0].GetPubKey()
	require.NoError(tb, err)

	voteCh := subscribeBufferedToVoter(cs, pv0.Address(), 16)
	proposalCh := subscribe(cs.eventBus, types.EventQueryCompleteProposal)
	newRoundCh := subscribe(cs.eventBus, types.EventQueryNewRound)

	startTestRound(cs, height, round)
	ensureNewRound(newRoundCh, height, round)
	ensureNewProposal(proposalCh, height, round)
	ensurePrevote(voteCh, height, round)

	rs := cs.GetRoundState()
	blockHash := rs.ProposalBlock.Hash()
	blockParts := rs.ProposalBlockParts.Header()

	added, err := cs.addVote(signVote(vs2, cmtproto.PrevoteType, blockHash, blockParts, false), "")
	require.NoError(tb, err)
	require.True(tb, added)

	added, err = cs.addVote(signVote(vs3, cmtproto.PrevoteType, blockHash, blockParts, false), "")
	require.NoError(tb, err)
	require.True(tb, added)

	ensurePrecommit(voteCh, height, round)

	added, err = cs.addVote(signVote(vs2, cmtproto.PrecommitType, blockHash, blockParts, true), "")
	require.NoError(tb, err)
	require.True(tb, added)

	return cs, signVote(vs4, cmtproto.PrecommitType, blockHash, blockParts, true)
}

func setupProposalCompletionCurrentRoundPolkaScenario(tb testing.TB) (*State, int64, int32, *BlockPartMessage) {
	tb.Helper()

	cs, vss := randState(4)
	height, round := cs.Height, int32(1)
	incrementRound(vss[1:]...)
	cs.enterNewRound(height, round)

	cs.mtx.Lock()
	block, err := cs.createProposalBlock(context.Background())
	require.NoError(tb, err)
	validRound := cs.ValidRound
	chainID := cs.state.ChainID
	cs.mtx.Unlock()
	blockParts, err := block.MakePartSet(types.BlockPartSizeBytes)
	require.NoError(tb, err)

	proposal := types.NewProposal(height, round, validRound, types.BlockID{Hash: block.Hash(), PartSetHeader: blockParts.Header()})
	propProto := proposal.ToProto()
	require.NoError(tb, vss[1].SignProposal(chainID, propProto))
	proposal.Signature = propProto.Signature

	require.NoError(tb, cs.defaultSetProposal(proposal))

	blockHash := block.Hash()
	partHeader := blockParts.Header()
	for _, vs := range vss[1:] {
		added, err := cs.addVote(signVote(vs, cmtproto.PrevoteType, blockHash, partHeader, false), "")
		require.NoError(tb, err)
		require.True(tb, added)
	}

	for i := 0; i < int(blockParts.Total())-1; i++ {
		added, err := cs.addProposalBlockPart(&BlockPartMessage{Height: height, Round: round, Part: blockParts.GetPart(i)}, "some peer")
		require.NoError(tb, err)
		require.True(tb, added)
	}

	return cs, height, round, &BlockPartMessage{
		Height: height,
		Round:  round,
		Part:   blockParts.GetPart(int(blockParts.Total()) - 1),
	}
}

func setupEnterProposeCurrentRoundPolkaScenario(tb testing.TB) (*State, int64, int32) {
	tb.Helper()

	cs, vss := randState(4)
	height, round := cs.Height, int32(1)

	incrementRound(vss[1:]...)

	validators := cs.Validators.Copy()
	validators.IncrementProposerPriority(cmtmath.SafeSubInt32(round, cs.Round))
	cs.Validators = validators
	cs.updateRoundStep(round, cstypes.RoundStepNewRound)
	cs.Votes.SetRound(cmtmath.SafeAddInt32(round, 1))
	cs.TriggeredTimeoutPrecommit = false
	cs.Proposal = nil
	cs.ProposalBlock = nil
	cs.ProposalBlockParts = nil

	cs.mtx.Lock()
	block, err := cs.createProposalBlock(context.Background())
	require.NoError(tb, err)
	validRound := cs.ValidRound
	chainID := cs.state.ChainID
	cs.mtx.Unlock()
	blockParts, err := block.MakePartSet(types.BlockPartSizeBytes)
	require.NoError(tb, err)

	proposal := types.NewProposal(height, round, validRound, types.BlockID{Hash: block.Hash(), PartSetHeader: blockParts.Header()})
	propProto := proposal.ToProto()
	require.NoError(tb, vss[1].SignProposal(chainID, propProto))
	proposal.Signature = propProto.Signature

	require.NoError(tb, cs.defaultSetProposal(proposal))
	for i := 0; i < int(blockParts.Total()); i++ {
		added, err := cs.addProposalBlockPart(&BlockPartMessage{Height: height, Round: round, Part: blockParts.GetPart(i)}, "some peer")
		require.NoError(tb, err)
		require.True(tb, added)
	}

	blockHash := block.Hash()
	partHeader := blockParts.Header()
	for _, vs := range vss[1:] {
		added, err := cs.addVote(signVote(vs, cmtproto.PrevoteType, blockHash, partHeader, false), "")
		require.NoError(tb, err)
		require.True(tb, added)
	}

	return cs, height, round
}

func setupRoundSkipBufferedProposalPolkaScenario(tb testing.TB, futureRound int32) (*State, *types.Proposal, *types.PartSet, *types.Vote) {
	tb.Helper()

	cs, vss := randState(4)
	height := cs.Height

	for i := int32(0); i < futureRound; i++ {
		incrementRound(vss[1:]...)
	}

	cs.mtx.Lock()
	block, err := cs.createProposalBlock(context.Background())
	require.NoError(tb, err)
	validRound := cs.ValidRound
	chainID := cs.state.ChainID
	cs.mtx.Unlock()
	blockParts, err := block.MakePartSet(types.BlockPartSizeBytes)
	require.NoError(tb, err)

	proposal := types.NewProposal(height, futureRound, validRound, types.BlockID{Hash: block.Hash(), PartSetHeader: blockParts.Header()})
	propProto := proposal.ToProto()
	require.NoError(tb, vss[int(futureRound)%len(vss)].SignProposal(chainID, propProto))
	proposal.Signature = propProto.Signature

	cs.handleMsg(msgInfo{&ProposalMessage{proposal}, ""})
	for i := 0; i < int(blockParts.Total()); i++ {
		cs.handleMsg(msgInfo{&BlockPartMessage{Height: height, Round: futureRound, Part: blockParts.GetPart(i)}, ""})
	}

	blockHash := block.Hash()
	partHeader := blockParts.Header()
	for _, vs := range vss[1:3] {
		added, err := cs.addVote(signVote(vs, cmtproto.PrevoteType, blockHash, partHeader, false), "")
		require.NoError(tb, err)
		require.True(tb, added)
	}

	return cs, proposal, blockParts, signVote(vss[3], cmtproto.PrevoteType, blockHash, partHeader, false)
}

func TestProposalBackedPrevoteMajoritySkipsPrevoteWait(t *testing.T) {
	cs, finalVote, voteCh := setupProposalMajorityPrevoteScenario(t)
	defer cleanupSemanticState(t, cs)

	added, err := cs.addVote(finalVote, "")
	require.NoError(t, err)
	require.True(t, added)

	rs := cs.GetRoundState()
	require.Equal(t, cstypes.RoundStepPrecommit, rs.Step)
	ensurePrecommit(voteCh, rs.Height, rs.Round)
}

func TestProposalBackedPrecommitMajoritySkipsPrecommitWait(t *testing.T) {
	cs, finalVote := setupProposalMajorityPrecommitScenario(t)
	height := cs.Height
	defer cleanupSemanticState(t, cs)

	added, err := cs.addVote(finalVote, "")
	require.NoError(t, err)
	require.True(t, added)

	rs := cs.GetRoundState()
	require.NotEqual(t, cstypes.RoundStepPrecommitWait, rs.Step)
	require.True(t, rs.Height > height || rs.Step == cstypes.RoundStepCommit)
}

func TestProposalCompletionCurrentRoundPolkaSkipsPrevoteStep(t *testing.T) {
	cs, height, _, finalPart := setupProposalCompletionCurrentRoundPolkaScenario(t)
	defer cleanupSemanticState(t, cs)

	added, err := cs.addProposalBlockPart(finalPart, "some peer")
	require.NoError(t, err)
	require.True(t, added)

	cs.handleCompleteProposal(height)

	rs := cs.GetRoundState()
	require.Equal(t, cstypes.RoundStepPrecommit, rs.Step)
}

func TestEnterProposeCurrentRoundPolkaSkipsPrevoteStep(t *testing.T) {
	cs, height, round := setupEnterProposeCurrentRoundPolkaScenario(t)
	defer cleanupSemanticState(t, cs)

	cs.enterPropose(height, round)

	rs := cs.GetRoundState()
	require.Equal(t, cstypes.RoundStepPrecommit, rs.Step)
}

func TestRoundSkipBufferedProposalPolkaSkipsPrevoteStep(t *testing.T) {
	cs, _, _, finalVote := setupRoundSkipBufferedProposalPolkaScenario(t, 1)
	defer cleanupSemanticState(t, cs)

	added, err := cs.addVote(finalVote, "")
	require.NoError(t, err)
	require.True(t, added)

	rs := cs.GetRoundState()
	require.Equal(t, int32(1), rs.Round)
	require.Equal(t, cstypes.RoundStepPrecommit, rs.Step)
}

func TestFutureRoundBufferedProposalPolkaSkipsPrevoteStep(t *testing.T) {
	cs, _, _, finalVote := setupRoundSkipBufferedProposalPolkaScenario(t, 2)
	defer cleanupSemanticState(t, cs)

	added, err := cs.addVote(finalVote, "")
	require.NoError(t, err)
	require.True(t, added)

	rs := cs.GetRoundState()
	require.Equal(t, int32(2), rs.Round)
	require.Equal(t, cstypes.RoundStepPrecommit, rs.Step)
}

func BenchmarkStateProposalMajorityPrevoteFastPath(b *testing.B) {
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		cs, finalVote, _ := setupProposalMajorityPrevoteScenario(b)
		b.StartTimer()

		added, err := cs.addVote(finalVote, "")
		rs := cs.GetRoundState()
		if rs.Step == cstypes.RoundStepPrevoteWait {
			cs.handleTimeout(timeoutInfo{Height: rs.Height, Round: rs.Round, Step: cstypes.RoundStepPrevoteWait}, *rs)
		}

		b.StopTimer()
		require.NoError(b, err)
		require.True(b, added)
		cleanupSemanticState(b, cs)
	}
}

func BenchmarkStateHandleCompleteProposalCurrentRoundPolkaFastPath(b *testing.B) {
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		cs, height, _, finalPart := setupProposalCompletionCurrentRoundPolkaScenario(b)
		b.StartTimer()

		added, err := cs.addProposalBlockPart(finalPart, "some peer")
		require.NoError(b, err)
		require.True(b, added)

		cs.handleCompleteProposal(height)
		if cs.GetRoundState().Step == cstypes.RoundStepPrevote {
			select {
			case mi := <-cs.internalMsgQueue:
				cs.handleMsg(mi)
			default:
			}
		}

		b.StopTimer()
		require.Equal(b, cstypes.RoundStepPrecommit, cs.GetRoundState().Step)
		cleanupSemanticState(b, cs)
	}
}

func BenchmarkStateEnterProposeCurrentRoundPolkaFastPath(b *testing.B) {
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		cs, height, round := setupEnterProposeCurrentRoundPolkaScenario(b)
		b.StartTimer()

		cs.enterPropose(height, round)
		if cs.GetRoundState().Step == cstypes.RoundStepPrevote {
			select {
			case mi := <-cs.internalMsgQueue:
				cs.handleMsg(mi)
			default:
			}
		}

		b.StopTimer()
		require.Equal(b, cstypes.RoundStepPrecommit, cs.GetRoundState().Step)
		cleanupSemanticState(b, cs)
	}
}

func BenchmarkStateRoundSkipBufferedProposalPolkaFastPath(b *testing.B) {
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		cs, proposal, blockParts, finalVote := setupRoundSkipBufferedProposalPolkaScenario(b, 1)
		b.StartTimer()

		added, err := cs.addVote(finalVote, "")
		require.NoError(b, err)
		require.True(b, added)

		if cs.GetRoundState().Step != cstypes.RoundStepPrecommit {
			cs.handleMsg(msgInfo{&ProposalMessage{proposal}, ""})
			for partIndex := 0; partIndex < int(blockParts.Total()); partIndex++ {
				cs.handleMsg(msgInfo{&BlockPartMessage{Height: proposal.Height, Round: proposal.Round, Part: blockParts.GetPart(partIndex)}, ""})
			}
		}

		b.StopTimer()
		require.Equal(b, cstypes.RoundStepPrecommit, cs.GetRoundState().Step)
		cleanupSemanticState(b, cs)
	}
}

func BenchmarkStateFutureRoundBufferedProposalPolkaFastPath(b *testing.B) {
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		cs, proposal, blockParts, finalVote := setupRoundSkipBufferedProposalPolkaScenario(b, 2)
		b.StartTimer()

		added, err := cs.addVote(finalVote, "")
		require.NoError(b, err)
		require.True(b, added)

		if cs.GetRoundState().Step != cstypes.RoundStepPrecommit {
			cs.handleMsg(msgInfo{&ProposalMessage{proposal}, ""})
			for partIndex := 0; partIndex < int(blockParts.Total()); partIndex++ {
				cs.handleMsg(msgInfo{&BlockPartMessage{Height: proposal.Height, Round: proposal.Round, Part: blockParts.GetPart(partIndex)}, ""})
			}
		}

		b.StopTimer()
		require.Equal(b, cstypes.RoundStepPrecommit, cs.GetRoundState().Step)
		cleanupSemanticState(b, cs)
	}
}

func BenchmarkStateProposalMajorityPrecommitFastPath(b *testing.B) {
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		cs, finalVote := setupProposalMajorityPrecommitScenario(b)
		b.StartTimer()

		added, err := cs.addVote(finalVote, "")
		rs := cs.GetRoundState()
		if rs.Step == cstypes.RoundStepPrecommitWait {
			cs.handleTimeout(timeoutInfo{Height: rs.Height, Round: rs.Round, Step: cstypes.RoundStepPrecommitWait}, *rs)
		}

		b.StopTimer()
		require.NoError(b, err)
		require.True(b, added)
		cleanupSemanticState(b, cs)
	}
}
