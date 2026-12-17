package blockchain

import (
	"fmt"
	"testing"
	"time"

	"github.com/gitferry/bamboo/crypto"
	"github.com/gitferry/bamboo/identity"
	"github.com/gitferry/bamboo/utils"
	"github.com/stretchr/testify/require"
)

func TestMicroBlock_AddSentNodes(t *testing.T) {
	mb := NewMicroblock(utils.IdentifierFixture(), nil)
	nodes := []identity.NodeID{"5", "6"}
	mb.AddSentNodes(nodes)
	require.Equal(t, nodes, mb.FindSentNodes())
}

func TestProposalHashScheme(t *testing.T) {
	parentID := crypto.Identifier{7}
	p := &Proposal{
		BlockHeader: BlockHeader{
			View:     3,
			QC:       &QC{Leader: "2", View: 2, BlockID: parentID},
			Proposer: "1",
			PrevID:   parentID,
		},
		HashList: []crypto.Identifier{{13}},
	}
	t.Cleanup(func() { require.NoError(t, crypto.SetIDHashScheme(crypto.SHA3_256)) })
	// Each digest was generated with OpenSSL from the same serialized proposal.
	for _, test := range []struct{ scheme, id string }{
		{crypto.SHA3_256, "993aa540738256e5fa3bd68a289cbb77bcac6ca8b213010e4fb2c4183e9834f4"},
		{crypto.SM3, "feb78a0e5af269dc87f681ca00e8eaffd2a3644c3788fd3271a759459bcad6f7"},
		{crypto.LegacyKeccak256, "f54c47a69492c94089e682a30711f8c3c48f8336be1fd2f95de46dc839e34454"},
		{"legacy-keccak-256", "f54c47a69492c94089e682a30711f8c3c48f8336be1fd2f95de46dc839e34454"},
	} {
		t.Run(test.scheme, func(t *testing.T) {
			require.NoError(t, crypto.SetIDHashScheme(test.scheme))
			require.Equal(t, test.id, fmt.Sprintf("%x", p.hash()))
		})
	}
}

func TestProposalCommitDelay(t *testing.T) {
	proposedAt := time.Unix(100, 0)
	for _, tt := range []struct {
		name        string
		proposedAt  time.Time
		committedAt time.Time
		hasPayload  bool
		wantSample  bool
	}{
		{"nonempty proposal", proposedAt, proposedAt.Add(250 * time.Millisecond), true, true},
		{"empty proposal", proposedAt, proposedAt.Add(time.Second), false, false},
		{"pending commit", proposedAt, time.Time{}, true, false},
		{"missing proposal timestamp", time.Time{}, proposedAt, true, false},
		{"clock skew", proposedAt, proposedAt.Add(-time.Millisecond), true, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			block := &Block{
				BlockHeader:            BlockHeader{Timestamp: tt.proposedAt},
				committedAt:            tt.committedAt,
				hasProposedMicroblocks: tt.hasPayload,
			}
			delay, sampled := block.ProposalCommitDelay()
			require.Equal(t, tt.wantSample, sampled)
			if tt.wantSample {
				require.Equal(t, 250*time.Millisecond, delay)
			}
		})
	}
}
