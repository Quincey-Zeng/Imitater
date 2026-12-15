package streamlet

import (
	"testing"

	"github.com/gitferry/bamboo/blockchain"
	"github.com/gitferry/bamboo/crypto"
	"github.com/gitferry/bamboo/election"
	"github.com/gitferry/bamboo/identity"
	"github.com/gitferry/bamboo/node"
	"github.com/gitferry/bamboo/pacemaker"
	"github.com/gitferry/bamboo/types"
	"github.com/stretchr/testify/require"
)

type streamletTestNode struct{ node.Node }

func (streamletTestNode) ID() identity.NodeID { return "1" }

func TestStreamletCommitRule(t *testing.T) {
	for _, test := range []struct {
		name       string
		views      []types.View
		commitView types.View
	}{
		{name: "one block", views: []types.View{1}},
		{name: "two blocks", views: []types.View{1, 2}},
		{name: "three consecutive views", views: []types.View{1, 2, 3}, commitView: 2},
		{name: "gap between views", views: []types.View{1, 2, 4}},
	} {
		t.Run(test.name, func(t *testing.T) {
			sl := NewStreamlet(streamletTestNode{}, pacemaker.NewPacemaker(4), election.NewRotation(4), nil, nil)
			parent := &blockchain.QC{BlockID: sl.forkChoice()}
			var expectedCommit *blockchain.Block
			for i, view := range test.views {
				id := crypto.Identifier{byte(i + 1)}
				block := &blockchain.Block{BlockHeader: blockchain.BlockHeader{
					ID:     id,
					View:   view,
					PrevID: parent.BlockID,
					QC:     parent,
				}}
				sl.bc.AddBlock(block)
				parent = &blockchain.QC{BlockID: id, View: view}
				require.NoError(t, sl.updateNotarizedChain(parent))
				if view == test.commitView {
					expectedCommit = block
				}
			}

			canCommit, block := sl.commitRule()
			require.Equal(t, expectedCommit != nil, canCommit)
			require.Same(t, expectedCommit, block)
			require.Equal(t, parent.BlockID, sl.forkChoice())
		})
	}
}
