package replica

import (
	"log"
	"sync"
	"testing"
	"time"

	"github.com/gitferry/bamboo/blockchain"
	"github.com/gitferry/bamboo/config"
	"github.com/gitferry/bamboo/crypto"
	"github.com/gitferry/bamboo/identity"
	"github.com/gitferry/bamboo/message"
	"github.com/gitferry/bamboo/node"
	"github.com/gitferry/bamboo/pacemaker"
)

func TestPickRandomNodes(t *testing.T) {
	n, d, index := 4, 1, 2
	test := 100
	for i := 0; i < test; i++ {
		pick := pickRandomNodes(n, d, index)
		log.Print(pick)
	}
}

type commitTestNode struct{ node.Node }

func (commitTestNode) ID() identity.NodeID { return "1" }

func TestDisBlockCommitAndReconstruction(t *testing.T) {
	memType := config.Configuration.MemType
	config.Configuration.MemType = "dis"
	t.Cleanup(func() { config.Configuration.MemType = memType })

	r := &Replica{
		Node:                     commitTestNode{},
		pm:                       pacemaker.NewPacemaker(4),
		pendingFinishedBlockMap:  make(map[crypto.Identifier]*blockchain.Block),
		pendingCommittedBlockMap: make(map[crypto.Identifier]struct{}),
	}
	var concurrent sync.WaitGroup
	for i := byte(0); i < 16; i++ {
		proposal := &blockchain.Proposal{BlockHeader: blockchain.BlockHeader{ID: crypto.Identifier{i}}}
		partial := blockchain.BuildBlock(proposal, &blockchain.Payload{})
		full := blockchain.BuildBlock(proposal, &blockchain.Payload{
			MicroblockList: []*blockchain.MicroBlock{{Txns: []*message.Transaction{{Timestamp: time.Now()}}}},
		})
		switch i {
		case 0:
			r.recordCommittedBlock(partial)
			r.finishDisBlock(full)
		case 1:
			r.finishDisBlock(full)
			r.recordCommittedBlock(partial)
		default:
			concurrent.Add(2)
			go func(block *blockchain.Block) {
				defer concurrent.Done()
				r.recordCommittedBlock(block)
			}(partial)
			go func(block *blockchain.Block) {
				defer concurrent.Done()
				r.finishDisBlock(block)
			}(full)
		}
	}
	concurrent.Wait()
	if r.committedNo != 16 || r.totalCommittedTx != 16 {
		t.Fatalf("committed %d blocks and %d transactions, want 16 of each", r.committedNo, r.totalCommittedTx)
	}
	if len(r.pendingFinishedBlockMap) != 0 || len(r.pendingCommittedBlockMap) != 0 {
		t.Fatal("committed blocks remain in the pending maps")
	}
}
