package replica

import (
	"encoding/gob"
	"fmt"
	"math/rand"
	"sync"
	"time"

	"github.com/gitferry/bamboo/crypto"
	"github.com/gitferry/bamboo/limiter"
	"github.com/gitferry/bamboo/utils"
	"github.com/kelindar/bitmap"

	"go.uber.org/atomic"

	"github.com/gitferry/bamboo/blockchain"
	"github.com/gitferry/bamboo/config"
	"github.com/gitferry/bamboo/db"
	"github.com/gitferry/bamboo/election"
	"github.com/gitferry/bamboo/hotstuff"
	"github.com/gitferry/bamboo/identity"
	"github.com/gitferry/bamboo/log"
	"github.com/gitferry/bamboo/mempool"
	"github.com/gitferry/bamboo/message"
	"github.com/gitferry/bamboo/node"
	"github.com/gitferry/bamboo/pacemaker"
	"github.com/gitferry/bamboo/types"
)

type Replica struct {
	node.Node
	Safety
	election.Election
	sm mempool.SharedMempool
	pm *pacemaker.Pacemaker
	//estimator       *Estimator
	start           chan bool // signal to start the node
	isStarted       atomic.Bool
	isByz           bool
	committedBlocks chan *blockchain.Block
	forkedBlocks    chan *blockchain.Block
	eventChan       chan interface{}
	stateMu         sync.Mutex // protects replica state shared by message handlers and consensus events
	commitMu        sync.Mutex // protects DisMem commit coordination and commitment statistics

	// highPriorityChan chan interface{}
	// lowPriorityChan  chan interface{}
	// syncSocket       socket.Socket
	/* for monitoring node statistics */
	thrus                     string
	lastViewTime              time.Time
	startTime                 time.Time
	tmpTime                   time.Time
	voteStart                 time.Time
	lastDisseminationTime     time.Time
	totalCreateDuration       time.Duration
	totalProcessDuration      time.Duration
	totalProposeDuration      time.Duration
	totalDisseminationTime    time.Duration
	totalDelay                time.Duration
	totalProposalCommitMS     float64
	proposalCommitSamples     int
	totalRoundTime            time.Duration
	totalVoteTime             time.Duration
	totalSlowDisemminationDur time.Duration
	disseminationInterval     time.Duration
	intervalChange            time.Duration
	totalSlowMBs              int
	totalBlockSize            int
	totalMicroblocks          int
	totalProposedMBs          int
	missingMicroblocks        int
	receivedNo                int
	roundNo                   int
	voteNo                    int
	totalCommittedTx          int
	latencyNo                 int
	proposedNo                int
	processedNo               int
	committedNo               int
	totalHops                 int
	totalCommittedMBs         int
	totalRedundantMBs         int
	txNoInMB                  int
	disperseCount             int
	totalBroadcast            int
	totalDecodedMB            int
	totalBroadcastMB          atomic.Int32
	broadcastMBChunkChan      chan *blockchain.MBChunk
	tmpMicroBlockCheckMap     map[crypto.Identifier]struct{}
	missingCounts             map[identity.NodeID]int
	pendingBlockMap           map[crypto.Identifier]*blockchain.PendingBlock
	pendingFinishedBlockMap   map[crypto.Identifier]*blockchain.Block
	pendingCommittedBlockMap  map[crypto.Identifier]struct{}
	missingMBs                map[crypto.Identifier]crypto.Identifier // microblock hash to proposal hash
	receivedMBs               map[crypto.Identifier]struct{}
	selfMBChan                chan blockchain.MicroBlock
	otherMBChan               chan blockchain.MicroBlock
	limiter                   *limiter.Bucket
	mbSentNodes               map[crypto.Identifier]bitmap.Bitmap
	nodesNumber               int
}

// NewReplica creates a new replica instance
func NewReplica(id identity.NodeID, alg string, isByz bool) (*Replica, error) {
	// log.Debugf("new replica")
	r := &Replica{nodesNumber: config.Configuration.N()}
	if config.Configuration.MemType == "dis" {
		sm, err := mempool.NewDisMem(id, r.nodesNumber)
		if err != nil {
			return nil, err
		}
		r.sm = sm
		r.Node = node.NewSyncNode(id, isByz)
	} else {
		r.Node = node.NewNode(id, isByz)
	}
	if isByz {
		log.Infof("[%v] is Byzantine", r.ID())
	}
	if config.GetConfig().Master == "0" {
		r.Election = election.NewRotation(config.GetConfig().N())
	} else {
		r.Election = election.NewStatic(config.GetConfig().Master)
	}
	r.isByz = isByz
	r.pm = pacemaker.NewPacemaker(config.GetConfig().N())
	//r.estimator = NewEstimator()
	r.start = make(chan bool)
	r.eventChan = make(chan interface{})
	// r.highPriorityChan = make(chan interface{}, 1024)
	// r.lowPriorityChan = make(chan interface{}, 1024)
	// r.syncSocket = socket.NewSocket(id, config.Configuration.Addrs)
	r.committedBlocks = make(chan *blockchain.Block, 100)
	r.forkedBlocks = make(chan *blockchain.Block, 100)
	r.pendingBlockMap = make(map[crypto.Identifier]*blockchain.PendingBlock)
	r.pendingFinishedBlockMap = make(map[crypto.Identifier]*blockchain.Block)
	r.pendingCommittedBlockMap = make(map[crypto.Identifier]struct{})
	r.tmpMicroBlockCheckMap = make(map[crypto.Identifier]struct{})
	r.missingMBs = make(map[crypto.Identifier]crypto.Identifier)
	r.receivedMBs = make(map[crypto.Identifier]struct{})
	r.missingCounts = make(map[identity.NodeID]int)
	r.selfMBChan = make(chan blockchain.MicroBlock, 1024)
	r.otherMBChan = make(chan blockchain.MicroBlock, 1024)
	r.mbSentNodes = make(map[crypto.Identifier]bitmap.Bitmap)
	r.limiter = limiter.NewBucket(time.Duration(config.Configuration.FillInterval)*time.Millisecond, int64(config.Configuration.Capacity))
	r.disperseCount = 0
	r.totalDecodedMB = 0
	r.broadcastMBChunkChan = make(chan *blockchain.MBChunk, 100)
	r.disseminationInterval = time.Millisecond * 5
	// r.intervalChange		= 1000*100
	r.intervalChange = time.Millisecond * 1
	r.lastDisseminationTime = time.Now()
	memType := config.GetConfig().MemType
	switch memType {
	case "naive":
		r.sm = mempool.NewNaiveMem()
	//case "time":
	//	r.sm = mempool.NewTimemem()
	case "ack":
		r.sm = mempool.NewAckMem()
	}
	r.Register(blockchain.Proposal{}, r.HandleProposal)
	r.Register(blockchain.MicroBlock{}, r.HandleMicroblock)
	r.Register(blockchain.MBChunk{}, r.HandleMBChunk)
	r.Register(blockchain.Vote{}, r.HandleVote)
	r.Register(pacemaker.TMO{}, r.HandleTmo)
	r.Register(message.Transaction{}, r.handleTxn)
	r.Register(message.Query{}, r.handleQuery)
	r.Register(message.MissingMBRequest{}, r.HandleMissingMBRequest)
	r.Register(blockchain.Ack{}, r.HandleAck)
	gob.Register(blockchain.Proposal{})
	gob.Register(blockchain.MicroBlock{})
	gob.Register(blockchain.MBChunk{})
	gob.Register(message.Transaction{})
	gob.Register(db.Command{})
	gob.Register(blockchain.Vote{})
	gob.Register(pacemaker.TC{})
	gob.Register(pacemaker.TMO{})
	gob.Register(message.MissingMBRequest{})
	gob.Register(blockchain.Ack{})

	// Is there a better way to reduce the number of parameters?
	switch alg {
	case "hotstuff":
		r.Safety = hotstuff.NewHotStuff(r.Node, r.pm, r.Election, r.committedBlocks, r.forkedBlocks)
	//case "tchs":
	//	r.Safety = tchs.NewTchs(r.Node, r.pm, r.Election, r.committedBlocks, r.forkedBlocks)
	//case "streamlet":
	//	r.Safety = streamlet.NewStreamlet(r.Node, r.pm, r.Election, r.committedBlocks, r.forkedBlocks)
	//case "lbft":
	//	r.Safety = lbft.NewLbft(r.Node, r.pm, r.Election, r.committedBlocks, r.forkedBlocks)
	//case "fasthotstuff":
	//	r.Safety = fhs.NewFhs(r.Node, r.pm, r.Election, r.committedBlocks, r.forkedBlocks)
	default:
		r.Safety = hotstuff.NewHotStuff(r.Node, r.pm, r.Election, r.committedBlocks, r.forkedBlocks)
	}
	return r, nil
}

/* Message Handlers */

// HandleProposal handles proposals from the leader
// it first checks if the referred microblocks exist in the mempool
// and requests the missing ones
func (r *Replica) HandleProposal(proposal blockchain.Proposal) {
	r.stateMu.Lock()
	block := r.handleProposal(proposal)
	r.stateMu.Unlock()
	if block != nil {
		r.eventChan <- *block
	}
}

func (r *Replica) handleProposal(proposal blockchain.Proposal) *blockchain.Block {
	r.receivedNo++
	r.startSignal()
	r.totalProposeDuration += time.Now().Sub(proposal.Timestamp)
	// log.Debugf("[%v] received a proposal from %v, containing %v microblocks, view is %v, id: %x, prevID: %x", r.ID(), proposal.Proposer, len(proposal.HashList), proposal.View, proposal.ID, proposal.PrevID)
	//if config.Configuration.MemType == "time" {
	//	ack := message.Ack{
	//		SentTime: proposal.Timestamp,
	//		AckTime:  time.Now(),
	//		Receiver: r.ID(),
	//		ID:       proposal.ID,
	//		Type:     "p",
	//	}
	//	r.Send(proposal.Proposer, ack)
	//}

	r.totalBlockSize += len(proposal.HashList)
	for _, hash := range proposal.HashList {
		delete(r.tmpMicroBlockCheckMap, hash)
		r.totalBroadcast++
		if _, ok := proposal.Sigs[hash][r.ID()]; ok {
			r.broadcastMBChunk(hash)
		}
	}
	log.Debugf("len(proposal.HashList) is %v r.totalBlocksize is %v", len(proposal.HashList), r.totalBlockSize)
	pendingBlock := r.sm.FillProposal(&proposal)
	if config.Configuration.MemType == "ack" {
		if !r.verifySigs(pendingBlock.Payload.SigMap) {
			log.Warningf("[%v] received an block %x with invalid sigs for microblocks", r.ID(), proposal.ID)
		}
	}
	if config.Configuration.MemType == "dis" {
		if !r.verifySigs(pendingBlock.Payload.SigMap) {
			log.Warningf("[%v] received an block %x with invalid sigs for microblocks", r.ID(), proposal.ID)
		}
	}
	block := pendingBlock.CompleteBlock()
	if block != nil {
		// log.Debugf("[%v] a block is ready, view: %v, id: %x", r.ID(), proposal.View, proposal.ID)
		if config.Configuration.MemType == "dis" {
			r.finishDisBlock(block)
		}
		return block
	}
	r.pendingBlockMap[proposal.ID] = pendingBlock
	// log.Debugf("[%v] %v microblocks are missing in id: %x", r.ID(), pendingBlock.MissingCount(), proposal.ID)
	for _, mbid := range pendingBlock.MissingMBList() {
		r.missingMBs[mbid] = proposal.ID
		// log.Debugf("[%v] a microblock is missing, id: %x", r.ID(), mbid)
	}
	if config.Configuration.MemType == "ack" || config.Configuration.MemType == "dis" {
		return blockchain.BuildBlock(pendingBlock.Proposal, pendingBlock.Payload)
	}
	missingRequest := message.MissingMBRequest{
		RequesterID:   r.ID(),
		ProposalID:    proposal.ID,
		MissingMBList: pendingBlock.MissingMBList(),
	}
	// log.Debugf("send missingRequest")
	r.Send(proposal.Proposer, missingRequest)
	return nil
}

// HandleMicroblock handles microblocks from replicas
// it first checks if the relevant proposal is pending
// if so, tries to complete the block
func (r *Replica) HandleMicroblock(mb blockchain.MicroBlock) {
	r.stateMu.Lock()
	block := r.handleMicroblock(mb)
	r.stateMu.Unlock()
	if block != nil {
		r.eventChan <- *block
	}
}

func (r *Replica) handleMicroblock(mb blockchain.MicroBlock) *blockchain.Block {
	r.startSignal()
	// gossip
	//if a quorum of acks is not reached, gossip the microblock
	go func(mb blockchain.MicroBlock) {
		if config.Configuration.Gossip == true && !mb.IsRequested && r.ID() != config.Configuration.Master {
			mb.Hops++
			if mb.Hops <= config.Configuration.R {
				r.otherMBChan <- mb
			}
		}
	}(mb)
	// 若这个mb是由其他人委任分发的，则帮忙分发。
	if config.Configuration.LoadBalance && mb.IsForward {
		mb.IsForward = false
		r.Broadcast(mb)
		return nil
	}
	_, ok := r.receivedMBs[mb.Hash]
	if ok {
		r.totalRedundantMBs++
		return nil
	}
	defer r.kickOff()
	r.totalDisseminationTime += time.Now().Sub(mb.Timestamp)
	if mb.Sender.Node() <= config.Configuration.SlowNo {
		r.totalSlowDisemminationDur += time.Now().Sub(mb.Timestamp)
		r.totalSlowMBs++
	}
	r.receivedMBs[mb.Hash] = struct{}{}
	r.totalMicroblocks++
	mb.FutureTimestamp = time.Now()

	//log.Debugf("[%v] received a microblock, id: %x", r.ID(), mb.Hash)
	proposalID, exists := r.missingMBs[mb.Hash]
	if exists {
		// log.Debugf("[%v] a missing mb for proposal is found", r.ID())
		pd, exists := r.pendingBlockMap[proposalID]
		if exists {
			// log.Debugf("[%v] received a microblock %x for pending proposal %x", r.ID(), mb.Hash, proposalID)
			r.missingMicroblocks++
			block := pd.AddMicroblock(&mb)
			delete(r.missingMBs, mb.Hash)
			if block != nil {
				// log.Debugf("[%v] a block is ready, view: %v, id: %x", r.ID(), pd.Proposal.View, pd.Proposal.ID)
				delete(r.pendingBlockMap, proposalID)
				if config.Configuration.Gossip == true && config.Configuration.MemType == "ack" {
					return nil
				}
				return block
			}
		}
	} else {
		err := r.sm.AddMicroblock(&mb)
		if err != nil {
			log.Errorf("[%v] can not add a microblock, id: %x", r.ID(), mb.Hash)
		}
		// ack
		if !mb.IsRequested && config.Configuration.MemType == "ack" {
			//if config.Configuration.MemType == "time" {
			//	r.Send(mb.Sender, ack)
			//} else {
			//	r.Broadcast(ack)
			//}
			leader := r.GetCurrentLeader()
			ack := blockchain.MakeAck(r.ID(), mb.Hash)
			if leader != r.ID() {
				r.Send(leader, blockchain.MakeAck(r.ID(), mb.Hash))
			} else {
				r.processAcks(ack)
			}
		}
	}
	return nil
}

// TODO 如果发现在保存的MBChunk里已有，则重新触发broadcast，chunkid对应节点编号,广播掉
// 处理收到MB-Dis消息
func (r *Replica) HandleMBChunk(mbc blockchain.MBChunk) {
	r.stateMu.Lock()
	defer r.stateMu.Unlock()
	mb, err := r.sm.AddMicroBlockChunk(&mbc)
	if err != nil {
		log.Warningf("[%v] cannot accept microblock shard: %v", r.ID(), err)
		return
	}
	r.startSignal()
	if mbc.Index == r.ID() {
		r.Send(mbc.Sender, blockchain.MakeAck(r.ID(), mbc.MicroBlockHash))
	}
	// 这个kickOff是做什么的，有什么用，需要一定放在这里吗
	// 事实表明，一定得放在这里。反正在ABCD里面靠这一行来启动
	defer r.kickOff()
	if mb == nil {
		return
	}
	//这一步似乎可以去掉，totalredunant的统计似乎没有作用。
	_, ok := r.receivedMBs[mb.Hash]
	if ok {
		r.totalRedundantMBs++
		return
	}

	//这个的计算似乎也没有意义，考虑去掉
	r.totalDisseminationTime += time.Now().Sub(mb.Timestamp)
	//todo:这里这个sender字段，在原先的版本是不为空的，但是在rscode的版本社会i空的，导致这里会出错。
	// if mb.Sender.Node() <= config.Configuration.SlowNo {
	// 	r.totalSlowDisemminationDur += time.Now().Sub(mb.Timestamp)
	// 	r.totalSlowMBs++
	// }
	r.receivedMBs[mb.Hash] = struct{}{}
	r.totalMicroblocks++
	mb.FutureTimestamp = time.Now()
	r.totalDecodedMB++
	// log.Debugf("[%v] finished a microblock, id: %x", r.ID(), mb.Hash)
	//如果已有某个proposal包含了这个microblock，那就填充到这个pendinglock中去。
	proposalID, exists := r.missingMBs[mb.Hash]
	if exists {
		// log.Debugf("[%v] a missing mb for proposal is found", r.ID())
		pd, exists := r.pendingBlockMap[proposalID]
		if exists {
			// log.Debugf("[%v] received a microblock %x for pending proposal %x", r.ID(), mb.Hash, proposalID)
			r.missingMicroblocks++
			block := pd.AddMicroblock(mb)
			delete(r.missingMBs, mb.Hash)
			//如果这个pendinglock被填充满了，那就可以commit？
			if block != nil {
				// log.Debugf("[%v] a block is ready, view: %v, id: %x", r.ID(), pd.Proposal.View, pd.Proposal.ID)
				delete(r.pendingBlockMap, proposalID)
				r.finishDisBlock(block)
			}
		}
	} else {
		r.sm.AddMicroblock(mb)
		// err := r.sm.AddMicroblock(mb)
		// if err != nil {
		// 	log.Errorf("[%v] can not add a microblock, id: %x", r.ID(), mb.Hash)
		// }

	}
}

func (r *Replica) HandleMissingMBRequest(mbr message.MissingMBRequest) {
	r.stateMu.Lock()
	defer r.stateMu.Unlock()
	// log.Debugf("[%v] %d missing microblocks request is received from %v, missing mbs are:", r.ID(), len(mbr.MissingMBList), mbr.RequesterID)
	r.missingCounts[mbr.RequesterID] += len(mbr.MissingMBList)
	for _, mbid := range mbr.MissingMBList {
		found, mb := r.sm.FindMicroblock(mbid)
		// log.Debugf("[%v] id: %x", r.ID(), mbid)
		if found {
			requested := *mb
			requested.IsRequested = true
			r.Send(mbr.RequesterID, &requested)
		} else {
			log.Errorf("[%v] a requested microblock is not found in mempool, id: %x", r.ID(), mbid)
		}
	}
}

func (r *Replica) HandleVote(vote blockchain.Vote) {
	// log.Debugf("[%v] received a vote frm %v, blockID is %x", r.ID(), vote.Voter, vote.BlockID)
	if vote.View < r.pm.GetCurView() {
		//log.Warningf("[%v] received a vote has lower view", r.ID())
		return
	}
	r.stateMu.Lock()
	r.totalVoteTime += time.Now().Sub(vote.Timestamp)
	r.voteNo++
	r.stateMu.Unlock()
	//r.startSignal()
	//log.Debugf("[%v] received a vote frm %v, blockID is %x", r.ID(), vote.Voter, vote.BlockID)
	r.eventChan <- vote
}

func (r *Replica) HandleTmo(tmo pacemaker.TMO) {
	// log.Debugf("[%v] received a timeout from %v for view %v", r.ID(), tmo.NodeID, tmo.View)
	if tmo.View < r.pm.GetCurView() {
		return
	}
	r.eventChan <- tmo
}

func (r *Replica) HandleAck(ack blockchain.Ack) {
	// log.Debugf("[%v] received an ack message form %v, id: %x", r.ID(), ack.Receiver, ack.MicroblockID)
	r.stateMu.Lock()
	defer r.stateMu.Unlock()
	r.processAcks(&ack)
}

// handleQuery replies a query with the statistics of the node
func (r *Replica) handleQuery(m message.Query) {
	r.stateMu.Lock()
	defer r.stateMu.Unlock()
	//realAveProposeTime := float64(r.totalProposeDuration.Milliseconds()) / float64(r.processedNo)
	//aveProcessTime := float64(r.totalProcessDuration.Milliseconds()) / float64(r.processedNo)
	//aveVoteProcessTime := float64(r.totalVoteTime.Milliseconds()) / float64(r.roundNo)
	aveBlockSize := float64(r.totalBlockSize) / float64(r.proposedNo+r.receivedNo)
	//requestRate := float64(r.sm.TotalReceivedTxNo()) / time.Now().Sub(r.startTime).Seconds()
	//committedRate := float64(r.committedNo) / time.Now().Sub(r.startTime).Seconds()
	//aveRoundTime := float64(r.totalRoundTime.Milliseconds()) / float64(r.roundNo)
	//aveProposeTime := aveRoundTime - aveProcessTime - aveVoteProcessTime
	//latency := float64(r.totalDelay.Milliseconds()) / float64(r.latencyNo)
	r.commitMu.Lock()
	r.thrus += fmt.Sprintf("Time: %v s. Throughput: %v txs/s. Proposal-to-commit delay: %s (%d nonempty blocks). Transaction ingress-to-data-ready commit delay: %s (%d transactions). r.totalBlockSize:%v,r.totalBroadcast%v,r.totalDecodedMBs%v,r.totalBroadCastMBAtomic%v\n",
		time.Now().Sub(r.startTime).Seconds(), float64(r.totalCommittedTx)/time.Now().Sub(r.tmpTime).Seconds(),
		formatMeanDelay(r.totalProposalCommitMS, r.proposalCommitSamples), r.proposalCommitSamples,
		formatMeanDelay(float64(r.totalDelay)/float64(time.Millisecond), r.latencyNo), r.latencyNo,
		r.totalBlockSize, r.totalBroadcast, r.totalDecodedMB, r.totalBroadcastMB.Load())
	r.totalCommittedTx = 0
	r.tmpTime = time.Now()
	r.totalDelay = 0
	r.latencyNo = 0
	r.totalProposalCommitMS = 0
	r.proposalCommitSamples = 0
	aveHops := float64(r.totalHops) / float64(r.totalCommittedMBs)
	r.commitMu.Unlock()
	aveCreationTime := float64(r.totalCreateDuration.Milliseconds()) / float64(r.proposedNo)
	aveTxRate := float64(r.sm.TotalTx()) / time.Now().Sub(r.startTime).Seconds()
	aveRoundTime := float64(r.totalRoundTime.Milliseconds()) / float64(r.roundNo)
	aveProposeTime := float64(r.totalProposeDuration.Milliseconds()) / float64(r.receivedNo)
	aveDisseminationTime := float64(r.totalDisseminationTime.Milliseconds()) / float64(r.totalMicroblocks)
	aveSlowDisseminationTime := float64(r.totalSlowDisemminationDur.Milliseconds()) / float64(r.totalSlowMBs)
	r.totalSlowDisemminationDur = 0
	r.totalSlowMBs = 0
	aveVoteTime := float64(r.totalVoteTime.Milliseconds()) / float64(r.voteNo)
	mbRate := float64(r.sm.TotalMB()) / time.Now().Sub(r.startTime).Seconds()
	//status := fmt.Sprintf("chain status is: %s\nCommitted rate is %v.\nAve. block size is %v.\nAve. trans. delay is %v ms.\nAve. creation time is %f ms.\nAve. processing time is %v ms.\nAve. vote time is %v ms.\nRequest rate is %f txs/s.\nAve. round time is %f ms.\nLatency is %f ms.\nThroughput is %f txs/s.\n", r.Safety.GetChainStatus(), committedRate, aveBlockSize, aveTransDelay, aveCreateDuration, aveProcessTime, aveVoteProcessTime, requestRate, aveRoundTime, latency, throughput)
	//status := fmt.Sprintf("Ave. actual proposing time is %v ms.\nAve. proposing time is %v ms.\nAve. processing time is %v ms.\nAve. vote time is %v ms.\nAve. block size is %v.\nAve. round time is %v ms.\nLatency is %v ms.\n", realAveProposeTime, aveProposeTime, aveProcessTime, aveVoteProcessTime, aveBlockSize, aveRoundTime, latency)
	status := fmt.Sprintf("Ave. View Time: %vms\nAve. Propose Time: %vms\nAve. Dissemination Time: %vms, slow dissemination time: %v\nAve. Creation Time: %v, a proposal contains %v microblocks\nAve. Vote Time: %vms\nAve. Tx Rate: %v\nAve. MB Rate: %v, an MB contains %v txs\nRedundant microblocks:%v\nTotal microblocks: %v, Remaining microblocks: %v\nTotal missing microblocks: %v\nTotoal proposed microblocks:%v\nAve. hops:%v\nSend Rate: %v Mbps\nRecv Rate: %v Mbps\nTotal txs: %v, Remaining txs: %v\n%s\n",
		aveRoundTime, aveProposeTime, aveDisseminationTime, aveSlowDisseminationTime, aveCreationTime, aveBlockSize, aveVoteTime, aveTxRate, mbRate, r.txNoInMB, r.totalRedundantMBs, r.sm.TotalMB(), r.sm.RemainingMB(), r.missingMicroblocks, r.totalProposedMBs, aveHops, r.SendRate(), r.RecvRate(), r.sm.TotalTx(), r.sm.RemainingTx(), r.thrus)
	m.Reply(message.QueryReply{Info: status})
}

func formatMeanDelay(totalMilliseconds float64, samples int) string {
	if samples == 0 {
		return "N/A"
	}
	return fmt.Sprintf("%.3f ms", totalMilliseconds/float64(samples))
}

func (r *Replica) handleTxn(m message.Transaction) {
	r.stateMu.Lock()
	defer r.stateMu.Unlock()
	r.startSignal()
	m.Timestamp = time.Now()
	isbuilt, mb := r.sm.AddTxn(&m)
	if isbuilt {
		//if config.Configuration.MemType == "time" {
		//	stableTime := r.estimator.PredictStableTime("mb")
		//stableTime := time.Duration(0)
		//log.Debugf("[%v] stable time for a microblock is %v", r.ID(), stableTime)
		//	mb.FutureTimestamp = time.Now().Add(stableTime)
		//}
		r.txNoInMB = len(mb.Txns)
		mb.Sender = r.ID()
		mb.Timestamp = time.Now()
		r.sm.AddMicroblock(mb)
		r.totalMicroblocks++
		r.totalProposedMBs++
		//if config.Configuration.Gossip == false {
		//	if r.isByz && config.Configuration.Strategy == "missing" {
		//		if config.Configuration.MemType == "naive" {
		//			r.Send(r.GetCurrentLeader(), mb)
		//		} else if config.Configuration.MemType == "ack" {
		//			r.MulticastQuorum(r.randomPick(), mb)
		//		}
		//	} else {
		//		r.Broadcast(mb)
		//	}
		//} else {
		//	mb.Hops++
		//	r.selfMBChan <- *mb
		//}
		if config.Configuration.LoadBalance == false {
			if r.isByz && config.Configuration.Strategy == "missing" {
				if config.Configuration.MemType == "naive" {
					r.Send(r.GetCurrentLeader(), mb)
				} else if config.Configuration.MemType == "ack" {
					r.MulticastQuorum(r.randomPick(), mb)
				}
			} else {
				if config.Configuration.MemType == "ack" {
					r.Broadcast(mb)
				}
				if config.Configuration.MemType == "dis" {
					// TODO  sleep for a while to control highPriMsg generate speeds
					// leftInterval := r.disseminationInterval -  time.Now().Sub(r.lastDisseminationTime)
					log.Debugf("time.Since(lastDisseminationTime) is %v nanosecond", time.Since(r.lastDisseminationTime))
					leftInterval := r.disseminationInterval - time.Since(r.lastDisseminationTime)
					log.Debugf("dissemination left Interval is %v nanosecond", leftInterval)
					if leftInterval > 0 {
						log.Debugf("handleTxn: dissemination sleep for %v", leftInterval)
						// time.Sleep(leftInterval)
					}
					r.lastDisseminationTime = time.Now() // update time
					mbChunks, err := r.sm.GenerateMicroblockChunk(mb)
					if err != nil {
						log.Errorf("[%v] cannot disperse microblock %x: %v", r.ID(), mb.Hash, err)
						return
					}
					lenMBCM := len(r.tmpMicroBlockCheckMap)
					r.tmpMicroBlockCheckMap[mb.Hash] = struct{}{}
					for _, chunk := range mbChunks {
						if chunk.Index != r.ID() {
							// r.highPriorityChan <- chunk
							r.Send(chunk.Index, chunk)
						} else {
							if _, err := r.sm.AddMicroBlockChunk(&chunk); err != nil {
								log.Errorf("[%v] cannot store local shard for microblock %x: %v", r.ID(), mb.Hash, err)
								return
							}
						}
						//todo这里还要把chunk添加到本地队列以待广播
					}
					r.disperseCount += 1
					log.Debugf("Disperse counts is %v ", r.disperseCount)
					//这里还需要向发送一个自己的ack消息。
					// leader := r.GetCurrentLeader()
					// if leader != r.ID() {
					// 	r.Send(leader, blockchain.MakeAck(r.ID(), mb.Hash))
					// 	// ack := blockchain.MakeAck(r.ID(), mb.Hash)
					// 	// r.highPriorityChan <- *ack
					// } else {
					// 	ack := blockchain.MakeAck(r.ID(), mb.Hash)
					// 	r.HandleAck(*ack)
					// }
					ack := blockchain.MakeAck(r.ID(), mb.Hash)
					r.processAcks(ack)
					//根据当前的状况修改下一次事务的间隔
					// TODO 如何自动修正一个合适的变化量
					currentCount := r.totalBlockSize - r.totalBroadcast
					MBChunkChanLen := len(r.broadcastMBChunkChan)
					if currentCount > 30 {
						r.disseminationInterval += r.intervalChange //nanosecond
					} else if r.disseminationInterval > 0 {
						r.disseminationInterval -= r.intervalChange
					}
					log.Debugf("currentCount is %v dissemination Interval is %v unproposed mb %v", currentCount, r.disseminationInterval, lenMBCM)
					log.Debugf("r.totalBlockSize  is %v r.totalBroadcast is %v,len(r.broadcastMBChunkChan) = %v", r.totalBlockSize, r.totalBroadcast, MBChunkChanLen)
				}
			}
		} else {
			// 如果ackmem且采用loadbalance策略的话，那么就把mb放到selfMBchan通道中，进行委托或者gossip
			mb.Hops++
			r.selfMBChan <- *mb
		}
	}
	r.kickOff()
}

func (r *Replica) kickOff() {
	// the first leader kicks off the protocol
	if r.pm.GetCurView() == 0 && r.IsLeader(r.ID(), 1) {
		// log.Debugf("[%v] is going to kick off the protocol", r.ID())
		r.pm.AdvanceView(0)
	}
}

func (r *Replica) loadbalance() {
	for {
		select {
		case mb := <-r.selfMBChan:
			if rand.Intn(100) < config.Configuration.ForwardP && r.ID().Node() <= config.Configuration.LoadedIndex {
				mb.IsForward = true
				pick := pickRandomNodes(config.Configuration.N()-1, 1, config.Configuration.LoadedIndex)[0]
				// log.Debugf("[%v] is going to forward a mb to %v", r.ID(), pick)
				r.Send(pick, mb)
			} else {
				// log.Debugf("broadcast microblock")
				r.Broadcast(mb)
			}
			//log.Debugf("[%v] is going to gossip a self mb", r.ID())
			//r.MulticastQuorum(r.pickFanoutNodes(&mb), mb)
		default:
		}
	}
}

func (r *Replica) gossip() {
	for {
		tt := r.limiter.Take(int64(config.Configuration.Fanout))
		time.Sleep(tt)
	L:
		for {
			select {
			case mb := <-r.selfMBChan:
				//log.Debugf("[%v] is going to gossip a self mb", r.ID())
				r.MulticastQuorum(r.pickFanoutNodes(&mb), mb)
				break L
			default:
				select {
				case mb := <-r.selfMBChan:
					//log.Debugf("[%v] is going to gossip a self mb", r.ID())
					r.MulticastQuorum(r.pickFanoutNodes(&mb), mb)
					break L
				case mb := <-r.otherMBChan:
					if !r.sm.IsStable(mb.Hash) && mb.Hops <= config.Configuration.R {
						if r.ID().Node() > config.Configuration.SlowNo {
							r.MulticastQuorum(r.pickFanoutNodes(&mb), mb)
							break L
						} else if rand.Intn(100) < config.Configuration.P {
							r.MulticastQuorum(r.pickFanoutNodes(&mb), mb)
							break L
						} else {
							continue
						}
					} else {
						continue
					}
				}
			}
		}
	}
}

func (r *Replica) randomPick() []identity.NodeID {
	n := config.GetConfig().N() - 1 // exluding the master
	f := n/3 + 1
	pick := utils.RandomPick(n, f)
	pickedNode := make([]identity.NodeID, f)
	for i, item := range pick {
		pickedNode[i] = identity.NewNodeID(item + 2)
	}
	return pickedNode
}

func pickRandomNodes(n, d, index int) []identity.NodeID {
	pick := utils.RandomPick(n-index, d)
	pickedNode := make([]identity.NodeID, d)
	for i, item := range pick {
		pickedNode[i] = identity.NewNodeID(item + 1 + index)
	}
	return pickedNode
}

func (r *Replica) pickFanoutNodes(mb *blockchain.MicroBlock) []identity.NodeID {
	if !config.Configuration.Opt {
		return utils.PickRandomNodes(nil)
	}
	if bm, exists := r.mbSentNodes[mb.Hash]; exists {
		mb.AddSentNodes(utils.BitmapToNodes(bm))
	}
	mb.AddSentNodes(r.sm.AckList(mb.Hash))
	mb.AddSentNodes([]identity.NodeID{r.ID()})
	sentNodes := mb.FindSentNodes()
	nodes := utils.PickRandomNodes(sentNodes)
	mb.AddSentNodes(nodes)
	r.mbSentNodes[mb.Hash] = mb.Bitmap
	//mb.AddSentNodes(nodes)
	//log.Debugf("[%v] mb %x has received %v, is going to send to %v, %v hops", r.ID(), mb.Hash, sentNodes, nodes, mb.Hops)
	return nodes
}

/* Processors */

// A DisMem block can receive its commit notification before or after reconstruction.
func (r *Replica) finishDisBlock(block *blockchain.Block) {
	r.commitMu.Lock()
	defer r.commitMu.Unlock()
	if _, committed := r.pendingCommittedBlockMap[block.ID]; committed {
		delete(r.pendingCommittedBlockMap, block.ID)
		r.processCommittedBlock(block)
		return
	}
	r.pendingFinishedBlockMap[block.ID] = block
}

func (r *Replica) recordCommittedBlock(block *blockchain.Block) {
	r.commitMu.Lock()
	defer r.commitMu.Unlock()
	if delay, ok := block.ProposalCommitDelay(); ok {
		r.totalProposalCommitMS += float64(delay) / float64(time.Millisecond)
		r.proposalCommitSamples++
		log.Infof("[%v] proposal committed, view: %v, id: %x, proposal_to_commit_ns: %d",
			r.ID(), block.View, block.ID, delay.Nanoseconds())
	}
	if config.Configuration.MemType == "dis" {
		finished := r.pendingFinishedBlockMap[block.ID]
		if finished == nil {
			r.pendingCommittedBlockMap[block.ID] = struct{}{}
			return
		}
		delete(r.pendingFinishedBlockMap, block.ID)
		block = finished
	}
	r.processCommittedBlock(block)
}

// processCommittedBlock updates commitment statistics while commitMu is held.
func (r *Replica) processCommittedBlock(block *blockchain.Block) {
	var txCount int
	r.totalCommittedMBs += len(block.MicroblockList())
	for _, mb := range block.MicroblockList() {
		txCount += len(mb.Txns)
		for _, txn := range mb.Txns {
			// only record the delay of transactions from the local memory pool
			delay := time.Now().Sub(txn.Timestamp)
			// log.Info(delay.String(), txn.Command.Key, txn.ID)
			r.totalDelay += delay
			r.latencyNo++
			r.totalCommittedTx++
		}
		r.totalHops += mb.Hops
		// log.Debugf("mb.hops%d", mb.Hops)
		//err := r.sm.RemoveMicroblock(mb.Hash)
		//if err != nil {
		//	log.Debugf("[%v] processing committed block err: %w", r.ID(), err)
		//}
	}
	r.committedNo++
	log.Infof("[%v] the block is committed, No. of microblocks: %v, No. of tx: %v, view: %v, current view: %v, id: %x",
		r.ID(), len(block.MicroblockList()), txCount, block.View, r.pm.GetCurView(), block.ID)
}

func (r *Replica) processForkedBlock(block *blockchain.Block) {
	//if block.Proposer == r.Hash() {
	//	for _, txn := range block.payload {
	//		// collect txn back to mem pool
	//		//r.sm.CollectTxn(txn)
	//	}
	//}
	//log.Infof("[%v] the block is forked, No. of transactions: %v, view: %v, current view: %v, id: %x", r.ID(), len(block.payload), block.View, r.pm.GetCurView(), block.ID)
}

func (r *Replica) processNewView(newView types.View) {
	// log.Debugf("[%v] is processing new view: %v, leader is %v", r.ID(), newView, r.FindLeaderFor(newView))
	if !r.IsLeader(r.ID(), newView) {
		return
	}
	r.proposeBlock(newView)
}

func (r *Replica) processAcks(ack *blockchain.Ack) {
	//if config.Configuration.MemType == "time" {
	//	r.estimator.AddAck(ack)
	if config.Configuration.MemType == "ack" {
		if r.sm.IsStable(ack.MicroblockID) {
			return
		}
		if ack.Receiver != r.ID() {
			voteIsVerified, err := crypto.PubVerify(ack.Signature, crypto.IDToByte(ack.MicroblockID), ack.Receiver)
			if err != nil {
				log.Warningf("[%v] Error in verifying the signature in ack id: %x", r.ID(), ack.MicroblockID)
				return
			}
			if !voteIsVerified {
				log.Warningf("[%v] received an ack with invalid signature. vote id: %x", r.ID(), ack.MicroblockID)
				return
			}
		}
		r.sm.AddAck(ack)
		found, _ := r.sm.FindMicroblock(ack.MicroblockID)
		if !found && r.sm.IsStable(ack.MicroblockID) {
			missingRequest := message.MissingMBRequest{
				RequesterID:   r.ID(),
				MissingMBList: []crypto.Identifier{ack.MicroblockID},
			}
			r.Send(ack.Receiver, missingRequest)
			// log.Debugf("[%v] has received enough acks, but not received the microblock id: %x, fetch from %v",
			// r.ID(), ack.MicroblockID, ack.Receiver)
		}
	}
	if config.Configuration.MemType == "dis" {
		if r.sm.IsStable(ack.MicroblockID) {
			return
		}
		if ack.Receiver != r.ID() {
			voteIsVerified, err := crypto.PubVerify(ack.Signature, crypto.IDToByte(ack.MicroblockID), ack.Receiver)
			if err != nil {
				log.Warningf("[%v] Error in verifying the signature in ack id: %x", r.ID(), ack.MicroblockID)
				return
			}
			if !voteIsVerified {
				log.Warningf("[%v] received an ack with invalid signature. vote id: %x", r.ID(), ack.MicroblockID)
				return
			}
		}
		r.sm.AddAck(ack)
		// found, _ := r.sm.FindMicroblock(ack.MicroblockID)
		// if !found && r.sm.IsStable(ack.MicroblockID) {
		// 	missingRequest := message.MissingMBRequest{
		// 		RequesterID:   r.ID(),
		// 		MissingMBList: []crypto.Identifier{ack.MicroblockID},
		// 	}
		// 	r.Send(ack.Receiver, missingRequest)
		// }
	}
}

func (r *Replica) proposeBlock(view types.View) {
	createStart := time.Now()
	var proposal *blockchain.Proposal
	var payload *blockchain.Payload
	if config.Configuration.MemType == "dis" {
		//somehash here
		// payloadHash := r.sm.GeneratePayloadList()
		// proposal = r.Safety.MakeProposal(view, payloadHash)
		// payload = r.sm.GeneratePayload()
		payloadlist := r.sm.GeneratePayploadHashList()
		proposal = r.Safety.MakeProposal(view, payloadlist.MicroblockList)
		proposal.Sigs = payloadlist.SigMap
		// proposal = r.Safety.MakeProposal(view, payload.GenerateHashList())

	} else {
		// time.Sleep(time.Duration(config.Configuration.ProposeTime) * time.Millisecond)
		payload = r.sm.GeneratePayload()
		// if we are using time-based shared mempool, wait until all the microblocks are stable
		//
		//	if config.Configuration.MemType == "time" {
		//		r.waitUntilStable(payload)
		//	}
		proposal = r.Safety.MakeProposal(view, payload.GenerateHashList())
		proposal.Sigs = payload.SigMap
	}

	log.Debugf("[%v] is making a proposal for view %v, containing %v microblocks, %v left,id:%x", proposal.Proposer, proposal.View, len(proposal.HashList), r.sm.RemainingMB(), proposal.ID)
	//log.Debugf("[%v] contained microblocks are", r.ID())
	//for _, id := range proposal.HashList {
	//	log.Debugf("[%v] id: %x", r.ID(), id)
	//}
	r.totalBlockSize += len(proposal.HashList)
	for _, hash := range proposal.HashList {
		delete(r.tmpMicroBlockCheckMap, hash)
		r.totalBroadcast++
		if _, ok := proposal.Sigs[hash][r.ID()]; ok {
			r.broadcastMBChunk(hash)
		}
	}
	r.proposedNo++
	createEnd := time.Now()
	createDuration := createEnd.Sub(createStart)
	r.totalCreateDuration += createDuration
	proposal.Timestamp = time.Now()
	r.Broadcast(proposal)
	if config.Configuration.MemType == "dis" {
		pendingBlock := r.sm.FillProposal(proposal)
		block := pendingBlock.CompleteBlock()
		if block != nil {
			// log.Debugf("[%v] a block is ready, view: %v, id: %x", r.ID(), proposal.View, proposal.ID)
			// r.eventChan <- *block
			r.finishDisBlock(block)
			_ = r.Safety.ProcessBlock(block)
			r.voteStart = time.Now()
			return
		}
		r.pendingBlockMap[proposal.ID] = pendingBlock
		// log.Debugf("[%v] %v microblocks are missing in id: %x", r.ID(), pendingBlock.MissingCount(), proposal.ID)
		for _, mbid := range pendingBlock.MissingMBList() {
			r.missingMBs[mbid] = proposal.ID
			// log.Debugf("[%v] a microblock is missing, id: %x", r.ID(), mbid)
		}
		block = blockchain.BuildBlock(pendingBlock.Proposal, pendingBlock.Payload)
		// r.eventChan <- *block
		_ = r.Safety.ProcessBlock(block)
		r.voteStart = time.Now()

	} else {
		block := blockchain.BuildBlock(proposal, payload)
		_ = r.Safety.ProcessBlock(block)
		r.voteStart = time.Now()
	}
}

func (r *Replica) verifySigs(sigMap map[crypto.Identifier]map[identity.NodeID]crypto.Signature) bool {
	for mbID, sigs := range sigMap {
		log.Warningf("[%v]sigs notnull %x", r.ID(), mbID)
		for id, sig := range sigs {
			voteIsVerified, err := crypto.PubVerify(sig, crypto.IDToByte(mbID), id)
			if err != nil {
				log.Warningf("[%v] Error in verifying the signature in ack id: %x", r.ID(), mbID)
				return false
			}
			if !voteIsVerified {
				log.Warningf("[%v] received an ack with invalid signature. vote id: %x", r.ID(), mbID)
				return false
			}
		}
	}
	return true
}

//func (r *Replica) waitUntilStable(payload *blockchain.Payload) {
//	lastItem := payload.LastItem()
//	if lastItem == nil {
//		return
//	}
//	stableTime := r.estimator.PredictStableTime("p")
//	//stableTime := time.Duration(0)
//	wait := lastItem.FutureTimestamp.Sub(time.Now()) - stableTime
//	//log.Debugf("[%v] stable time for a proposal is %v", r.ID(), stableTime)
//	if stableTime < 0 {
//		log.Errorf("[%v] stable time for proposal is less than 0")
//	}
//	if wait > 0 {
//		log.Debugf("[%v] wait for %v until the contained microblocks are stable", r.ID(), wait)
//		time.Sleep(wait)
//	}
//}

func (r *Replica) broadcastMBChunk(mbhash crypto.Identifier) {
	ok, mbc := r.sm.FindMicroblockChunk(mbhash)
	if !ok {
		// r.totalBroadcast++
		r.totalBroadcastMB.Add(1)
		return
	}
	// for i := 1; i <= r.nodesNumber; i++ {
	// 	id := identity.NewNodeID(i)
	// 	if r.ID() != id {
	// 		// r.Send(id, mbc)
	// 		mbc.DestinationNode = id
	// 		r.Send(mbc.DestinationNode, mbc)
	// 		log.Debugf("%v send a mbc %v to %v", r.ID(), mbc.MicroBlockHash, mbc.DestinationNode)
	// 	}
	// }
	r.broadcastMBChunkChan <- mbc
}

func (r *Replica) listenMBChunks() {
	for mbc := range r.broadcastMBChunkChan {
		// 从通道读取并发送mbc
		for i := 1; i <= r.nodesNumber; i++ {
			id := identity.NewNodeID(i)
			if r.ID() != id && id != mbc.Sender {
				// if r.ID() != id {
				r.Send(id, mbc)
				// log.Debugf("%v send a mbc %v to %v", r.ID(), mbc.MicroBlockHash, id)
			}
		}
		r.totalBroadcastMB.Add(1)
		// r.totalBroadcast++
	}
}

func (r *Replica) GetCurrentLeader() identity.NodeID {
	return r.Election.FindLeaderFor(r.pm.GetCurView())
}

type localTimeout struct{}

// ListenLocalEvent forwards new views and timeouts to the consensus event loop.
func (r *Replica) ListenLocalEvent() {
	timer := time.NewTimer(r.pm.GetTimerForView())
	for {
		select {
		case view := <-r.pm.EnteringViewEvent():
			if !timer.Stop() {
				<-timer.C
			}
			r.eventChan <- view
		case <-timer.C:
			r.eventChan <- localTimeout{}
		}
		timer.Reset(r.pm.GetTimerForView())
	}
}

// ListenCommittedBlocks drains protocol notifications independently of the event loop.
func (r *Replica) ListenCommittedBlocks() {
	for {
		select {
		case committedBlock := <-r.committedBlocks:
			r.recordCommittedBlock(committedBlock)
		case forkedBlock := <-r.forkedBlocks:
			r.processForkedBlock(forkedBlock)
		}
	}
}

func (r *Replica) startSignal() {
	if !r.isStarted.Load() {
		r.startTime = time.Now()
		r.tmpTime = r.startTime
		r.lastViewTime = r.startTime
		// log.Debugf("[%v] is boosting", r.ID())
		r.isStarted.Store(true)
		r.start <- true
	}
}

// Start starts event loop
func (r *Replica) Start() {
	go r.Run()
	//go r.gossip()
	go r.loadbalance()
	// wait for the start signal
	<-r.start
	go r.ListenLocalEvent()
	go r.ListenCommittedBlocks()
	go r.listenMBChunks()
	for r.isStarted.Load() {
		r.processEvent(<-r.eventChan)
	}
}

func (r *Replica) processEvent(event interface{}) {
	r.stateMu.Lock()
	defer r.stateMu.Unlock()
	switch v := event.(type) {
	case types.View:
		now := time.Now()
		r.totalRoundTime += now.Sub(r.lastViewTime)
		r.roundNo++
		r.lastViewTime = now
		r.processNewView(v)
	case blockchain.Block:
		startProcessTime := time.Now()
		_ = r.Safety.ProcessBlock(&v)
		r.totalProcessDuration += time.Now().Sub(startProcessTime)
		r.voteStart = time.Now()
		r.processedNo++
	case blockchain.Vote:
		r.Safety.ProcessVote(&v)
	case pacemaker.TMO:
		r.Safety.ProcessRemoteTmo(&v)
	case localTimeout:
		r.Safety.ProcessLocalTmo(r.pm.GetCurView())
	default:
		log.Errorf("[%v] received an unknown event %v", r.ID(), v)
	}
}
