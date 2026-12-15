package mempool

import (
	"bytes"
	"container/list"
	"encoding/gob"
	"encoding/json"
	"strconv"
	"sync"
	"time"

	"github.com/gitferry/bamboo/blockchain"
	"github.com/gitferry/bamboo/config"
	"github.com/gitferry/bamboo/crypto"
	"github.com/gitferry/bamboo/crypto/merkle"
	"github.com/gitferry/bamboo/identity"
	"github.com/gitferry/bamboo/message"
	"github.com/gitferry/bamboo/utils"
	"github.com/templexxx/reedsolomon"
)

type DisMem struct {
	stableMicroblockList *list.List //当一个MB收到足够多的签名，就能添加到stablelist里面
	txnList              *list.List
	microblockMap        map[crypto.Identifier]*blockchain.MicroBlock
	pendingMBAcks        map[crypto.Identifier]*PendingMBAck                        //pendingMB用来记录ackmap，特别是在
	ackBuffer            map[crypto.Identifier]map[identity.NodeID]crypto.Signature //number of the ack received before mb arrived
	stableMBFlags        map[crypto.Identifier]struct{}                             //记录哪些MB已经收到足够多的签名
	bsize                int                                                        // number of microblocks in a proposal
	msize                int                                                        // byte size of transactions in a microblock
	memsize              int                                                        // number of microblocks in mempool
	currSize             int
	threshhold           int // number of acks needed for a stable microblock 应当设置为2f+1
	totalTx              int64
	mu                   sync.Mutex
	decodeThelshold      int //解码门限应该为f+1
	nodesNumber          int
	identity.NodeID
	pendingMBChunksBuffer map[crypto.Identifier]*PendingMBChunks    //已收到的chunk，但数量还不够处理门限
	chunkBuffer           map[crypto.Identifier]*blockchain.MBChunk //等待被添加到广播队列的chunk。
	*reedsolomon.RS
}

type PendingMBChunks struct {
	Indices []identity.NodeID
	chunks  []*blockchain.MBChunk
}

type PendingMBAck struct {
	microBlockHash crypto.Identifier
	ackMap         map[identity.NodeID]struct{} // who has sent acks
}

// NewDisMem creates a new dis mempool
func NewDisMem(id identity.NodeID, nodesNum int) *DisMem {
	rs, _ := reedsolomon.New((config.GetConfig().N()-1)/3+1, config.GetConfig().N()-((config.GetConfig().N()-1)/3+1))
	return &DisMem{
		bsize:                 config.GetConfig().BSize,
		msize:                 config.GetConfig().MSize,
		memsize:               config.GetConfig().MemSize,
		threshhold:            config.GetConfig().Q,
		microblockMap:         make(map[crypto.Identifier]*blockchain.MicroBlock),
		pendingMBAcks:         make(map[crypto.Identifier]*PendingMBAck),
		ackBuffer:             make(map[crypto.Identifier]map[identity.NodeID]crypto.Signature),
		currSize:              0,
		txnList:               list.New(),
		stableMBFlags:         make(map[crypto.Identifier]struct{}),
		stableMicroblockList:  list.New(),
		decodeThelshold:       (config.GetConfig().N()-1)/3 + 1,
		nodesNumber:           nodesNum,
		NodeID:                id,
		pendingMBChunksBuffer: make(map[crypto.Identifier]*PendingMBChunks),
		chunkBuffer:           make(map[crypto.Identifier]*blockchain.MBChunk),
		RS:                    rs,
	}
}

// AddTxn adds a transaction and returns a microblock if msize is reached
// then the contained transactions should be deleted
func (dm *DisMem) AddTxn(txn *message.Transaction) (bool, *blockchain.MicroBlock) {
	// mempool is full
	if dm.RemainingTx() >= int64(dm.memsize) {
		//log.Warningf("mempool's tx list is full")
		return false, nil
	}
	if dm.RemainingMB() >= int64(dm.memsize) {
		//log.Warningf("mempool's mb is full")
		return false, nil
	}
	dm.totalTx++

	// get the size of the structure. txn is the pointer.
	tranSize := utils.SizeOf(txn)
	totalSize := tranSize + dm.currSize

	if tranSize > dm.msize {
		return false, nil
	}

	if totalSize > dm.msize {
		//do not add the curr trans, and generate a microBlock
		//set the currSize to curr trans, since it is the only one does not add to the microblock
		var id crypto.Identifier
		dm.currSize = tranSize
		newBlock := blockchain.NewMicroblock(id, dm.makeTxnSlice())
		dm.txnList.PushBack(txn)
		return true, newBlock

	} else if totalSize == dm.msize {
		//add the curr trans, and generate a microBlock
		var id crypto.Identifier
		allTxn := append(dm.makeTxnSlice(), txn)
		dm.currSize = 0
		return true, blockchain.NewMicroblock(id, allTxn)

	} else {
		//
		dm.txnList.PushBack(txn)
		dm.currSize = totalSize
		return false, nil
	}
}

// AddMicroblock adds a microblock into a FIFO queue
// return an err if the queue is full (memsize)
func (dm *DisMem) AddMicroblock(mb *blockchain.MicroBlock) error {
	dm.mu.Lock()
	defer dm.mu.Unlock()
	//if dm.microblocks.Len() >= dm.memsize {
	//	return errors.New("the memory queue is full")
	//}
	_, exists := dm.microblockMap[mb.Hash]
	if exists {
		return nil
	}
	dm.microblockMap[mb.Hash] = mb
	return nil
}

// AddAck adds an ack and push a microblock into the stableMicroblocks queue if it receives enough acks
func (dm *DisMem) AddAck(ack *blockchain.Ack) {
	dm.mu.Lock()
	defer dm.mu.Unlock()
	//判断一个microblock是否集齐2f+1个签名，如果收集足够，就转为stable状态。
	target1, receved1 := dm.pendingMBAcks[ack.MicroblockID]
	if !receved1 {
		pma := &PendingMBAck{
			microBlockHash: ack.MicroblockID,
			ackMap:         make(map[identity.NodeID]struct{}),
		}
		pma.ackMap[ack.Receiver] = struct{}{}
		dm.pendingMBAcks[ack.MicroblockID] = pma
	} else {
		target1.ackMap[ack.Receiver] = struct{}{}
		if len(target1.ackMap) >= dm.threshhold {
			if _, exists := dm.stableMBFlags[target1.microBlockHash]; !exists {
				dm.stableMicroblockList.PushBack(target1.microBlockHash)
				dm.stableMBFlags[target1.microBlockHash] = struct{}{}
				delete(dm.pendingMBAcks, ack.MicroblockID)
			}
		}
	}

	// 添加到ackbuffer里面，为了主节点在propose的时候从ackbuffer里提取出2f+1个签名。
	_, exist := dm.ackBuffer[ack.MicroblockID]
	if exist {
		dm.ackBuffer[ack.MicroblockID][ack.Receiver] = ack.Signature
	} else {
		temp := make(map[identity.NodeID]crypto.Signature, 0)
		temp[ack.Receiver] = ack.Signature
		dm.ackBuffer[ack.MicroblockID] = temp
	}
	// }
}

// Dispersal
func (dm *DisMem) GenerateMicroblockChunk(mb *blockchain.MicroBlock) []blockchain.MBChunk {
	// allSerialized := serializeMicroBlockJSON(mb)
	allSerialized := serializeMicroBlockGob(mb)

	totalLength := len(allSerialized)
	chunkSize := (totalLength + dm.decodeThelshold - 1) / dm.decodeThelshold
	// log.Debugf("allserialized len%d", len(allSerialized))
	var serializedChunks [][]byte
	for i := 0; i < totalLength; i += chunkSize {
		end := i + chunkSize
		if end > totalLength {
			padding := make([]byte, end-totalLength)                                           // 创建填充的零字节切片
			serializedChunks = append(serializedChunks, append(allSerialized[i:], padding...)) // 添加剩余字节和填充
		} else {
			serializedChunks = append(serializedChunks, allSerialized[i:end])
		}
	}
	chunklen := len(serializedChunks[0])
	for i := 0; i < dm.nodesNumber-dm.decodeThelshold; i++ {
		zeroFilledChunk := make([]byte, chunklen) // 创建一个长度为chunklen的零填充切片
		serializedChunks = append(serializedChunks, zeroFilledChunk)
	}
	_ = dm.Encode(serializedChunks)
	// 生成merkleproof

	roothash, proofs := merkle.ProofsFromByteSlices(serializedChunks)

	// log.Debugf("roothash:%x", roothash)
	// err := proofs[1].Verify(roothash, serializedChunks[1])
	// if err == nil {
	// 	log.Debugf("verified success")
	// } else {
	// 	log.Debugf("veridied failed")
	// }
	// 为每个序列化的块构造 MBChunk
	var mbChunks []blockchain.MBChunk
	for i, chunk := range serializedChunks {
		nodeID := identity.NewNodeID(i + 1) // 将索引转换为 NodeID,节点的索引号从1开始
		mbChunk := blockchain.MBChunk{
			MicroBlockHash: mb.Hash, //将整个 MicroBlock 的哈希与每个 chunk 关联
			Data:           chunk,
			Sender:         mb.Sender,
			Index:          nodeID,
			RootHash:       roothash,
			Proof:          proofs[i],
			// 初始化其他必要的字段
		}
		mbChunks = append(mbChunks, mbChunk)
	}

	return mbChunks
}

// Retrieval
func (dm *DisMem) RetrieveMicroblock(mb *blockchain.MicroBlock) error {
	return nil
}

func (dm *DisMem) AddMicroBlockChunk(mbc *blockchain.MBChunk) (bool, *blockchain.MicroBlock) {
	dm.mu.Lock()
	defer dm.mu.Unlock()
	//将chunk序号与节点序号相等的chunk保存起来，在retrieval阶段使用。
	if mbc.Index == dm.NodeID {
		dm.chunkBuffer[mbc.MicroBlockHash] = mbc
	}
	//如果相应的mb以及完成了decode就无需理会了
	_, exists := dm.microblockMap[mbc.MicroBlockHash]
	if exists {
		// log.Debug("existed mb")
		return false, nil
	}
	if _, exists := dm.pendingMBChunksBuffer[mbc.MicroBlockHash]; !exists {
		// 如果不存在，则创建一个新的PendingMBChunks实例并添加到映射中
		// log.Debug("received the first chunk")
		dm.pendingMBChunksBuffer[mbc.MicroBlockHash] = &PendingMBChunks{
			Indices: []identity.NodeID{},     // 初始化IDS
			chunks:  []*blockchain.MBChunk{}, // 初始化chunks
		}
	} else {
		// 如果已存在，添加MBChunk到对应的PendingMBChunks中（如果尚未添加）
		// 检查并添加Index到IDS（如果尚未存在）
		if !containsNodeID(dm.pendingMBChunksBuffer[mbc.MicroBlockHash].Indices, mbc.Index) {
			dm.pendingMBChunksBuffer[mbc.MicroBlockHash].Indices = append(dm.pendingMBChunksBuffer[mbc.MicroBlockHash].Indices, mbc.Index)
			dm.pendingMBChunksBuffer[mbc.MicroBlockHash].chunks = append(dm.pendingMBChunksBuffer[mbc.MicroBlockHash].chunks, mbc)
		}
	}
	// 如果达到门限值，则decode
	if len(dm.pendingMBChunksBuffer[mbc.MicroBlockHash].Indices) < dm.decodeThelshold {
		return false, nil
	}
	mb := dm.decodeMBChunks(mbc.MicroBlockHash)
	//添加到内存池中，并释放这些chunk所指的内存
	dm.microblockMap[mb.Hash] = mb
	delete(dm.pendingMBChunksBuffer, mb.Hash)
	return true, mb
}

func (dm *DisMem) decodeMBChunks(mbhash crypto.Identifier) *blockchain.MicroBlock {
	pendingMBChunks := dm.pendingMBChunksBuffer[mbhash]
	chunklength := len(pendingMBChunks.chunks[0].Data)
	// log.Debugf("chunklenth%v,mbhash:%x", chunklength, mbhash)
	datas := make([][]byte, dm.nodesNumber) // 索引从 0 开始，所以 +1
	for i := range datas {
		datas[i] = make([]byte, chunklength) // 假设每个全零切片的长度为
	}
	decodeThelshold := dm.decodeThelshold
	// log.Debugf("decodethelshold:%d", decodeThelshold)
	needreconstMap := make(map[int]struct{})
	for i := 0; i < decodeThelshold; i++ {
		needreconstMap[i] = struct{}{}
	}
	survived := make([]int, 0)
	for _, chunk := range pendingMBChunks.chunks {
		index, _ := strconv.Atoi(string(chunk.Index)) // 将 NodeID 转换为 int
		datas[index-1] = chunk.Data
		// log.Debugf("survived%d:%v", index-1, datas[index-1])
		survived = append(survived, index-1)
		delete(needreconstMap, index-1)
	}
	needreconst := make([]int, 0, len(needreconstMap))
	for index := range needreconstMap {
		needreconst = append(needreconst, index)
	}

	dm.Reconst(datas, survived, needreconst)
	serializeMBdata := make([]byte, 0)
	for i := 0; i < decodeThelshold; i++ {
		serializeMBdata = append(serializeMBdata, datas[i]...)
	}
	// log.Debugf("serializeMBdata len:%d", len(serializeMBdata))
	mb := deserializeMicroBlockGob(serializeMBdata)
	// log.Debugf("mb after deserilize,timestamp:%v,txns len%d", mb.Timestamp, len(mb.Txns))

	return mb
}

func (dm *DisMem) FindMicroblockChunk(id crypto.Identifier) (bool, *blockchain.MBChunk) {
	dm.mu.Lock()
	defer dm.mu.Unlock()
	mbc, found := dm.chunkBuffer[id]
	return found, mbc
}

// GeneratePayload generates a list of microblocks according to bsize
// if the remaining microblocks is less than bsize then return all
func (dm *DisMem) GeneratePayload() *blockchain.Payload {
	// This function was replaced by GeneratePayloadHashList
	return nil
}

// GeneratePayloadHashList generates a list of microblocks according to bsize
// if the remaining microblocks is less than bsize then return all
func (dm *DisMem) GeneratePayploadHashList() *blockchain.PayloadMBlist {
	var batchSize int
	dm.mu.Lock()
	defer dm.mu.Unlock()
	sigMap := make(map[crypto.Identifier]map[identity.NodeID]crypto.Signature, 0)
	if dm.stableMicroblockList.Len() >= dm.bsize {
		batchSize = dm.bsize
	} else {
		batchSize = dm.stableMicroblockList.Len()
	}
	microblockHashList := make([]crypto.Identifier, 0)
	for i := 0; i < batchSize; i++ {
		err, mbhash := dm.frontElement()
		if !err {
			break
		}
		// log.Debugf("microblock id: %x is deleted from mempool when proposing", mbhash)
		microblockHashList = append(microblockHashList, mbhash)
		sigs := make(map[identity.NodeID]crypto.Signature, 0)
		count := 0
		for id, sig := range dm.ackBuffer[mbhash] {
			count++
			sigs[id] = sig
			if count == config.Configuration.Q {
				break
			}
		}
		sigMap[mbhash] = sigs
	}
	return &blockchain.PayloadMBlist{
		MicroblockList: microblockHashList,
		SigMap:         sigMap,
	}
}

// CheckExistence checks if the referred microblocks in the proposal exists
// in the mempool and return missing ones if there's any
// return true if there's no missing transactions
func (dm *DisMem) CheckExistence(p *blockchain.Proposal) (bool, []crypto.Identifier) {
	id := make([]crypto.Identifier, 0)
	return false, id
}

// RemoveMicroblock removes reffered microblocks from the mempool
func (dm *DisMem) RemoveMicroblock(id crypto.Identifier) error {
	dm.mu.Lock()
	defer dm.mu.Unlock()
	_, exists := dm.microblockMap[id]
	if exists {
		delete(dm.microblockMap, id)
	}
	_, exists = dm.stableMBFlags[id]
	if exists {
		delete(dm.stableMBFlags, id)
	}
	return nil
}

// FindMicroblock finds a reffered microblock
func (dm *DisMem) FindMicroblock(id crypto.Identifier) (bool, *blockchain.MicroBlock) {
	dm.mu.Lock()
	defer dm.mu.Unlock()
	mb, found := dm.microblockMap[id]
	return found, mb
}

// FillProposal pulls microblocks from the mempool and build a pending block,
// a pending block should include the proposal, micorblocks that already exist,
// and a missing list if there's any
func (dm *DisMem) FillProposal(p *blockchain.Proposal) *blockchain.PendingBlock {
	dm.mu.Lock()
	defer dm.mu.Unlock()
	existingBlocks := make([]*blockchain.MicroBlock, 0)
	missingBlocks := make(map[crypto.Identifier]struct{}, 0)
	var found bool
	for _, id := range p.HashList {
		found = false
		mb, exist1 := dm.microblockMap[id]
		if exist1 {
			//如果这个microblock已经在本地内存池了，那么就添加进去
			found = true
			existingBlocks = append(existingBlocks, mb)
		}
		if !found {
			missingBlocks[id] = struct{}{}
		}
	}
	return blockchain.NewPendingBlock(p, missingBlocks, existingBlocks)
}

func (dm *DisMem) IsStable(id crypto.Identifier) bool {
	dm.mu.Lock()
	defer dm.mu.Unlock()
	_, exists := dm.stableMBFlags[id]
	return exists
}

func (dm *DisMem) TotalTx() int64 {
	return dm.totalTx
}

func (dm *DisMem) RemainingTx() int64 {
	return int64(dm.txnList.Len())
}

func (dm *DisMem) TotalMB() int64 {
	dm.mu.Lock()
	defer dm.mu.Unlock()
	return int64(len(dm.microblockMap))
}

func (dm *DisMem) RemainingMB() int64 {
	dm.mu.Lock()
	defer dm.mu.Unlock()
	return int64(dm.stableMicroblockList.Len())
	// return int64(len(dm.pendingMicroblocks) + dm.stableMicroblocks.Len())
}

func (dm *DisMem) AckList(id crypto.Identifier) []identity.NodeID {
	return nil
}

func (dm *DisMem) frontElement() (bool, crypto.Identifier) {
	// 检查链表是否为空
	if dm.stableMicroblockList.Len() == 0 {
		return false, crypto.Identifier{} // 返回一个空的 crypto.Identifier
	}
	// 获取链表的第一个元素
	ele := dm.stableMicroblockList.Front()
	if ele == nil {
		return false, crypto.Identifier{} // 返回一个空的 crypto.Identifier
	}
	// 断言该元素的值的类型
	val, ok := ele.Value.(crypto.Identifier)
	if !ok {
		// 如果类型断言失败，返回一个空的 crypto.Identifier
		return false, crypto.Identifier{}
	}
	// 从链表中移除该元素
	dm.stableMicroblockList.Remove(ele)
	// 返回 crypto.Identifier 值
	return true, val
}

func (dm *DisMem) makeTxnSlice() []*message.Transaction {
	allTxn := make([]*message.Transaction, 0)
	for dm.txnList.Len() > 0 {
		e := dm.txnList.Front()
		allTxn = append(allTxn, e.Value.(*message.Transaction))
		dm.txnList.Remove(e)
	}
	return allTxn
}

func containsNodeID(slice []identity.NodeID, id identity.NodeID) bool {
	for _, item := range slice {
		if item == id {
			return true
		}
	}
	return false
}

func serializeMicroBlockJSON(mb *blockchain.MicroBlock) []byte {

	// 序列化 MicroBlock 的 ProposalID, Txns, Timestamp
	serializedProposalID, _ := json.Marshal(mb.ProposalID)
	serializedTxns, _ := json.Marshal(mb.Txns)
	serializedTimestamp, _ := json.Marshal(mb.Timestamp)
	serializedSender, _ := json.Marshal(mb.Sender)
	// 计算长度并添加到结果中,方便反序列化
	// log.Debugf("mbsender:%v", mb.Sender)
	lengths := []int{len(serializedProposalID), len(serializedTxns), len(serializedTimestamp), len(serializedSender)}
	serializedLengths, _ := json.Marshal(lengths)
	// 将所有序列化内容合并
	allSerialized := append(serializedLengths, serializedProposalID...)
	allSerialized = append(allSerialized, serializedTxns...)
	allSerialized = append(allSerialized, serializedTimestamp...)
	allSerialized = append(allSerialized, serializedSender...)
	// 切片分配

	return allSerialized
}

func deserilizeMicroBlockJson(serializedMB []byte, mbhash crypto.Identifier) *blockchain.MicroBlock {
	// 提取 lengths 的序列化数据
	endIndex := bytes.IndexByte(serializedMB, ']')
	serializedLengths := serializedMB[:endIndex+1] // 包括 ']'
	var lengths []int
	_ = json.Unmarshal(serializedLengths, &lengths)
	offset := endIndex + 1
	end := offset + lengths[0]
	serializedProposalID := serializedMB[offset:end]
	offset = end

	end = offset + lengths[1]
	serializedTxns := serializedMB[offset:end]
	offset = end

	end = offset + lengths[2]
	serializedTimestamp := serializedMB[offset:end]
	offset = end

	end = offset + lengths[3]
	serializedSender := serializedMB[offset:end]

	var proposalID crypto.Identifier
	_ = json.Unmarshal(serializedProposalID, &proposalID)
	// log.Debugf("deserialized proposalID%x", proposalID)
	var txns []*message.Transaction
	_ = json.Unmarshal(serializedTxns, &txns)

	var timestamp time.Time
	_ = json.Unmarshal(serializedTimestamp, &timestamp)
	// log.Debugf("deserialized Timestamp%v", timestamp)
	var sender identity.NodeID
	_ = json.Unmarshal(serializedSender, &sender)
	// log.Debugf("sender::%v", sender)
	return &blockchain.MicroBlock{
		ProposalID: proposalID,
		Hash:       mbhash,
		Txns:       txns,
		Timestamp:  timestamp,
		Sender:     sender,
		// 设置其他字段...
	}
}

// serializeMicroBlockGob 使用 Gob 对 MicroBlock 进行序列化
func serializeMicroBlockGob(mb *blockchain.MicroBlock) []byte {
	var buffer bytes.Buffer
	encoder := gob.NewEncoder(&buffer)
	if err := encoder.Encode(mb); err != nil {
		return nil
	}
	return buffer.Bytes()
}

// deserializeMicroBlockGob 使用 Gob 对序列化数据进行反序列化
func deserializeMicroBlockGob(serializedData []byte) *blockchain.MicroBlock {
	var mb blockchain.MicroBlock
	buffer := bytes.NewBuffer(serializedData)
	decoder := gob.NewDecoder(buffer)
	if err := decoder.Decode(&mb); err != nil {
		return nil
	}
	//Gob似乎会把空切片序列化为nil，需要手动设置一下
	for _, tx := range mb.Txns {
		if tx.Command.Value == nil {
			tx.Command.Value = []byte{}
		}
	}
	return &mb
}
