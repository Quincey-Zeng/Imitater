package mempool

import (
	"bytes"
	"container/list"
	"fmt"
	"log"
	"math/rand"
	"testing"
	"time"

	"github.com/gitferry/bamboo/blockchain"
	"github.com/gitferry/bamboo/crypto"
	"github.com/gitferry/bamboo/db"
	"github.com/gitferry/bamboo/identity"
	"github.com/gitferry/bamboo/message"
)

func Test_list(t *testing.T) {
	hashlist := list.New()
	var id crypto.Identifier
	var i byte
	for i = 0; i < 32; i++ {
		id[i] = i
	}
	hashlist.PushBack(id)
	for i = 0; i < 32; i++ {
		id[i] = i + 32
	}
	id2 := id

	// j := i - 32
	// for i = 0; i < 32; i++ {
	// 	id2[i] = j + i
	// }
	hashlist.PushBack(id2)

	for e := hashlist.Front(); e != nil; e = e.Next() {
		log.Printf("e.value%+v", e.Value)
		// fmt.Println()
	}
}

func TestDisMemReconstructsAtThreshold(t *testing.T) {
	for _, test := range []struct {
		nodes, dataShards, payloadSize int
		selection                      string
	}{
		{4, 2, 257, "mixed"},
		{1000, 334, 37, "data"},
		{1000, 334, 37, "parity"},
		{1000, 334, 128*1024 + 7, "mixed"},
		{1001, 334, 24*1024 + 1, "parity"},
	} {
		t.Run(fmt.Sprintf("%d_shards_%s_%d_bytes", test.nodes, test.selection, test.payloadSize), func(t *testing.T) {
			random := rand.New(rand.NewSource(42))
			payload := make([]byte, test.payloadSize)
			random.Read(payload)
			timestamp := time.Unix(100, 42).UTC()
			original := blockchain.NewMicroblock(crypto.Identifier{1}, []*message.Transaction{{
				Command:   db.Command{Key: 7, Value: payload, CommandID: 12},
				Timestamp: timestamp,
				NodeID:    "1",
				ID:        "transaction",
			}})
			original.Sender = "1"
			original.Timestamp = timestamp

			sender, err := NewDisMem("1", test.nodes)
			if err != nil {
				t.Fatal(err)
			}
			chunks, err := sender.GenerateMicroblockChunk(original)
			if err != nil {
				t.Fatal(err)
			}
			if len(chunks) != test.nodes {
				t.Fatalf("generated %d shards, want %d", len(chunks), test.nodes)
			}
			for i, chunk := range chunks {
				if chunk.Index != identity.NewNodeID(i+1) || len(chunk.Data) != len(chunks[0].Data) ||
					(test.nodes > 256 && len(chunk.Data)%64 != 0) {
					t.Fatalf("invalid shard layout at position %d", i)
				}
			}

			var selected []int
			switch test.selection {
			case "data":
				for i := range test.dataShards {
					selected = append(selected, i)
				}
			case "parity":
				for i := range test.dataShards {
					selected = append(selected, test.nodes-1-i)
				}
			case "mixed":
				selected = random.Perm(test.nodes)[:test.dataShards]
			}
			receiver, err := NewDisMem("2", test.nodes)
			if err != nil {
				t.Fatal(err)
			}
			for _, index := range selected[:len(selected)-1] {
				if mb, err := receiver.AddMicroBlockChunk(&chunks[index]); err != nil || mb != nil {
					t.Fatalf("shard %d before threshold: reconstructed = %t, error = %v", index, mb != nil, err)
				}
			}
			if mb, err := receiver.AddMicroBlockChunk(&chunks[selected[0]]); err != nil || mb != nil {
				t.Fatalf("duplicate shard before threshold: reconstructed = %t, error = %v", mb != nil, err)
			}
			recovered, err := receiver.AddMicroBlockChunk(&chunks[selected[len(selected)-1]])
			if err != nil || recovered == nil {
				t.Fatalf("expected recovery with %d distinct shards, got %v", len(selected), err)
			}
			want, err := serializeMicroBlockGob(original)
			if err != nil {
				t.Fatal(err)
			}
			got, err := serializeMicroBlockGob(recovered)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, want) {
				t.Fatal("reconstructed microblock differs from the original serialized data")
			}
			if _, pending := receiver.pendingMBChunksBuffer[original.Hash]; pending {
				t.Fatal("shards remain pending after reconstruction")
			}
		})
	}
}

func TestDisMemRejectsInvalidShard(t *testing.T) {
	dm, err := NewDisMem("1", 4)
	if err != nil {
		t.Fatal(err)
	}
	chunks, err := dm.GenerateMicroblockChunk(&blockchain.MicroBlock{})
	if err != nil {
		t.Fatal(err)
	}
	badIndex := chunks[0]
	badIndex.Index = "5"
	badProof := chunks[0]
	badProof.Proof = chunks[1].Proof
	badData := chunks[0]
	badData.Data = bytes.Clone(badData.Data)
	badData.Data[0] ^= 1
	for _, invalid := range []*blockchain.MBChunk{nil, &badIndex, &badProof, &badData} {
		if _, err := dm.AddMicroBlockChunk(invalid); err == nil {
			t.Fatal("accepted an invalid shard")
		}
	}
	if len(dm.pendingMBChunksBuffer) != 0 || len(dm.chunkBuffer) != 0 {
		t.Fatal("invalid shard affected the stored state")
	}
}
