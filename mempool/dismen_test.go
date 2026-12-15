package mempool

import (
	"container/list"
	// "fmt"
	"log"
	"testing"

	"github.com/gitferry/bamboo/crypto"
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
