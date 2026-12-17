package transport

import (
	"bytes"
	"encoding/gob"
	"sync/atomic"
	"testing"
	"time"
)

type broadcastTestMessage struct {
	payload []byte
	encodes atomic.Int32
}

func (m *broadcastTestMessage) GobEncode() ([]byte, error) {
	m.encodes.Add(1)
	return m.payload, nil
}

func (m *broadcastTestMessage) GobDecode(value []byte) error {
	m.payload = bytes.Clone(value)
	return nil
}

func TestTCPBroadcastEncodesOnceAcrossConnections(t *testing.T) {
	gob.Register(&broadcastTestMessage{})
	message := &broadcastTestMessage{payload: bytes.Repeat([]byte{42}, 1<<20)}
	shared := NewBroadcastMessage(message)

	for range 2 {
		receiver := NewTransport("tcp://127.0.0.1:0").(*tcp)
		receiver.Listen()
		t.Cleanup(receiver.Close)
		sender := NewTransport("tcp://" + receiver.listener.Addr().String())
		if err := sender.Dial(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(sender.Close)
		sender.Send("before")
		sender.Send(shared)
		sender.Send("after")

		for _, expected := range []string{"before", "broadcast", "after"} {
			select {
			case actual := <-receiver.recv:
				if expected == "broadcast" {
					decoded, ok := actual.(*broadcastTestMessage)
					if !ok || !bytes.Equal(decoded.payload, message.payload) {
						t.Fatalf("unexpected broadcast value of type %T", actual)
					}
				} else if actual != expected {
					t.Fatalf("received %v, want %q", actual, expected)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("timed out waiting for %q", expected)
			}
		}
	}
	if encodes := message.encodes.Load(); encodes != 1 {
		t.Fatalf("broadcast was encoded %d times, want 1", encodes)
	}
}
