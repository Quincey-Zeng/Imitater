package transport

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"github.com/gitferry/bamboo/log"
)

// BroadcastMessage holds one independent Gob encoding shared by TCP recipients.
// The original message is used by the UDP and in-process transports.
type BroadcastMessage struct {
	message interface{}
	once    sync.Once
	payload []byte
	err     error
}

func NewBroadcastMessage(message interface{}) *BroadcastMessage {
	return &BroadcastMessage{message: message}
}

func (m *BroadcastMessage) encode() ([]byte, error) {
	m.once.Do(func() {
		var buffer bytes.Buffer
		m.err = gob.NewEncoder(&buffer).Encode(&m.message)
		if m.err == nil {
			m.payload = buffer.Bytes()
		}
	})
	return m.payload, m.err
}

// Ordinary messages share Gob type information on a connection. The high bit
// of the length identifies broadcasts, which carry their own type information.
const independentTCPFrame uint64 = 1 << 63

type tcp struct {
	*transport
	incomingMu sync.Mutex
	listener   net.Listener
	incoming   map[net.Conn]struct{}
}

func (t *tcp) Dial() error {
	conn, err := net.Dial("tcp", t.uri.Host)
	if err != nil {
		return err
	}
	t.startSendingTime = time.Now()
	go t.sendFrames(conn)
	return nil
}

func (t *tcp) sendFrames(conn net.Conn) {
	defer func() {
		if conn != nil {
			conn.Close()
		}
	}()
	var buffer bytes.Buffer
	encoder := gob.NewEncoder(&buffer)
	var header [8]byte
	for message := range t.send {
		if conn == nil {
			var err error
			conn, err = net.DialTimeout("tcp", t.uri.Host, 3*time.Second)
			if err != nil {
				log.Error(err)
				continue
			}
			encoder = gob.NewEncoder(&buffer)
		}

		var err error
		var payload []byte
		var flag uint64
		if shared, ok := message.(*BroadcastMessage); ok {
			flag = independentTCPFrame
			payload, err = shared.encode()
			if err != nil {
				log.Error(err)
				continue
			}
		} else {
			buffer.Reset()
			err = encoder.Encode(&message)
			payload = buffer.Bytes()
		}
		if err == nil {
			binary.BigEndian.PutUint64(header[:], uint64(len(payload))|flag)
			frame := net.Buffers{header[:], payload}
			var bytesWritten int64
			bytesWritten, err = frame.WriteTo(conn)
			t.recordSentBytes(int(bytesWritten))
		}
		if err != nil {
			log.Error(err)
			conn.Close()
			conn = nil
		}
	}
}

func (t *tcp) Listen() {
	listener, err := net.Listen("tcp", ":"+t.uri.Port())
	if err != nil {
		log.Fatal("TCP Listener error: ", err)
	}
	t.startRecvTime = time.Now()
	t.listener = listener
	t.incoming = make(map[net.Conn]struct{})
	go t.acceptFrames(listener)
}

func (t *tcp) acceptFrames(listener net.Listener) {
	for {
		conn, err := listener.Accept()
		if err != nil {
			if !errors.Is(err, net.ErrClosed) {
				log.Error(err)
			}
			return
		}
		t.incomingMu.Lock()
		select {
		case <-t.close:
			t.incomingMu.Unlock()
			conn.Close()
			return
		default:
		}
		t.incoming[conn] = struct{}{}
		t.incomingMu.Unlock()
		go t.receiveFrames(conn)
	}
}

func (t *tcp) receiveFrames(conn net.Conn) {
	defer func() {
		conn.Close()
		t.incomingMu.Lock()
		delete(t.incoming, conn)
		t.incomingMu.Unlock()
	}()
	reader := bufio.NewReader(conn)
	payload := &io.LimitedReader{R: reader}
	streamDecoder := gob.NewDecoder(payload)
	var header [8]byte
	for {
		message, size, err := readTCPFrame(reader, payload, streamDecoder, &header)
		t.recordRecvBytes(size)
		if err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
				log.Error(err)
			}
			return
		}
		select {
		case t.recv <- message:
		case <-t.close:
			return
		}
	}
}

func readTCPFrame(reader io.Reader, payload *io.LimitedReader, streamDecoder *gob.Decoder, header *[8]byte) (interface{}, int, error) {
	n, err := io.ReadFull(reader, header[:])
	if err != nil {
		return nil, n, err
	}
	length := binary.BigEndian.Uint64(header[:])
	decoder := streamDecoder
	if length&independentTCPFrame != 0 {
		length &^= independentTCPFrame
		decoder = gob.NewDecoder(payload)
	}
	payload.N = int64(length)
	var message interface{}
	err = decoder.Decode(&message)
	n += int(int64(length) - payload.N)
	if err == nil && payload.N != 0 {
		err = fmt.Errorf("TCP frame ended with %d unread bytes", payload.N)
	}
	return message, n, err
}

func (t *tcp) Close() {
	t.transport.Close()
	t.incomingMu.Lock()
	defer t.incomingMu.Unlock()
	if t.listener != nil {
		t.listener.Close()
	}
	for conn := range t.incoming {
		conn.Close()
	}
}
