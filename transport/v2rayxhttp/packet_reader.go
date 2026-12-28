package v2rayxhttp

import (
	"errors"
	"io"
	"sync"
)

var errPacketSequence = errors.New("invalid or duplicate XHTTP packet sequence")

type packetReader struct {
	mu          sync.Mutex
	ready       *sync.Cond
	packets     map[uint64][]byte
	next        uint64
	current     []byte
	closed      bool
	maxBuffered int
}

func newPacketReader(maxBuffered int) *packetReader {
	if maxBuffered < 1 {
		maxBuffered = 1
	}
	reader := &packetReader{
		packets:     make(map[uint64][]byte),
		maxBuffered: maxBuffered,
	}
	reader.ready = sync.NewCond(&reader.mu)
	return reader
}

func (r *packetReader) Push(sequence uint64, payload []byte) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.closed || sequence < r.next {
		return errPacketSequence
	}
	// Keep a bounded sequence window as well as a bounded packet count.
	// This prevents far-future sequence numbers from pinning reorder slots.
	if sequence-r.next >= uint64(r.maxBuffered) {
		return errPacketSequence
	}
	if _, exists := r.packets[sequence]; exists {
		return errPacketSequence
	}
	if len(r.packets) >= r.maxBuffered {
		return errors.New("XHTTP packet reorder buffer is full")
	}
	r.packets[sequence] = append([]byte(nil), payload...)
	r.ready.Signal()
	return nil
}

func (r *packetReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	for len(r.current) == 0 {
		if payload, exists := r.packets[r.next]; exists {
			delete(r.packets, r.next)
			r.current = payload
			if len(r.current) == 0 {
				r.next++
				continue
			}
			break
		}
		if r.closed {
			return 0, io.EOF
		}
		r.ready.Wait()
	}

	n := copy(p, r.current)
	r.current = r.current[n:]
	if len(r.current) == 0 {
		r.next++
	}
	return n, nil
}

func (r *packetReader) Close() error {
	r.mu.Lock()
	r.closed = true
	r.ready.Broadcast()
	r.mu.Unlock()
	return nil
}
