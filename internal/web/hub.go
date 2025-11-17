package web

import (
	"context"
	"sync"
)

// Hub distributes serialized snapshots to registered subscribers.
type Hub struct {
	broadcast  chan []byte
	register   chan chan []byte
	unregister chan chan []byte
	mu         sync.Mutex
	closed     bool
}

// NewHub constructs a Hub.
func NewHub() *Hub {
	return &Hub{
		broadcast:  make(chan []byte, 32),
		register:   make(chan chan []byte),
		unregister: make(chan chan []byte),
	}
}

// Run processes hub events until context cancellation.
func (h *Hub) Run(ctx context.Context) {
	clients := make(map[chan []byte]struct{})
	for {
		select {
		case <-ctx.Done():
			h.shutdown(clients)
			return
		case ch := <-h.register:
			clients[ch] = struct{}{}
		case ch := <-h.unregister:
			if _, ok := clients[ch]; ok {
				delete(clients, ch)
				close(ch)
			}
		case payload := <-h.broadcast:
			for ch := range clients {
				select {
				case ch <- payload:
				default:
				}
			}
		}
	}
}

// Publish enqueues a payload for all subscribers.
func (h *Hub) Publish(payload []byte) {
	select {
	case h.broadcast <- payload:
	default:
	}
}

func (h *Hub) shutdown(clients map[chan []byte]struct{}) {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return
	}
	h.closed = true
	h.mu.Unlock()
	for ch := range clients {
		close(ch)
	}
}

// Subscribe registers a new subscriber channel.
func (h *Hub) Subscribe() chan []byte {
	ch := make(chan []byte, 16)
	h.register <- ch
	return ch
}

// Unsubscribe removes a subscriber channel.
func (h *Hub) Unsubscribe(ch chan []byte) {
	h.unregister <- ch
}
