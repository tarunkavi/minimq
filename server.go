package main

import (
	"context"
	"log"
	"net"
	"sync"
)

type Server struct {
	addr     string
	listener net.Listener
	queues   map[string]*Queue
	mu       sync.RWMutex //lock to protect queus map.
}

func NewServer(addr string) *Server {
	return &Server{
		addr:   addr,
		queues: make(map[string]*Queue),
		mu:     sync.RWMutex{},
	}
}

// ListenAndServe runs until ctx is cancelled, then waits for every client to be cleaned up.
func (s *Server) ListenAndServe(ctx context.Context) error {
	listener, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}
	s.listener = listener
	defer listener.Close()
	context.AfterFunc(ctx, func() { listener.Close() }) // makes Accept return
	log.Printf("minimq listening on %s", s.addr)

	var clients sync.WaitGroup
	for {
		conn, err := listener.Accept()
		if ctx.Err() != nil {
			if err == nil {
				conn.Close()
			}
			break
		}
		if err != nil {
			log.Printf("accept: %v", err)
			continue
		}

		clients.Go(NewClient(ctx, conn, s).handleConn)
	}

	log.Printf("shutting down")
	clients.Wait()
	log.Printf("minimq stopped")
	return nil
}

func (s *Server) getQueue(name string) (*Queue, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	q, ok := s.queues[name]
	return q, ok
}

// insertQueue creates the queue and starts its Run goroutine. If another client
// created it first, it returns that one instead of replacing it.
func (s *Server) insertQueue(name string) *Queue {
	s.mu.Lock()
	defer s.mu.Unlock()
	if q, ok := s.queues[name]; ok {
		return q
	}
	q := NewQueue(name)
	s.queues[name] = q
	go q.Run()
	return q
}
