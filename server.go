package main

import (
	"context"
	"log"
	"net"
	"strings"
	"sync"
)

type Server struct {
	cfg    Config
	queues map[string]*Queue
	mu     sync.RWMutex //lock to protect queus map.
}

func NewServer(cfg Config) *Server {
	return &Server{
		cfg:    cfg,
		queues: make(map[string]*Queue),
	}
}

// ListenAndServe runs until ctx is cancelled, then waits for every client to be cleaned up.
func (s *Server) ListenAndServe(ctx context.Context) error {
	listener, err := net.Listen("tcp", s.cfg.Addr)
	if err != nil {
		return err
	}
	defer listener.Close()
	context.AfterFunc(ctx, func() { listener.Close() }) // makes Accept return
	log.Printf("minimq listening on %s", s.cfg.Addr)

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

// queue returns the queue for a destination such as /queue/orders. The first call
// for a destination creates its queue and starts the Run goroutine.
func (s *Server) queue(destination string) *Queue {
	name := strings.TrimPrefix(destination, "/queue/")

	s.mu.RLock()
	q, ok := s.queues[name]
	s.mu.RUnlock()
	if ok {
		return q
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if q, ok := s.queues[name]; ok { // another client created it in the meantime
		return q
	}
	q = NewQueue(name, s.cfg.MaxMessages)
	s.queues[name] = q
	go q.Run()
	return q
}
