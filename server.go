package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"strings"
	"sync"
)

type Server struct {
	cfg    Config
	wals   *WALStore
	queues map[string]*Queue
	mu     sync.RWMutex //lock to protect queus map.
}

func NewServer(cfg Config, wals *WALStore) *Server {
	return &Server{
		cfg:    cfg,
		wals:   wals,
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
// for a destination opens its WAL, loads the messages left in it, and starts the Run goroutine.
func (s *Server) queue(destination string) (*Queue, error) {
	name := strings.TrimPrefix(destination, "/queue/")

	s.mu.RLock()
	q, ok := s.queues[name]
	s.mu.RUnlock()
	if ok {
		return q, nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if q, ok := s.queues[name]; ok { // another client created it in the meantime
		return q, nil
	}

	wal, err := NewWAL(s.wals.dir, name)
	if err != nil {
		log.Printf("open WAL for queue %q: %v", name, err) // the client does not get to see the file path
		return nil, fmt.Errorf("could not open queue %q", name)
	}
	messages, lastID, err := wal.Load()
	if err != nil {
		wal.file.Close()
		log.Printf("load WAL for queue %q: %v", name, err)
		return nil, fmt.Errorf("could not open queue %q", name)
	}
	s.wals.Register(name, wal)

	q = NewQueue(name, s.cfg.MaxMessages, wal)
	q.messages, q.lastID = messages, lastID // Run has not started yet, so this is safe
	log.Printf("queue %s: %d messages loaded from the WAL", name, len(messages))
	s.queues[name] = q
	go q.Run()
	return q, nil
}
