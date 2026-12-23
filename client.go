package main

import (
	"context"
	"io"
	"log"
	"net"

	"github.com/go-stomp/stomp/v3/frame"
)

/*
Outgoing is the channel to write back to client.
outputdata is a channel intermediatery used by queue to write to the outgoing channel to write

*/

type Client struct {
	conn     net.Conn
	codec    *StompCodec
	outgoing chan *frame.Frame
	server   *Server
	subs     map[string]*Subscriber
	ctx      context.Context
	cancel   context.CancelFunc
	failed   bool // an ERROR was sent, only handleConn touches this
}

func NewClient(parent context.Context, conn net.Conn, server *Server) *Client {
	ctx, cancel := context.WithCancel(parent) // cancelled when the server shuts down
	return &Client{
		conn:     conn,
		codec:    NewStompCodec(conn),
		outgoing: make(chan *frame.Frame),
		subs:     make(map[string]*Subscriber),
		ctx:      ctx,
		cancel:   cancel,
		server:   server,
	}
}

func (c *Client) startWriter() {
	go func() {
		for {
			select {
			case <-c.ctx.Done():
				return
			case f := <-c.outgoing:
				if err := c.codec.WriteFrame(f); err != nil {
					log.Printf("write to %s: %v", c.conn.RemoteAddr(), err)
					c.conn.Close() //not c.Close() because c.Close() is touching the map this might cause some data races
					c.cancel()
					return
				}
				if f.Command == frame.ERROR { // STOMP requires closing the connection after an ERROR
					c.conn.Close()
					c.cancel()
					return
				}
			}
		}
	}()
}

func (c *Client) handleConn() {
	defer c.Close()

	addr := c.conn.RemoteAddr()
	log.Printf("client connected: %s", addr)

	c.startWriter()
	context.AfterFunc(c.ctx, func() { c.conn.Close() }) // makes ReadFrame return

	for {
		f, err := c.codec.ReadFrame()
		if err != nil {
			if err != io.EOF && c.ctx.Err() == nil {
				log.Printf("read from %s: %v", addr, err)
			}
			break
		}

		log.Printf("from %s: command=%s", addr, f.Command)
		for i := 0; i < f.Header.Len(); i++ {
			key, value := f.Header.GetAt(i)
			log.Printf("  header %s=%s", key, value)
		}
		log.Printf("  body %q", f.Body)

		c.handleFrame(f)
	}

	log.Printf("client disconnected: %s", addr)
}

func (c *Client) Close() {
	c.cancel()
	for id, sub := range c.subs {
		sub.queue.Unsubscribe(sub)
		delete(c.subs, id)
	}
	c.conn.Close()
}

// reply hands a frame to the writer, or gives up if the connection is closing.
func (c *Client) reply(f *frame.Frame) {
	select {
	case c.outgoing <- f:
	case <-c.ctx.Done():
	}
}
