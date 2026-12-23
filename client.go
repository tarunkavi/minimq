package main

import (
	"context"
	"io"
	"log"
	"net"
	"slices"
	"strconv"
	"strings"

	"github.com/go-stomp/stomp/v3/frame"
)

const stompVersion = "1.2"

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
		sub.queue.mailbox <- QueueOp{Kind: OpUnsubscribe, Sub: sub}
		delete(c.subs, id)
	}
	c.conn.Close()
}

func (c *Client) handleFrame(f *frame.Frame) {
	addr := c.conn.RemoteAddr()
	switch f.Command {
	case frame.CONNECT, frame.STOMP:
		c.handleConnect(f)
	case frame.SEND:
		name := strings.TrimPrefix(f.Header.Get(frame.Destination), "/queue/")
		queue, ok := c.server.getQueue(name)
		if !ok {
			queue = c.server.insertQueue(name)
		}
		queue.mailbox <- QueueOp{Kind: OpEnqueue, Body: f.Body}
	case frame.SUBSCRIBE:
		id := f.Header.Get(frame.Id)
		if _, exists := c.subs[id]; exists {
			log.Printf("from %s: subscription id %q already in use", addr, id)
			return
		}
		destination := f.Header.Get(frame.Destination)
		name := strings.TrimPrefix(destination, "/queue/")
		queue, ok := c.server.getQueue(name)
		if !ok {
			queue = c.server.insertQueue(name)
		}
		sub := &Subscriber{
			id:          id,
			destination: destination,
			queue:       queue,
			outputData:  make(chan []byte, 1),
		}
		c.subs[id] = sub
		go c.forward(sub)
		queue.mailbox <- QueueOp{Kind: OpSubscribe, Sub: sub}
	case frame.UNSUBSCRIBE:
		id := f.Header.Get(frame.Id)
		sub, ok := c.subs[id]
		if !ok {
			log.Printf("from %s: no subscription with id %q", addr, id)
			return
		}
		sub.queue.mailbox <- QueueOp{Kind: OpUnsubscribe, Sub: sub}
		delete(c.subs, id)
	default:
		log.Printf("from %s: operation not known: %s", addr, f.Command)
	}
}

// handleConnect answers CONNECTED, or ERROR if the client does not speak our STOMP version.
func (c *Client) handleConnect(f *frame.Frame) {
	versions := strings.Split(f.Header.Get(frame.AcceptVersion), ",")
	if !slices.Contains(versions, stompVersion) {
		c.reply(frame.New(frame.ERROR,
			frame.Version, stompVersion,
			frame.Message, "unsupported version, this server speaks STOMP "+stompVersion,
		))
		return
	}
	c.reply(frame.New(frame.CONNECTED,
		frame.Version, stompVersion,
		frame.HeartBeat, "0,0", // no heartbeats
	))
}

// reply hands a frame to the writer, or gives up if the connection is closing.
func (c *Client) reply(f *frame.Frame) {
	select {
	case c.outgoing <- f:
	case <-c.ctx.Done():
	}
}

// forward to
func (c *Client) forward(sub *Subscriber) {
	count := 0
	for data := range sub.outputData { //this is read only hence no need of any mutex for the writes in handleFrame.
		sub.queue.mailbox <- QueueOp{Kind: OpReady} // the slot in outputData is free again, so the queue can deliver the next message
		f := frame.New(frame.MESSAGE,
			frame.Subscription, sub.id,
			frame.Destination, sub.destination,
			frame.MessageId, sub.id+"-"+strconv.Itoa(count),
		)
		count++
		f.Body = data
		select {
		case c.outgoing <- f:
		case <-c.ctx.Done():
			// connection is closing: drop the message but keep reading until the queue closes outputData
		}
	}
}
