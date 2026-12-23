package main

import (
	"log"
	"slices"
	"strings"

	"github.com/go-stomp/stomp/v3/frame"
)

const stompVersion = "1.2"

func (c *Client) handleFrame(f *frame.Frame) {
	switch f.Command {
	case frame.CONNECT, frame.STOMP:
		c.handleConnect(f)
	case frame.SEND:
		c.handleSend(f)
	case frame.SUBSCRIBE:
		c.handleSubscribe(f)
	case frame.UNSUBSCRIBE:
		c.handleUnsubscribe(f)
	default:
		log.Printf("from %s: operation not known: %s", c.conn.RemoteAddr(), f.Command)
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

func (c *Client) handleSend(f *frame.Frame) {
	c.server.queue(f.Header.Get(frame.Destination)).Publish(f.Body)
}

func (c *Client) handleSubscribe(f *frame.Frame) {
	id := f.Header.Get(frame.Id)
	if _, exists := c.subs[id]; exists {
		log.Printf("from %s: subscription id %q already in use", c.conn.RemoteAddr(), id)
		return
	}
	destination := f.Header.Get(frame.Destination)
	sub := NewSubscriber(id, destination, c.server.queue(destination))
	c.subs[id] = sub
	go c.forward(sub)
	sub.queue.Subscribe(sub)
}

func (c *Client) handleUnsubscribe(f *frame.Frame) {
	id := f.Header.Get(frame.Id)
	sub, ok := c.subs[id]
	if !ok {
		log.Printf("from %s: no subscription with id %q", c.conn.RemoteAddr(), id)
		return
	}
	sub.queue.Unsubscribe(sub)
	delete(c.subs, id)
}
