package main

import (
	"errors"
	"fmt"
	"log"
	"slices"
	"strings"
	"time"

	"github.com/go-stomp/stomp/v3/frame"
)

const stompVersion = "1.2"

// handleFrame runs the handler for a frame, then answers the client: ERROR if the
// handler failed, or RECEIPT if it worked and the client asked for one.
func (c *Client) handleFrame(f *frame.Frame) {
	if c.failed {
		return // the writer is about to close the connection
	}

	var err error
	switch f.Command {
	case frame.CONNECT, frame.STOMP:
		err = c.handleConnect(f)
	case frame.SEND:
		err = c.handleSend(f)
	case frame.SUBSCRIBE:
		err = c.handleSubscribe(f)
	case frame.UNSUBSCRIBE:
		c.handleUnsubscribe(f)
	case frame.DISCONNECT:
		// nothing to do: the client closes the connection once it has its RECEIPT
	default:
		err = fmt.Errorf("operation not known: %s", f.Command)
	}

	receipt, wantsReceipt := f.Header.Contains(frame.Receipt)
	if err != nil {
		c.fail(err, receipt)
	} else if wantsReceipt {
		c.reply(frame.New(frame.RECEIPT, frame.ReceiptId, receipt))
	}
}

func (c *Client) fail(err error, receipt string) {
	log.Printf("from %s: %v", c.conn.RemoteAddr(), err)
	c.failed = true
	f := frame.New(frame.ERROR,
		frame.Version, stompVersion,
		frame.Message, err.Error(),
	)
	if receipt != "" {
		f.Header.Add(frame.ReceiptId, receipt)
	}
	c.conn.SetWriteDeadline(time.Now().Add(5 * time.Second)) // do not wait forever for a client that stopped reading
	c.reply(f)
}

func (c *Client) handleConnect(f *frame.Frame) error {
	versions := strings.Split(f.Header.Get(frame.AcceptVersion), ",")
	if !slices.Contains(versions, stompVersion) {
		return errors.New("unsupported version, this server speaks STOMP " + stompVersion)
	}
	c.reply(frame.New(frame.CONNECTED,
		frame.Version, stompVersion,
		frame.HeartBeat, "0,0", // no heartbeats
	))
	return nil
}

func (c *Client) handleSend(f *frame.Frame) error {
	destination := f.Header.Get(frame.Destination)
	queue, err := c.server.queue(destination)
	if err != nil {
		return err
	}
	if err := queue.Publish(f.Body); err != nil {
		return fmt.Errorf("send to %s: %w", destination, err)
	}
	return nil
}

func (c *Client) handleSubscribe(f *frame.Frame) error {
	id := f.Header.Get(frame.Id)
	if _, exists := c.subs[id]; exists {
		return fmt.Errorf("subscription id %q already in use", id)
	}
	destination := f.Header.Get(frame.Destination)
	queue, err := c.server.queue(destination)
	if err != nil {
		return err
	}
	sub := NewSubscriber(id, destination, queue)
	c.subs[id] = sub
	go c.forward(sub)
	sub.queue.Subscribe(sub)
	return nil
}

// handleUnsubscribe ignores an unknown id: the client is already not subscribed.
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
