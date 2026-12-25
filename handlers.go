package main

import (
	"errors"
	"fmt"
	"log"
	"slices"
	"strconv"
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
	case frame.ACK:
		err = c.handleAck(f)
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
	needsAck, err := parseAckMode(f.Header.Get(frame.Ack))
	if err != nil {
		return err
	}
	destination := f.Header.Get(frame.Destination)
	queue, err := c.server.queue(destination)
	if err != nil {
		return err
	}
	sub := NewSubscriber(id, destination, queue, needsAck)
	c.subs[id] = sub
	go c.forward(sub)
	sub.queue.Subscribe(sub)
	return nil
}

// parseAckMode reads the ack header of a SUBSCRIBE frame and reports whether the
// subscriber will ACK its messages.
func parseAckMode(mode string) (needsAck bool, err error) {
	switch mode {
	case "", frame.AckAuto: // auto is the default in STOMP
		return false, nil
	case frame.AckClientIndividual:
		return true, nil
	default: // includes frame.AckClient, where one ACK covers all earlier messages too
		return false, fmt.Errorf("ack mode %q not supported, use auto or client-individual", mode)
	}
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

// handleAck reads an id such as 3-42, which forward put in the MESSAGE's ack header:
// subscription 3, message 42.
func (c *Client) handleAck(f *frame.Frame) error {
	id := f.Header.Get(frame.Id)
	dash := strings.LastIndex(id, "-") // the last one, because a subscription id can contain dashes too
	if dash < 0 {
		return fmt.Errorf("ack: invalid id %q", id)
	}
	msgID, err := strconv.ParseUint(id[dash+1:], 10, 64)
	if err != nil {
		return fmt.Errorf("ack: invalid id %q", id)
	}
	sub, ok := c.subs[id[:dash]]
	if !ok {
		return fmt.Errorf("ack %q: no such subscription", id)
	}
	if err := sub.queue.Ack(sub, msgID); err != nil {
		return fmt.Errorf("ack %q: %w", id, err)
	}
	return nil
}
