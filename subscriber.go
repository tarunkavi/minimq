package main

import (
	"strconv"

	"github.com/go-stomp/stomp/v3/frame"
)

type Subscriber struct {
	id          string
	destination string
	queue       *Queue
	outputData  chan Message
	needsAck    bool
}

func NewSubscriber(id, destination string, queue *Queue, needsAck bool) *Subscriber {
	return &Subscriber{
		id:          id,
		destination: destination,
		queue:       queue,
		outputData:  make(chan Message, 1),
		needsAck:    needsAck,
	}
}

func (s *Subscriber) send(msg Message) bool {
	select {
	case s.outputData <- msg:
		return true
	default:
		return false
	}
}

// forward takes a subscription's messages from the queue and hands them to the writer as MESSAGE frames.
func (c *Client) forward(sub *Subscriber) {
	count := 0
	for msg := range sub.outputData {
		sub.queue.Ready()
		f := frame.New(frame.MESSAGE,
			frame.Subscription, sub.id,
			frame.Destination, sub.destination,
			frame.MessageId, sub.id+"-"+strconv.Itoa(count),
			frame.ContentLength, strconv.Itoa(len(msg.body)), // without it, a zero byte in the body would end the frame early
		)
		if sub.needsAck {
			f.Header.Add(frame.Ack, sub.id+"-"+strconv.FormatUint(msg.id, 10)) // the client sends this back in its ACK
		}
		count++
		f.Body = msg.body
		select {
		case c.outgoing <- f:
		case <-c.ctx.Done():
			// connection is closing: drop the message but keep reading until the queue closes outputData
		}
	}
}
