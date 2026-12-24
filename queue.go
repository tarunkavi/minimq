package main

import (
	"errors"
	"log"
	"math/rand/v2"
)

var (
	ErrQueueFull = errors.New("queue is full")
	ErrNotSaved  = errors.New("could not save message")
)

type OpKind int

const (
	OpEnqueue OpKind = iota
	OpSubscribe
	OpUnsubscribe
	OpReady
)

type QueueOp struct {
	Kind   OpKind
	Body   []byte
	Sub    *Subscriber
	Result chan<- error // OpEnqueue only: nil means the message was stored
}

type Queue struct {
	name        string
	maxMessages int
	messages    [][]byte // not sure how efficient is the slices internally as a queue
	mailbox     chan QueueOp
	subs        []*Subscriber
	wal         *WAL // only Run writes to it
}

func NewQueue(name string, maxMessages int, wal *WAL) *Queue {
	return &Queue{
		name:        name,
		maxMessages: maxMessages,
		mailbox:     make(chan QueueOp),
		wal:         wal,
	}
}

// The methods below are how other goroutines talk to the queue. Each one puts an
// operation in the mailbox and waits until Run takes it.

// Publish returns nil once the message is stored, ErrQueueFull if there is no room,
func (q *Queue) Publish(body []byte) error {
	result := make(chan error, 1) // room for the answer, so Run never waits for us
	q.mailbox <- QueueOp{Kind: OpEnqueue, Body: body, Result: result}
	return <-result
}

func (q *Queue) Subscribe(sub *Subscriber) {
	q.mailbox <- QueueOp{Kind: OpSubscribe, Sub: sub}
}

func (q *Queue) Unsubscribe(sub *Subscriber) {
	q.mailbox <- QueueOp{Kind: OpUnsubscribe, Sub: sub}
}

// Ready tells the queue that a subscriber has room for another message.
func (q *Queue) Ready() {
	q.mailbox <- QueueOp{Kind: OpReady}
}

// Run owns the queue's data. Everything below it is only called from this goroutine.
func (q *Queue) Run() {
	for op := range q.mailbox {
		switch op.Kind {
		case OpEnqueue:
			log.Printf("queue %s received: %q", q.name, op.Body)
			if len(q.messages) >= q.maxMessages {
				log.Printf("queue %s: full with %d messages, rejected", q.name, len(q.messages))
				op.Result <- ErrQueueFull
				continue
			}
			if err := q.wal.Append(op.Body); err != nil {
				log.Printf("queue %s: append to WAL: %v", q.name, err) // the client does not get to see the file path
				op.Result <- ErrNotSaved
				continue
			}
			q.Enqueue(op.Body)
			op.Result <- nil // stored
			q.deliver()
		case OpSubscribe:
			q.subs = append(q.subs, op.Sub)
			q.deliver()
			log.Printf("queue %s: subscriber added, %d total", q.name, len(q.subs))
		case OpUnsubscribe:
			q.removeSub(op.Sub)
			close(op.Sub.outputData)
			log.Printf("queue %s: subscriber removed, %d total", q.name, len(q.subs))
		case OpReady:
			q.deliver()
		default:
			log.Printf("queue %s: unknown op %d", q.name, op.Kind)
		}
	}
}

func (q *Queue) deliver() {
	for len(q.messages) > 0 && len(q.subs) > 0 {
		if !q.sendToAnySub(q.messages[0]) {
			return // every subscriber is busy, the message stays at the front of the queue
		}
		q.Dequeue()
	}
}

// sendToAnySub starts at a random subscriber and tries each one once.
func (q *Queue) sendToAnySub(message []byte) bool {
	start := rand.IntN(len(q.subs)) // make it roundrobin afterwords
	for i := range len(q.subs) {
		if q.subs[(start+i)%len(q.subs)].send(message) {
			return true
		}
	}
	return false
}

// optimization for remove from slice. since a direct remove clause data reallocation of the next n elements
func (q *Queue) removeSub(sub *Subscriber) {
	for i, s := range q.subs {
		if s == sub {
			last := len(q.subs) - 1
			q.subs[i] = q.subs[last]
			q.subs[last] = nil
			q.subs = q.subs[:last]
			return
		}
	}
}

func (q *Queue) Enqueue(msg []byte) {
	q.messages = append(q.messages, msg)
}

func (q *Queue) Dequeue() ([]byte, bool) {
	if len(q.messages) == 0 {
		return nil, false
	}
	msg := q.messages[0]
	q.messages[0] = nil // signal the go's GC to free this
	q.messages = q.messages[1:]
	return msg, true
}
