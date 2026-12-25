package main

import (
	"cmp"
	"errors"
	"log"
	"math/rand/v2"
	"slices"
)

var (
	ErrQueueFull   = errors.New("queue is full")
	ErrNotSaved    = errors.New("could not save message")
	ErrAckNotSaved = errors.New("could not save the ACK")
	ErrNotUnacked  = errors.New("message is not waiting for an ACK from this subscription")
)

type OpKind int

const (
	OpEnqueue OpKind = iota
	OpSubscribe
	OpUnsubscribe
	OpReady
	OpAck
)

type QueueOp struct {
	Kind   OpKind
	Body   []byte
	Sub    *Subscriber
	MsgID  uint64       // OpAck only
	Result chan<- error // OpEnqueue and OpAck only: nil means it worked
}

type Message struct {
	id   uint64 // unique within its queue, counts up from 1
	body []byte
}

// delivery is a message that was sent and is waiting for its ACK.
type delivery struct {
	msg Message
	sub *Subscriber // who has to send the ACK
}

/*
Esentially reader writer problem that we face for queues like this are solved by mailbox channel (many writers, one reader: Run)
*/
type Queue struct {
	name        string
	maxMessages int
	messages    []Message           // not sure how efficient is the slices internally as a queue
	lastID      uint64              // id of the newest message
	unacked     map[uint64]delivery // by message id, only for subscribers that send ACKs
	mailbox     chan QueueOp
	subs        []*Subscriber
	wal         *WAL // only Run writes to it
}

func NewQueue(name string, maxMessages int, wal *WAL) *Queue {
	return &Queue{
		name:        name,
		maxMessages: maxMessages,
		unacked:     make(map[uint64]delivery),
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

// Ack deletes a message that sub has finished processing. It returns ErrNotUnacked
// if sub is not holding that message.
func (q *Queue) Ack(sub *Subscriber, msgID uint64) error {
	result := make(chan error, 1) // room for the answer, so Run never waits for us
	q.mailbox <- QueueOp{Kind: OpAck, Sub: sub, MsgID: msgID, Result: result}
	return <-result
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
			msg := Message{id: q.lastID + 1, body: op.Body}
			if err := q.wal.Append(recordEnqueue, msg); err != nil {
				log.Printf("queue %s: append to WAL: %v", q.name, err) // the client does not get to see the file path
				op.Result <- ErrNotSaved
				continue
			}
			q.Enqueue(msg)
			op.Result <- nil // stored
			q.deliver()
		case OpSubscribe:
			q.subs = append(q.subs, op.Sub)
			q.deliver()
			log.Printf("queue %s: subscriber added, %d total", q.name, len(q.subs))
		case OpUnsubscribe:
			q.removeSub(op.Sub)
			close(op.Sub.outputData)
			requeued := q.requeue(op.Sub)
			log.Printf("queue %s: subscriber removed, %d total, %d messages requeued", q.name, len(q.subs), requeued)
			q.deliver() // another subscriber may be free to take them
		case OpReady: // forward saying that i am ready to receive a new message
			q.deliver()
		case OpAck:
			d, ok := q.unacked[op.MsgID]
			if !ok || d.sub != op.Sub {
				op.Result <- ErrNotUnacked
				continue
			}
			if err := q.wal.Append(recordDequeue, Message{id: op.MsgID}); err != nil {
				log.Printf("queue %s: append to WAL: %v", q.name, err)
				op.Result <- ErrAckNotSaved // the message stays in unacked
				continue
			}
			delete(q.unacked, op.MsgID)
			op.Result <- nil
			log.Printf("queue %s: message %d acked, %d still unacked", q.name, op.MsgID, len(q.unacked))
		default:
			log.Printf("queue %s: unknown op %d", q.name, op.Kind)
		}
	}
}

func (q *Queue) deliver() {
	for len(q.messages) > 0 && len(q.subs) > 0 {
		msg := q.messages[0]
		sub := q.sendToAnySub(msg)
		if sub == nil {
			return // every subscriber is busy, the message stays at the front of the queue
		}
		q.Dequeue()
		if sub.needsAck {
			q.unacked[msg.id] = delivery{msg: msg, sub: sub}
		} else if err := q.wal.Append(recordDequeue, Message{id: msg.id}); err != nil { // no ACK will come, so it is done now
			// too late to take it back: it is sent again after a restart
			log.Printf("queue %s: append to WAL: %v", q.name, err)
		}
	}
}

// sendToAnySub starts at a random subscriber and tries each one once.
// It returns the one that took the message, or nil if all are busy.
func (q *Queue) sendToAnySub(msg Message) *Subscriber {
	start := rand.IntN(len(q.subs)) // make it roundrobin afterwords
	for i := range len(q.subs) {
		sub := q.subs[(start+i)%len(q.subs)]
		if sub.send(msg) {
			return sub
		}
	}
	return nil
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

func (q *Queue) requeue(sub *Subscriber) int {
	before := len(q.messages)
	for id, d := range q.unacked {
		if d.sub == sub {
			delete(q.unacked, id)
			q.messages = append(q.messages, d.msg)
		}
	}
	slices.SortFunc(q.messages, func(a, b Message) int { return cmp.Compare(a.id, b.id) })
	return len(q.messages) - before
}

func (q *Queue) Enqueue(msg Message) {
	q.lastID = msg.id
	q.messages = append(q.messages, msg)
}

func (q *Queue) Dequeue() (Message, bool) {
	if len(q.messages) == 0 {
		return Message{}, false
	}
	msg := q.messages[0]
	q.messages[0] = Message{} // signal the go's GC to free this
	q.messages = q.messages[1:]
	return msg, true
}
