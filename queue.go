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
	id   uint64
	body []byte
}

// delivery is a message that was sent and is waiting for its ACK.
type delivery struct {
	msg Message
	sub *Subscriber
}

type Queue struct {
	name        string
	maxMessages int
	messages    []Message
	lastID      uint64
	unacked     map[uint64]delivery
	mailbox     chan QueueOp
	subs        []*Subscriber
	wal         *WAL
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

func (q *Queue) Ready() {
	q.mailbox <- QueueOp{Kind: OpReady}
}

func (q *Queue) Ack(sub *Subscriber, msgID uint64) error {
	result := make(chan error, 1)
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
				log.Printf("queue %s: append to WAL: %v", q.name, err)
				op.Result <- ErrNotSaved
				continue
			}
			q.Enqueue(msg)
			op.Result <- nil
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
			q.deliver()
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
				op.Result <- ErrAckNotSaved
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
			return
		}
		q.Dequeue()
		if sub.needsAck {
			q.unacked[msg.id] = delivery{msg: msg, sub: sub}
		} else if err := q.wal.Append(recordDequeue, Message{id: msg.id}); err != nil {
			// too late to take it back: it is sent again after a restart
			log.Printf("queue %s: append to WAL: %v", q.name, err)
		}
	}
}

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
