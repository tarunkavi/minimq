package main

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

const (
	waitTime  = 5 * time.Second       // for something that should happen
	quietTime = 50 * time.Millisecond // for something that should not
)

func startQueue(t *testing.T, maxMessages int) (q *Queue, dir string) {
	t.Helper()
	dir = t.TempDir()
	q = NewQueue("q", maxMessages, openWAL(t, dir, "q"))
	go q.Run()
	t.Cleanup(func() { close(q.mailbox) })
	return q, dir
}

func publish(t *testing.T, q *Queue, messages ...string) {
	t.Helper()
	for _, body := range messages {
		if err := q.Publish([]byte(body)); err != nil {
			t.Fatalf("publish %q: %v", body, err)
		}
	}
}

func subscribe(q *Queue, needsAck bool) *Subscriber {
	sub := NewSubscriber("s", "/queue/q", q, needsAck)
	q.Subscribe(sub)
	return sub
}

// take does what forward does: it takes one message and tells the queue there is room again.
func take(t *testing.T, sub *Subscriber, want string) Message {
	t.Helper()
	select {
	case msg, ok := <-sub.outputData:
		if !ok {
			t.Fatalf("subscriber was closed, want %q", want)
		}
		sub.queue.Ready()
		if string(msg.body) != want {
			t.Fatalf("got %q, want %q", msg.body, want)
		}
		return msg
	case <-time.After(waitTime):
		t.Fatalf("no message, want %q", want)
	}
	return Message{}
}

func takeNothing(t *testing.T, sub *Subscriber) {
	t.Helper()
	select {
	case msg, ok := <-sub.outputData:
		if ok {
			t.Fatalf("got unexpected message %q", msg.body)
		}
	case <-time.After(quietTime):
	}
}

func ack(t *testing.T, sub *Subscriber, msg Message) {
	t.Helper()
	if err := sub.queue.Ack(sub, msg.id); err != nil {
		t.Fatalf("ack %d: %v", msg.id, err)
	}
}

func TestQueueKeepsOrder(t *testing.T) {
	for _, needsAck := range []bool{false, true} {
		q, _ := startQueue(t, 10)
		publish(t, q, "a", "b")
		sub := subscribe(q, needsAck)
		publish(t, q, "c")
		for i, want := range []string{"a", "b", "c"} {
			if msg := take(t, sub, want); msg.id != uint64(i+1) {
				t.Errorf("%q has id %d, want %d", want, msg.id, i+1)
			}
		}
	}
}

func TestQueueFull(t *testing.T) {
	q, dir := startQueue(t, 2)
	publish(t, q, "a", "b")
	if err := q.Publish([]byte("c")); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("got %v, want ErrQueueFull", err)
	}
	checkLoad(t, dir, "q", 2, "a", "b") // the rejected message must not come back after a restart

	sub := subscribe(q, false)
	take(t, sub, "a")
	take(t, sub, "b")
	publish(t, q, "d")
	take(t, sub, "d")
}

func TestQueueRejectsMessageItCannotSave(t *testing.T) {
	q, _ := startQueue(t, 10)
	q.wal.file.Close()
	if err := q.Publish([]byte("a")); !errors.Is(err, ErrNotSaved) {
		t.Fatalf("got %v, want ErrNotSaved", err)
	}
	takeNothing(t, subscribe(q, false))
}

func TestQueueSkipsBusySubscriber(t *testing.T) {
	q, _ := startQueue(t, 10)
	busy := subscribe(q, true)
	publish(t, q, "a") // fills busy's only slot
	free := subscribe(q, true)
	publish(t, q, "b", "c") // c has to wait: both slots are full
	take(t, free, "b")
	take(t, free, "c")
	take(t, busy, "a")
	takeNothing(t, busy)
}

func TestAckInAnyOrder(t *testing.T) {
	q, dir := startQueue(t, 10)
	sub := subscribe(q, true)
	publish(t, q, "a", "b", "c")
	a, b, c := take(t, sub, "a"), take(t, sub, "b"), take(t, sub, "c")
	checkLoad(t, dir, "q", 3, "a", "b", "c") // delivered is not finished
	ack(t, sub, c)
	ack(t, sub, a)
	checkLoad(t, dir, "q", 3, "b")
	ack(t, sub, b)
	checkLoad(t, dir, "q", 3)
}

func TestAckRejected(t *testing.T) {
	q, _ := startQueue(t, 10)
	owner := subscribe(q, true)
	publish(t, q, "a", "b")
	a, b := take(t, owner, "a"), take(t, owner, "b")
	other := subscribe(q, true)
	ack(t, owner, a)

	tests := []struct {
		name string
		sub  *Subscriber
		id   uint64
	}{
		{"unknown message", owner, 99},
		{"second ACK", owner, a.id},
		{"another subscriber's message", other, b.id},
	}
	for _, tt := range tests {
		if err := q.Ack(tt.sub, tt.id); !errors.Is(err, ErrNotUnacked) {
			t.Errorf("%s: got %v, want ErrNotUnacked", tt.name, err)
		}
	}
	ack(t, owner, b) // still the owner's after the rejected ACK
}

func TestAckNotSavedIsRedelivered(t *testing.T) {
	q, _ := startQueue(t, 10)
	sub := subscribe(q, true)
	publish(t, q, "a")
	msg := take(t, sub, "a")
	q.wal.file.Close()
	if err := q.Ack(sub, msg.id); !errors.Is(err, ErrAckNotSaved) {
		t.Fatalf("got %v, want ErrAckNotSaved", err)
	}
	q.Unsubscribe(sub)
	take(t, subscribe(q, true), "a")
}

func TestRedeliveryKeepsOrder(t *testing.T) {
	q, _ := startQueue(t, 100)
	leaver := subscribe(q, true)
	var want []string
	for i := range 20 { // enough that map order would almost never be right by luck
		body := fmt.Sprintf("m%d", i)
		publish(t, q, body)
		msg := take(t, leaver, body)
		if i%5 == 0 {
			ack(t, leaver, msg)
		} else {
			want = append(want, body)
		}
	}
	publish(t, q, "in slot", "waiting")
	want = append(want, "in slot", "waiting")

	q.Unsubscribe(leaver)
	next := subscribe(q, true)
	for _, body := range want {
		take(t, next, body)
	}
	takeNothing(t, next)
}

func TestRedeliveryToConnectedSubscriber(t *testing.T) {
	q, _ := startQueue(t, 10)
	leaver := subscribe(q, true)
	publish(t, q, "a")
	a := take(t, leaver, "a")
	stayer := subscribe(q, true)
	q.Unsubscribe(leaver)
	if got := take(t, stayer, "a"); got.id != a.id {
		t.Errorf("redelivered with id %d, want %d", got.id, a.id)
	}
	if err := q.Ack(leaver, a.id); !errors.Is(err, ErrNotUnacked) {
		t.Errorf("the old subscriber's ACK: got %v, want ErrNotUnacked", err)
	}
	ack(t, stayer, a)
}

func TestLeavingKeepsOtherSubscribersMessages(t *testing.T) {
	q, _ := startQueue(t, 10)
	stayer := subscribe(q, true)
	publish(t, q, "a")
	a := take(t, stayer, "a")
	leaver := subscribe(q, true)
	q.Unsubscribe(leaver)
	takeNothing(t, stayer)
	ack(t, stayer, a)
}

func TestAutoAckIsNotRedelivered(t *testing.T) {
	q, dir := startQueue(t, 10)
	sub := subscribe(q, false)
	publish(t, q, "a")
	msg := take(t, sub, "a")
	if err := q.Ack(sub, msg.id); !errors.Is(err, ErrNotUnacked) {
		t.Errorf("ACK from an auto subscriber: got %v, want ErrNotUnacked", err)
	}
	q.Unsubscribe(sub)
	takeNothing(t, subscribe(q, false))
	checkLoad(t, dir, "q", 1)
}

func TestQueueConcurrently(t *testing.T) {
	const producers, consumers, each = 8, 5, 100
	const total = producers * each
	q, dir := startQueue(t, total)
	received := make(chan string, 2*total)
	for range consumers {
		sub := subscribe(q, true)
		go func() {
			for msg := range sub.outputData {
				q.Ready()
				if err := q.Ack(sub, msg.id); err != nil {
					t.Errorf("ack %d: %v", msg.id, err)
				}
				received <- string(msg.body)
			}
		}()
		defer q.Unsubscribe(sub)
	}
	var wg sync.WaitGroup
	for p := range producers {
		wg.Go(func() {
			for i := range each {
				if err := q.Publish(fmt.Appendf(nil, "%d-%d", p, i)); err != nil {
					t.Errorf("publish: %v", err)
				}
			}
		})
	}
	wg.Wait()

	seen := make(map[string]bool)
	for range total {
		select {
		case body := <-received:
			if seen[body] {
				t.Errorf("%s was delivered twice", body)
			}
			seen[body] = true
		case <-time.After(waitTime):
			t.Fatalf("only %d of %d messages arrived", len(seen), total)
		}
	}
	checkLoad(t, dir, "q", total)
}
