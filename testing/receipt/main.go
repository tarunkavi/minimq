package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/go-stomp/stomp/v3"
	"github.com/go-stomp/stomp/v3/frame"
)

var (
	addr        = flag.String("addr", "localhost:5672", "server address")
	maxMessages = flag.Int("max", 20, "the server's -max-messages setting")
)

const dest = "/queue/receipt-test"

func dial() *stomp.Conn {
	conn, err := stomp.Dial("tcp", *addr,
		stomp.ConnOpt.RcvReceiptTimeout(3*time.Second),
		stomp.ConnOpt.DisconnectReceiptTimeout(3*time.Second),
		stomp.ConnOpt.UnsubscribeReceiptTimeout(3*time.Second),
	)
	if err != nil {
		log.Fatalf("connect: %v", err)
	}
	return conn
}

// send waits for the RECEIPT.
func send(conn *stomp.Conn, body string) error {
	return conn.Send(dest, "text/plain", []byte(body), stomp.SendOpt.Receipt)
}

func fill() error {
	conn := dial()
	for i := range *maxMessages {
		if err := send(conn, fmt.Sprintf("m%d", i)); err != nil {
			return fmt.Errorf("message %d: %w", i, err)
		}
	}
	return conn.Disconnect()
}

func overflow() error {
	conn := dial()
	defer conn.MustDisconnect()
	err := send(conn, "too many")
	if err == nil {
		return fmt.Errorf("the message was accepted")
	}
	if !strings.Contains(err.Error(), "full") {
		return fmt.Errorf("got error %q, want one that says the queue is full", err)
	}
	return nil
}

func drain() error {
	conn := dial()
	sub, err := conn.Subscribe(dest, stomp.AckAuto, stomp.SubscribeOpt.Header(frame.Receipt, "sub-receipt"))
	if err != nil {
		return err
	}
	for i := range *maxMessages {
		select {
		case msg := <-sub.C:
			if msg.Err != nil {
				return msg.Err
			}
			if want := fmt.Sprintf("m%d", i); string(msg.Body) != want {
				return fmt.Errorf("got %q, want %q", msg.Body, want)
			}
		case <-time.After(3 * time.Second):
			return fmt.Errorf("got %d of %d messages", i, *maxMessages)
		}
	}
	if err := send(conn, "after"); err != nil {
		return fmt.Errorf("send after draining: %w", err)
	}
	if msg := <-sub.C; msg.Err != nil || string(msg.Body) != "after" {
		return fmt.Errorf("got %q, %v, want %q", msg.Body, msg.Err, "after")
	}
	if err := sub.Unsubscribe(); err != nil {
		return fmt.Errorf("unsubscribe: %w", err)
	}
	return conn.Disconnect()
}

func main() {
	flag.Parse()
	failed := false
	check := func(name string, err error) {
		if err != nil {
			fmt.Printf("FAIL: %s: %v\n", name, err)
			failed = true
			return
		}
		fmt.Printf("PASS: %s\n", name)
	}
	check("SEND and DISCONNECT get a RECEIPT", fill())
	check("a full queue rejects the next message with ERROR", overflow())
	check("the stored messages arrive in order, then sending works again", drain())
	if failed {
		os.Exit(1)
	}
}
