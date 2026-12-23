package main

import (
	"context"
	"flag"
	"fmt"
	"net"
	"os"
	"time"

	"github.com/go-stomp/stomp/v3"
	"github.com/go-stomp/stomp/v3/frame"
)

var addr = flag.String("addr", "localhost:5672", "server address")

const dest = "/queue/connect-test"

// realClient connects with the go-stomp library, then sends itself a message.
func realClient() error {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	conn, err := stomp.DialWithContext(ctx, "tcp", *addr)
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer conn.MustDisconnect() // Disconnect would wait for a RECEIPT, which the server does not send yet

	sub, err := conn.Subscribe(dest, stomp.AckAuto)
	if err != nil {
		return fmt.Errorf("subscribe: %w", err)
	}
	if err := conn.Send(dest, "text/plain", []byte("hello")); err != nil {
		return fmt.Errorf("send: %w", err)
	}
	select {
	case msg := <-sub.C:
		if msg.Err != nil {
			return msg.Err
		}
		if string(msg.Body) != "hello" {
			return fmt.Errorf("got body %q, want %q", msg.Body, "hello")
		}
		return nil
	case <-ctx.Done():
		return fmt.Errorf("no message received")
	}
}

// oldVersion expects an ERROR frame, then a closed connection.
func oldVersion() error {
	c, err := net.Dial("tcp", *addr)
	if err != nil {
		return err
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(3 * time.Second))
	err = frame.NewWriter(c).Write(frame.New(frame.CONNECT, frame.AcceptVersion, "1.0,1.1", frame.Host, "localhost"))
	if err != nil {
		return err
	}
	r := frame.NewReader(c)
	f, err := r.Read()
	if err != nil {
		return err
	}
	if f == nil || f.Command != frame.ERROR {
		return fmt.Errorf("got %v, want an ERROR frame", f)
	}
	for {
		f, err := r.Read()
		if ne, ok := err.(net.Error); ok && ne.Timeout() {
			return fmt.Errorf("server did not close the connection")
		}
		if err != nil {
			return nil
		}
		if f != nil {
			return fmt.Errorf("got %s after ERROR", f.Command)
		}
	}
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
	check("the go-stomp client connects, subscribes, sends and receives", realClient())
	check("an unsupported version gets ERROR and is disconnected", oldVersion())
	if failed {
		os.Exit(1)
	}
}
