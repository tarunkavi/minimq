package main

import (
	"context"
	"flag"
	"io"
	"log"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-stomp/stomp/v3/frame"
)

func TestMain(m *testing.M) {
	flag.Parse()
	if !testing.Verbose() {
		log.SetOutput(io.Discard)
	}
	os.Exit(m.Run())
}

type testServer struct {
	addr string
	stop func() // what Ctrl+C does; returns when the server has stopped
}

func startServer(t *testing.T, dir string, maxMessages int) *testServer {
	t.Helper()
	free, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := free.Addr().String()
	free.Close()

	wals, err := NewWALStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	server := NewServer(Config{Addr: addr, DataDir: dir, MaxMessages: maxMessages}, wals)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := server.ListenAndServe(ctx); err != nil {
			t.Errorf("ListenAndServe: %v", err)
		}
	}()
	s := &testServer{addr: addr, stop: func() {
		cancel()
		select {
		case <-done:
		case <-time.After(waitTime):
			t.Error("the server did not stop")
		}
	}}
	t.Cleanup(s.stop)

	for deadline := time.Now().Add(waitTime); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		if conn, err := net.Dial("tcp", addr); err == nil {
			conn.Close()
			return s
		}
	}
	t.Fatal("the server did not start")
	return nil
}

type testClient struct {
	t     *testing.T
	conn  net.Conn
	codec *StompCodec
}

func dial(t *testing.T, s *testServer) *testClient {
	t.Helper()
	conn, err := net.Dial("tcp", s.addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return &testClient{t: t, conn: conn, codec: NewStompCodec(conn)}
}

func connect(t *testing.T, s *testServer) *testClient {
	t.Helper()
	c := dial(t, s)
	c.write(frame.CONNECT, "", frame.AcceptVersion, "1.1,1.2", frame.Host, "test")
	c.expect(frame.CONNECTED)
	return c
}

func (c *testClient) write(command, body string, headers ...string) {
	c.t.Helper()
	f := frame.New(command, headers...)
	if body != "" {
		f.Header.Add(frame.ContentLength, strconv.Itoa(len(body)))
		f.Body = []byte(body)
	}
	if err := c.codec.WriteFrame(f); err != nil {
		c.t.Fatalf("write %s: %v", command, err)
	}
}

// request asks for a RECEIPT and waits for it, so the server is done with the frame.
func (c *testClient) request(command, body string, headers ...string) {
	c.t.Helper()
	c.write(command, body, append(headers, frame.Receipt, "r-"+command)...)
	if got := c.expect(frame.RECEIPT).Header.Get(frame.ReceiptId); got != "r-"+command {
		c.t.Fatalf("receipt-id %q, want %q", got, "r-"+command)
	}
}

func (c *testClient) send(queue string, messages ...string) {
	c.t.Helper()
	for _, body := range messages {
		c.request(frame.SEND, body, frame.Destination, "/queue/"+queue)
	}
}

func (c *testClient) subscribe(id, queue, ackMode string) {
	c.t.Helper()
	c.write(frame.SUBSCRIBE, "", frame.Id, id, frame.Destination, "/queue/"+queue, frame.Ack, ackMode)
}

func (c *testClient) expect(command string) *frame.Frame {
	c.t.Helper()
	c.conn.SetReadDeadline(time.Now().Add(waitTime))
	f, err := c.codec.ReadFrame()
	if err != nil {
		c.t.Fatalf("want %s, got: %v", command, err)
	}
	if f.Command != command {
		c.t.Fatalf("want %s, got %s %v %q", command, f.Command, f.Header, f.Body)
	}
	return f
}

// message expects a MESSAGE with this body and returns its ack header.
func (c *testClient) message(want string) string {
	c.t.Helper()
	f := c.expect(frame.MESSAGE)
	if string(f.Body) != want {
		c.t.Fatalf("got message %q, want %q", f.Body, want)
	}
	return f.Header.Get(frame.Ack)
}

func (c *testClient) quiet() {
	c.t.Helper()
	c.conn.SetReadDeadline(time.Now().Add(quietTime))
	if f, err := c.codec.ReadFrame(); err == nil {
		c.t.Fatalf("got unexpected %s %q", f.Command, f.Body)
	} else if !os.IsTimeout(err) {
		c.t.Fatalf("connection broke: %v", err)
	}
}

func (c *testClient) expectClosed() {
	c.t.Helper()
	c.conn.SetReadDeadline(time.Now().Add(waitTime))
	if f, err := c.codec.ReadFrame(); err == nil {
		c.t.Fatalf("want a closed connection, got %s", f.Command)
	} else if os.IsTimeout(err) {
		c.t.Fatal("the connection is still open")
	}
}

func (c *testClient) expectError(contains string) *frame.Frame {
	c.t.Helper()
	f := c.expect(frame.ERROR)
	if got := f.Header.Get(frame.Message); !strings.Contains(got, contains) {
		c.t.Errorf("ERROR says %q, want it to contain %q", got, contains)
	}
	c.expectClosed()
	return f
}

func TestConnectVersions(t *testing.T) {
	s := startServer(t, t.TempDir(), 10)
	for _, version := range []string{"1.2", "1.0,1.1,1.2"} {
		c := dial(t, s)
		c.write(frame.CONNECT, "", frame.AcceptVersion, version)
		if got := c.expect(frame.CONNECTED).Header.Get(frame.Version); got != "1.2" {
			t.Errorf("accept-version %s: got version %q", version, got)
		}
	}
	for _, version := range []string{"1.0,1.1", ""} {
		c := dial(t, s)
		c.write(frame.CONNECT, "", frame.AcceptVersion, version)
		c.expectError("unsupported version")
	}
}

func TestReceipts(t *testing.T) {
	s := startServer(t, t.TempDir(), 10)
	c := connect(t, s)
	c.request(frame.SUBSCRIBE, "", frame.Id, "s", frame.Destination, "/queue/q", frame.Ack, frame.AckClientIndividual)
	connect(t, s).send("q", "a")
	c.request(frame.ACK, "", frame.Id, c.message("a"))
	c.request(frame.UNSUBSCRIBE, "", frame.Id, "s")
	c.request(frame.UNSUBSCRIBE, "", frame.Id, "s") // unknown by now, which is allowed
	c.request(frame.DISCONNECT, "")
}

func TestBodiesArriveUnchanged(t *testing.T) {
	bodies := map[string]string{
		"text":       "hello",
		"empty":      "",
		"zero bytes": "\x00a\x00b\x00",
		"newlines":   "\n\nMESSAGE\nx:y\n\n",
		"not ASCII":  "hé 🐇",
		"1 MB":       strings.Repeat("0123456789abcde\x00", 1<<16),
	}
	s := startServer(t, t.TempDir(), 10)
	for _, mode := range []string{frame.AckAuto, frame.AckClientIndividual} {
		for name, body := range bodies {
			t.Run(mode+"/"+name, func(t *testing.T) {
				queue := mode + name
				c := connect(t, s)
				c.send(queue, body, "next")
				c.subscribe("s", queue, mode)
				f := c.expect(frame.MESSAGE)
				if string(f.Body) != body {
					t.Fatalf("got %d bytes, want %d", len(f.Body), len(body))
				}
				if got := f.Header.Get(frame.ContentLength); got != strconv.Itoa(len(body)) {
					t.Errorf("content-length %q, want %d", got, len(body))
				}
				c.message("next") // the frame ended in the right place
			})
		}
	}
}

func TestMessageHeaders(t *testing.T) {
	s := startServer(t, t.TempDir(), 10)
	c := connect(t, s)
	for _, tt := range []struct{ mode, ack string }{
		{"", ""},
		{frame.AckAuto, ""},
		{frame.AckClientIndividual, "my-sub-1"},
	} {
		queue := "headers" + tt.mode
		c.send(queue, "a")
		c.subscribe("my-sub", queue, tt.mode)
		h := c.expect(frame.MESSAGE).Header
		if got, ok := h.Contains(frame.Ack); got != tt.ack || ok != (tt.ack != "") {
			t.Errorf("mode %q: ack header %q (present: %v), want %q", tt.mode, got, ok, tt.ack)
		}
		if h.Get(frame.Subscription) != "my-sub" || h.Get(frame.Destination) != "/queue/"+queue || h.Get(frame.MessageId) == "" {
			t.Errorf("mode %q: wrong headers %v", tt.mode, h)
		}
		if tt.ack != "" {
			c.request(frame.ACK, "", frame.Id, tt.ack) // the subscription id contains a dash too
		}
		c.request(frame.UNSUBSCRIBE, "", frame.Id, "my-sub")
	}
}

func TestSubscribeRejected(t *testing.T) {
	s := startServer(t, t.TempDir(), 10)
	for _, mode := range []string{frame.AckClient, "bogus"} {
		c := connect(t, s)
		c.subscribe("s", "q", mode)
		c.expectError("not supported")
	}
	c := connect(t, s)
	c.subscribe("s", "q", frame.AckAuto)
	c.subscribe("s", "other", frame.AckAuto)
	c.expectError("already in use")
}

func TestAckErrors(t *testing.T) {
	tests := []struct{ name, id, want string }{
		{"no id", "", "invalid id"},
		{"no dash", "42", "invalid id"},
		{"message id is not a number", "s-x", "invalid id"},
		{"message id is negative", "s--1", "no such subscription"},
		{"unknown subscription", "other-1", "no such subscription"},
		{"unknown message", "s-99", "not waiting for an ACK"},
		{"message already ACKed", "s-1", "not waiting for an ACK"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := startServer(t, t.TempDir(), 10)
			c := connect(t, s)
			c.send("q", "a", "b")
			c.subscribe("s", "q", frame.AckClientIndividual)
			c.receiveTwoAckFirst("a", "b")
			c.write(frame.ACK, "", frame.Id, tt.id)
			c.expectError(tt.want)

			next := connect(t, s) // the ERROR closed the connection, so b is redelivered
			next.subscribe("s", "q", frame.AckClientIndividual)
			next.message("b")
			next.quiet()
		})
	}
}

// receiveTwoAckFirst receives both messages and ACKs the first.
func (c *testClient) receiveTwoAckFirst(first, second string) {
	c.t.Helper()
	id := c.message(first)
	c.message(second)
	c.request(frame.ACK, "", frame.Id, id)
}

func TestAckForAnotherClientsMessage(t *testing.T) {
	s := startServer(t, t.TempDir(), 10)
	owner := connect(t, s)
	owner.request(frame.SUBSCRIBE, "", frame.Id, "s", frame.Destination, "/queue/q", frame.Ack, frame.AckClientIndividual)
	thief := connect(t, s)
	thief.send("q", "a")
	id := owner.message("a")
	thief.request(frame.SUBSCRIBE, "", frame.Id, "s", frame.Destination, "/queue/q", frame.Ack, frame.AckClientIndividual)
	thief.write(frame.ACK, "", frame.Id, id)
	thief.expectError("not waiting for an ACK")
	owner.request(frame.ACK, "", frame.Id, id)
}

func TestUnsupportedCommand(t *testing.T) {
	c := connect(t, startServer(t, t.TempDir(), 10))
	c.write(frame.BEGIN, "", frame.Transaction, "t", frame.Receipt, "r1")
	if got := c.expectError("BEGIN").Header.Get(frame.ReceiptId); got != "r1" {
		t.Errorf("receipt-id %q, want r1", got)
	}
}

func TestFramesAfterAnErrorAreIgnored(t *testing.T) {
	s := startServer(t, t.TempDir(), 10)
	c := connect(t, s)
	if _, err := io.WriteString(c.conn, "BEGIN\n\n\x00SEND\ndestination:/queue/q\n\nignored\x00"); err != nil {
		t.Fatal(err)
	}
	for { // the ERROR itself may be lost here, only the end of the connection matters
		c.conn.SetReadDeadline(time.Now().Add(waitTime))
		if _, err := c.codec.ReadFrame(); err != nil {
			if os.IsTimeout(err) {
				t.Fatal("the connection is still open")
			}
			break
		}
	}
	next := connect(t, s)
	next.send("q", "real")
	next.subscribe("s", "q", frame.AckAuto)
	next.message("real")
}

func TestFullQueue(t *testing.T) {
	s := startServer(t, t.TempDir(), 2)
	c := connect(t, s)
	c.send("q", "a", "b")
	c.write(frame.SEND, "c", frame.Destination, "/queue/q", frame.Receipt, "r1")
	if got := c.expectError("queue is full").Header.Get(frame.ReceiptId); got != "r1" {
		t.Errorf("receipt-id %q, want r1", got)
	}
	c = connect(t, s)
	c.send("other", "still works")
	c.subscribe("s", "q", frame.AckAuto)
	c.message("a")
	c.message("b")
	c.quiet()
}

func TestQueuesAreSeparate(t *testing.T) {
	c := connect(t, startServer(t, t.TempDir(), 10))
	c.send("one", "1")
	c.send("two", "2")
	c.subscribe("s2", "two", frame.AckAuto)
	c.message("2")
	c.quiet()
	c.subscribe("s1", "one", frame.AckAuto)
	c.message("1")
}

func TestRedelivery(t *testing.T) {
	leave := map[string]func(c *testClient){
		"connection breaks": func(c *testClient) { c.conn.Close() },
		"unsubscribe":       func(c *testClient) { c.request(frame.UNSUBSCRIBE, "", frame.Id, "s") },
		"protocol error":    func(c *testClient) { c.write(frame.BEGIN, ""); c.expectError("BEGIN") },
	}
	for name, leave := range leave {
		for _, waiting := range []bool{true, false} {
			t.Run(name+"/other consumer connected="+strconv.FormatBool(waiting), func(t *testing.T) {
				s := startServer(t, t.TempDir(), 10)
				first, second := connect(t, s), connect(t, s)
				first.send("q", "a", "b", "c")
				first.subscribe("s", "q", frame.AckClientIndividual)
				first.message("a")
				b := first.message("b")
				first.message("c")
				first.request(frame.ACK, "", frame.Id, b)

				if waiting {
					second.request(frame.SUBSCRIBE, "", frame.Id, "s2", frame.Destination, "/queue/q", frame.Ack, frame.AckClientIndividual)
					second.quiet()
				}
				leave(first)
				if !waiting {
					second.subscribe("s2", "q", frame.AckClientIndividual)
				}
				a, c := second.message("a"), second.message("c")
				if a != "s2-1" || c != "s2-3" {
					t.Errorf("ack ids %s and %s, want s2-1 and s2-3", a, c)
				}
				second.request(frame.ACK, "", frame.Id, a)
				second.request(frame.ACK, "", frame.Id, c)
				second.quiet()
			})
		}
	}
}

func TestRestart(t *testing.T) {
	restarts := map[string]func(t *testing.T, s *testServer, dir string) string{
		"clean stop": func(t *testing.T, s *testServer, dir string) string {
			s.stop()
			return dir
		},
		// A copy taken while the server runs is what a crash would leave behind.
		"crash": func(t *testing.T, s *testServer, dir string) string {
			snapshot := filepath.Join(t.TempDir(), "copy")
			if err := os.CopyFS(snapshot, os.DirFS(dir)); err != nil {
				t.Fatal(err)
			}
			return snapshot
		},
	}
	for name, restart := range restarts {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			s := startServer(t, dir, 10)
			c := connect(t, s)
			c.send("auto", "seen")
			c.subscribe("s1", "auto", frame.AckAuto)
			c.message("seen")
			c.send("done", "x", "y")
			c.subscribe("s2", "done", frame.AckClientIndividual)
			x, y := c.message("x"), c.message("y")
			c.request(frame.ACK, "", frame.Id, x)
			c.request(frame.ACK, "", frame.Id, y)
			c.send("mixed", "acked", "un\x00acked")
			c.subscribe("s3", "mixed", frame.AckClientIndividual)
			acked := c.message("acked")
			c.message("un\x00acked")
			c.request(frame.ACK, "", frame.Id, acked)
			c.request(frame.SEND, "waiting", frame.Destination, "/queue/untouched")

			dir = restart(t, s, dir)
			s = startServer(t, dir, 10)
			c = connect(t, s)
			c.subscribe("s", "mixed", frame.AckClientIndividual)
			if id := c.message("un\x00acked"); id != "s-2" {
				t.Errorf("ack id %q, want s-2", id)
			}
			c.subscribe("u", "untouched", frame.AckAuto)
			c.message("waiting")

			c.subscribe("d", "done", frame.AckClientIndividual)
			c.subscribe("a", "auto", frame.AckAuto)
			c.quiet()
			connect(t, s).send("done", "new")
			if id := c.message("new"); id != "d-3" { // ids 1 and 2 must not be used again
				t.Errorf("ack id %q, want d-3", id)
			}
		})
	}
}

func TestDamagedWALOnlyBlocksItsQueue(t *testing.T) {
	dir := t.TempDir()
	wal := openWAL(t, dir, "bad")
	appendRecord(t, wal, recordType(9), 1, "?")
	appendRecord(t, wal, recordEnqueue, 2, "a")

	s := startServer(t, dir, 10)
	c := connect(t, s)
	c.write(frame.SEND, "x", frame.Destination, "/queue/bad")
	if f := c.expectError("could not open queue"); strings.Contains(f.Header.Get(frame.Message), dir) {
		t.Error("the ERROR shows the file path")
	}
	connect(t, s).send("good", "x")
}

func TestStopClosesClients(t *testing.T) {
	s := startServer(t, t.TempDir(), 10)
	idle, consumer := connect(t, s), connect(t, s)
	consumer.request(frame.SUBSCRIBE, "", frame.Id, "s", frame.Destination, "/queue/q")
	s.stop()
	idle.expectClosed()
	consumer.expectClosed()
	if conn, err := net.Dial("tcp", s.addr); err == nil {
		conn.Close()
		t.Error("the server still accepts connections")
	}
}

func TestListenError(t *testing.T) {
	s := startServer(t, t.TempDir(), 10)
	second := NewServer(Config{Addr: s.addr}, nil)
	if err := second.ListenAndServe(context.Background()); err == nil {
		t.Error("two servers listen on the same address")
	}
}

func TestLoadConfig(t *testing.T) {
	oldArgs, oldFlags := os.Args, flag.CommandLine
	defer func() { os.Args, flag.CommandLine = oldArgs, oldFlags }()
	load := func(args ...string) (Config, error) {
		flag.CommandLine = flag.NewFlagSet("minimq", flag.ContinueOnError)
		os.Args = append([]string{"minimq"}, args...)
		return loadConfig()
	}

	if cfg, err := load(); err != nil || cfg != (Config{Addr: ":5672", DataDir: "data", MaxMessages: 10000}) {
		t.Errorf("defaults: %+v, %v", cfg, err)
	}
	if cfg, err := load("-addr", ":1", "-data-dir", "d", "-max-messages", "1"); err != nil || cfg != (Config{Addr: ":1", DataDir: "d", MaxMessages: 1}) {
		t.Errorf("all set: %+v, %v", cfg, err)
	}
	if _, err := load("-max-messages", "0"); err == nil {
		t.Error("-max-messages 0 was accepted")
	}
}
