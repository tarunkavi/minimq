package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	cfg, err := loadConfig()
	if err != nil {
		log.Fatal(err)
	}

	// ctx is cancelled by Ctrl+C or by kill
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	context.AfterFunc(ctx, stop) // a second Ctrl+C kills the server right away

	server := NewServer(cfg)
	if err := server.ListenAndServe(ctx); err != nil {
		log.Fatalf("listen on %s: %v", cfg.Addr, err)
	}
}
