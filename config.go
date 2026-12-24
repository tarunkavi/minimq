package main

import (
	"errors"
	"flag"
)

type Config struct {
	Addr        string
	DataDir     string
	MaxMessages int // most messages one queue holds before it rejects new ones
}

// loadConfig reads the settings from the command line.
func loadConfig() (Config, error) {
	var cfg Config
	flag.StringVar(&cfg.Addr, "addr", ":5672", "address to listen on")
	flag.StringVar(&cfg.DataDir, "data-dir", "data", "folder for the WAL files")
	flag.IntVar(&cfg.MaxMessages, "max-messages", 10000, "most messages one queue holds before it rejects new ones")
	flag.Parse()

	if cfg.MaxMessages < 1 {
		return cfg, errors.New("-max-messages must be at least 1")
	}
	return cfg, nil
}
