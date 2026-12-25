package main

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"os"
	"path/filepath"
)

// A WAL file is a sequence of records with nothing between them:
//
//	| body length: 4 bytes | type: 1 byte | message id: 8 bytes | body |
//
// The numbers are big endian.
const headerSize = 4 + 1 + 8

type recordType byte

const (
	recordEnqueue recordType = 1 // the message was added to the queue
	recordDequeue recordType = 2 // the message is done: ACKed, or handed to an ack:auto subscriber. Has no body
)

type WAL struct {
	fileName string // hash of queue
	file     *os.File
	offset   int64 // end of the last record written, so the next one starts here
}

// NewWAL opens the queue's file in dir, or creates it if it does not exist yet.
func NewWAL(dir, queueName string) (*WAL, error) {
	fileName := walFileName(queueName)
	file, err := os.OpenFile(filepath.Join(dir, fileName), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, err
	}
	return &WAL{
		fileName: fileName,
		file:     file,
		offset:   info.Size(), // continue after what is already in the file 0 at the start but size if the program is restarting
	}, nil
}

/*
IMP:
We do not need Fsync here. If sync is needed, if we  we want Data to survive the power cut.
But here we only want the data to survive the queue crashing. Perhaps we can add the sync afterwards
Here simply writeAt Hand over data to operating system which the operating system will buffer to the disk.
*/
func (w *WAL) Append(kind recordType, msg Message) error {
	n, err := w.file.WriteAt(encodeRecord(kind, msg), w.offset)
	if err != nil {
		return err
	}
	w.offset += int64(n)
	return nil
}

// encodeRecord builds a record in the format described at the top.
func encodeRecord(kind recordType, msg Message) []byte {
	record := make([]byte, 0, headerSize+len(msg.body))
	record = binary.BigEndian.AppendUint32(record, uint32(len(msg.body)))
	record = append(record, byte(kind))
	record = binary.BigEndian.AppendUint64(record, msg.id)
	return append(record, msg.body...)
}

type WALStore struct {
	dir  string // folder that holds the WAL files
	wals map[string]*WAL
}

func NewWALStore(dir string) (*WALStore, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	return &WALStore{
		dir:  dir,
		wals: make(map[string]*WAL),
	}, nil
}

func (s *WALStore) Register(queueName string, wal *WAL) {
	s.wals[queueName] = wal
}

func walFileName(queueName string) string {
	sum := sha256.Sum256([]byte(queueName))
	return hex.EncodeToString(sum[:]) + ".wal"
}
