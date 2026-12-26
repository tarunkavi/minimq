package main

import (
	"bufio"
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"log"
	"maps"
	"os"
	"path/filepath"
	"slices"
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
		w.file.Truncate(w.offset) // remove what was written of the record, or Load would read it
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

// Load reads the whole file and returns the messages that were enqueued but not dequeued,
// in their original order, and the highest message id in the file.
func (w *WAL) Load() (messages []Message, lastID uint64, err error) {
	r := bufio.NewReader(io.NewSectionReader(w.file, 0, w.offset)) // reads the file in chunks
	waiting := make(map[uint64]Message)
	header := make([]byte, headerSize)
	pos := int64(0) // end of the last complete record
	for w.offset-pos >= headerSize {
		if _, err := io.ReadFull(r, header); err != nil {
			return nil, 0, err
		}
		length := int64(binary.BigEndian.Uint32(header))
		kind := recordType(header[4])
		id := binary.BigEndian.Uint64(header[5:])
		if kind != recordEnqueue && kind != recordDequeue {
			return nil, 0, fmt.Errorf("unknown record type %d at byte %d", kind, pos)
		}
		if length > w.offset-pos-headerSize {
			break // the body is incomplete
		}
		body := make([]byte, length)
		if _, err := io.ReadFull(r, body); err != nil {
			return nil, 0, err
		}
		if kind == recordEnqueue {
			waiting[id] = Message{id: id, body: body}
		} else {
			delete(waiting, id)
		}
		lastID = max(lastID, id)
		pos += headerSize + length
	}
	if pos < w.offset {
		// minimq crashed while writing the last record, so nobody was told that it was saved
		log.Printf("WAL %s: removing an incomplete record of %d bytes at the end", w.fileName, w.offset-pos)
		if err := w.file.Truncate(pos); err != nil {
			return nil, 0, err
		}
		w.offset = pos
	}
	messages = slices.SortedFunc(maps.Values(waiting), func(a, b Message) int { return cmp.Compare(a.id, b.id) })
	return messages, lastID, nil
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
