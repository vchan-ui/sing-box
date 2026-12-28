package v2rayxhttp

import (
	"io"
	"testing"
)

func TestPacketReaderReordersPackets(t *testing.T) {
	reader := newPacketReader(4)
	if err := reader.Push(1, []byte("world")); err != nil { t.Fatal(err) }
	if err := reader.Push(0, []byte("hello ")); err != nil { t.Fatal(err) }
	got, err := io.ReadAll(io.LimitReader(reader, 11))
	if err != nil { t.Fatal(err) }
	if string(got) != "hello world" { t.Fatalf("unexpected ordered payload: %q", got) }
}

func TestPacketReaderRejectsDuplicateAndOldSequence(t *testing.T) {
	reader := newPacketReader(4)
	if err := reader.Push(0, []byte("a")); err != nil { t.Fatal(err) }
	if err := reader.Push(0, []byte("b")); err == nil { t.Fatal("duplicate sequence accepted") }
	buf := make([]byte, 1)
	if _, err := reader.Read(buf); err != nil { t.Fatal(err) }
	if err := reader.Push(0, []byte("late")); err == nil { t.Fatal("old sequence accepted") }
}

func TestPacketReaderRejectsFarFutureSequence(t *testing.T) {
	reader := newPacketReader(4)
	if err := reader.Push(4, []byte("future")); err == nil {
		t.Fatal("far-future sequence accepted")
	}
	if err := reader.Push(0, []byte("first")); err != nil {
		t.Fatalf("valid sequence rejected: %v", err)
	}
}

func TestPacketReaderCloseUnblocksRead(t *testing.T) {
	reader := newPacketReader(4)
	if err := reader.Close(); err != nil { t.Fatal(err) }
	buf := make([]byte, 1)
	if _, err := reader.Read(buf); err != io.EOF { t.Fatalf("expected EOF, got %v", err) }
}
