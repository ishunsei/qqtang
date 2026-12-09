package probe

import (
	"fmt"
	"slices"
	"sync"
	"time"

	"qqtang/internal/protocol/capture"
)

const (
	diagnosticLogCapacity      = 2048
	diagnosticLogReserve       = 128
	diagnosticCaptureCapacity  = 1024
	diagnosticCaptureByteLimit = 8 << 20
)

type diagnosticEntry[T any] struct {
	value T
	bytes int
}

// The producer lock covers admission and ownership of queued data. The
// consumer releases that lock before touching a writer.
type diagnosticQueue[T any] struct {
	mu           sync.Mutex
	entries      chan diagnosticEntry[T]
	done         chan struct{}
	closed       bool
	pendingBytes int
	dropped      uint64
}

func newDiagnosticQueue[T any](capacity int, write func(T), report func(uint64)) *diagnosticQueue[T] {
	queue := &diagnosticQueue[T]{
		entries: make(chan diagnosticEntry[T], capacity),
		done:    make(chan struct{}),
	}
	go queue.consume(write, report)
	return queue
}

func (queue *diagnosticQueue[T]) offer(bytes, byteLimit, reserve int, makeValue func() T) {
	queue.mu.Lock()
	defer queue.mu.Unlock()
	if queue.closed {
		return
	}
	if len(queue.entries) >= cap(queue.entries)-reserve ||
		(byteLimit > 0 && bytes > byteLimit-queue.pendingBytes) {
		queue.dropped++
		return
	}
	queue.pendingBytes += bytes
	queue.entries <- diagnosticEntry[T]{value: makeValue(), bytes: bytes}
}

func (queue *diagnosticQueue[T]) consume(write func(T), report func(uint64)) {
	defer close(queue.done)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	reportDrops := func() {
		queue.mu.Lock()
		dropped := queue.dropped
		queue.dropped = 0
		queue.mu.Unlock()
		if dropped != 0 {
			report(dropped)
		}
	}
	for {
		select {
		case entry, open := <-queue.entries:
			if !open {
				reportDrops()
				return
			}
			write(entry.value)
			queue.mu.Lock()
			queue.pendingBytes -= entry.bytes
			queue.mu.Unlock()
		case <-ticker.C:
			reportDrops()
		}
	}
}

func (queue *diagnosticQueue[T]) close() {
	if queue == nil {
		return
	}
	queue.mu.Lock()
	if !queue.closed {
		queue.closed = true
		close(queue.entries)
	}
	queue.mu.Unlock()
	<-queue.done
}

type capturedPacket struct {
	at                                    time.Time
	id, direction, network, local, remote string
	data                                  []byte
}

func (server *Server) startDiagnosticOutput() {
	reportDrops := func(stream string, count uint64) {
		server.writeLogEvent(logEvent{
			Time: time.Now().UTC(), Level: "warn", Event: "diagnostic_records_dropped",
			Result: stream, ErrorContext: fmt.Sprintf("%d records", count),
		})
	}
	server.logOutput = newDiagnosticQueue(diagnosticLogCapacity, server.writeLogEvent, func(count uint64) {
		reportDrops("log", count)
	})
	server.captureOutput = newDiagnosticQueue(diagnosticCaptureCapacity, server.writeCapturedPacket, func(count uint64) {
		reportDrops("capture", count)
	})
}

func (server *Server) capturePacket(at time.Time, id, direction, network, local, remote string, data []byte) {
	packet := capturedPacket{at: at, id: id, direction: direction, network: network, local: local, remote: remote, data: data}
	if server.captureOutput == nil {
		server.writeCapturedPacket(packet)
		return
	}
	server.captureOutput.offer(len(data), diagnosticCaptureByteLimit, 0, func() capturedPacket {
		packet.data = slices.Clone(packet.data)
		return packet
	})
}

func (server *Server) writeCapturedPacket(packet capturedPacket) {
	record := capture.NewRecord(packet.at, packet.id, packet.direction, packet.network, packet.local, packet.remote, packet.data)
	if err := server.capture.Write(record); err != nil {
		server.recordError(err)
	}
}
