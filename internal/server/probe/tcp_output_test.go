package probe

import (
	"bytes"
	"io"
	"net"
	"path/filepath"
	"testing"
	"time"

	"qqtang/internal/protocol/capture"
	"qqtang/internal/protocol/game"
)

func TestTCPNotificationQueueKeepsResponsesOrdered(t *testing.T) {
	serverEnd, clientEnd := net.Pipe()
	defer serverEnd.Close()
	defer clientEnd.Close()
	captureWriter, err := capture.Open(filepath.Join(t.TempDir(), "capture.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	defer captureWriter.Close()
	session := &connectionSession{
		Profile: game.DefaultPlayerProfile(), connection: serverEnd, done: make(chan struct{}), writes: make(chan tcpWriteRequest, tcpWriteQueueSize),
	}
	session.setUIN(1000002)
	session.setRoomID(7)
	session.notePacket([]byte{1})
	server := &Server{
		capture: captureWriter, logWriter: io.Discard,
		liveSessions: map[net.Conn]*connectionSession{serverEnd: session},
	}
	defer server.roomActors.close()
	server.wg.Go(func() { server.serveTCPWrites(session) })
	defer func() {
		close(session.done)
		_ = serverEnd.Close()
		server.wg.Wait()
	}()

	submitted := make(chan error, 1)
	go func() {
		submitted <- runRoomActor(server, 7, "room-notification", func() error {
			server.broadcastRoomNotification(7, 1000001, "room", func([]byte) ([]byte, error) {
				return []byte{1}, nil
			})
			return nil
		})
	}()
	select {
	case err := <-submitted:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("slow client blocked the room actor")
	}
	if err := runRoomActor(server, 7+roomActorShardCount, "same-shard", func() error { return nil }); err != nil {
		t.Fatal(err)
	}

	completed := make(chan bool, 1)
	go func() {
		completed <- server.writeTCP(serverEnd, "test", "local", "remote", []byte{2}, "response")
	}()
	if err := clientEnd.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	data := make([]byte, 2)
	if _, err := io.ReadFull(clientEnd, data); err != nil || !bytes.Equal(data, []byte{1, 2}) {
		t.Fatalf("stream = %v, err = %v, want notification followed by response", data, err)
	}
	select {
	case ok := <-completed:
		if !ok {
			t.Fatal("synchronous response did not complete")
		}
	case <-time.After(time.Second):
		t.Fatal("synchronous response timed out")
	}
}
