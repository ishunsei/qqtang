package probe

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"qqtang/internal/protocol/capture"
	"qqtang/internal/protocol/game"
)

type blockedDiagnosticWriter struct {
	entered chan struct{}
	release chan struct{}
	output  bytes.Buffer
}

func (writer *blockedDiagnosticWriter) Write(data []byte) (int, error) {
	select {
	case <-writer.entered:
	default:
		close(writer.entered)
		<-writer.release
	}
	return writer.output.Write(data)
}

func TestDiagnosticOutputDoesNotWaitForLogWriter(t *testing.T) {
	writer := &blockedDiagnosticWriter{entered: make(chan struct{}), release: make(chan struct{}, 1)}
	captureWriter, err := capture.Open(filepath.Join(t.TempDir(), "capture.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = captureWriter.Close() })
	server := &Server{logWriter: writer, capture: captureWriter}
	server.startDiagnosticOutput()
	t.Cleanup(func() {
		close(writer.release)
		server.captureOutput.close()
		server.logOutput.close()
	})

	server.log(logEvent{Event: "first"})
	select {
	case <-writer.entered:
	case <-time.After(time.Second):
		t.Fatal("first write did not start")
	}
	submitted := make(chan struct{})
	go func() {
		for range diagnosticLogCapacity {
			server.log(logEvent{Level: "info", Event: "queued"})
		}
		server.log(logEvent{Level: "error", Event: "reserved"})
		close(submitted)
	}()
	select {
	case <-submitted:
	case <-time.After(time.Second):
		t.Fatal("diagnostic producers blocked on the pending write")
	}
	writer.release <- struct{}{}
	server.logOutput.close()
	var foundReserved, foundDrop bool
	decoder := json.NewDecoder(&writer.output)
	for {
		var event logEvent
		if err := decoder.Decode(&event); err == io.EOF {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		foundReserved = foundReserved || event.Event == "reserved"
		foundDrop = foundDrop || event.Event == "diagnostic_records_dropped"
	}
	if !foundReserved || !foundDrop {
		t.Fatalf("reserved log retained=%t, drops reported=%t", foundReserved, foundDrop)
	}
}

func TestCaptureQueueOwnsPacketAndDrains(t *testing.T) {
	path := filepath.Join(t.TempDir(), "capture.jsonl")
	writer, err := capture.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	server := &Server{capture: writer, logWriter: io.Discard}
	server.startDiagnosticOutput()
	t.Cleanup(func() {
		server.captureOutput.close()
		server.logOutput.close()
		_ = writer.Close()
	})
	data := []byte{1, 2, 3}
	server.capturePacket(time.Now(), "test", "client_to_server", "udp", "local", "remote", data)
	data[0] = 255
	server.captureOutput.close()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), "\"hex\":\"010203\"") {
		t.Fatalf("capture did not retain packet bytes: %s", raw)
	}
}

func TestUDPHumanRoutingDoesNotWaitForAIWorldLock(t *testing.T) {
	server, sender, receiver := newRoomPeerUDPTestServer(t)
	serverSocket := listenRoomPeerUDPTest(t)
	source := listenRoomPeerUDPTest(t)
	destination := listenRoomPeerUDPTest(t)
	t.Cleanup(func() {
		serverSocket.Close()
		source.Close()
		destination.Close()
	})
	const gameID = 99
	sender.CurrentGameID = gameID
	runtime := &liveCompetitiveAIRuntime{
		roomID: 7, gameID: gameID, humanIDs: map[uint16]struct{}{sender.Profile.PlayerID: {}},
	}
	server.competitiveAIRuntime = map[uint32]*liveCompetitiveAIRuntime{gameID: runtime}
	server.roomPeerUDPPresence[receiver.UIN] = roomPeerUDPEndpoint{
		PlayerID: receiver.Profile.PlayerID, Address: destination.LocalAddr().(*net.UDPAddr), Connection: serverSocket,
	}
	wire, err := (game.LegacyUDPControlPacket{
		Header: game.LegacyUDPControlHeader{
			PlayerID: sender.Profile.PlayerID, UIN: sender.UIN, Type: game.LegacyUDPMulticastType,
		},
		Multicast: &game.LegacyUDPMulticastPayload{
			Targets: []game.LegacyUDPMulticastTarget{{PlayerID: receiver.Profile.PlayerID, UIN: receiver.UIN}},
			Data:    []byte{1, 2, 3, 4},
		},
	}).Encode()
	if err != nil {
		t.Fatal(err)
	}
	runtime.mu.Lock()
	defer runtime.mu.Unlock()
	handled := make(chan bool, 1)
	go func() {
		handled <- server.handleLegacyUDPControl(serverSocket, "test", "packet", "local", source.LocalAddr().(*net.UDPAddr), wire)
	}()
	select {
	case ok := <-handled:
		if !ok {
			t.Fatal("multicast was not handled")
		}
	case <-time.After(time.Second):
		t.Fatal("human routing waited for the AI world lock")
	}
	if err := destination.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	buffer := make([]byte, 1024)
	n, _, err := destination.ReadFromUDP(buffer)
	if err != nil || !bytes.Equal(buffer[:n], wire) {
		t.Fatalf("relayed datagram mismatch, receive error=%v", err)
	}
}

func TestUDPRoutingCacheFollowsReplacementConnection(t *testing.T) {
	server, original, _ := newRoomPeerUDPTestServer(t)
	uin, playerID := original.UIN, original.Profile.PlayerID
	if got := server.liveUDPSession(uin, playerID, 7); got != original {
		t.Fatalf("initial route = %p, want %p", got, original)
	}
	local, remote := net.Pipe()
	t.Cleanup(func() { local.Close(); remote.Close() })
	replacement := &connectionSession{connection: local, Profile: original.Profile}
	replacement.setUIN(uin)
	replacement.setRoomID(7)
	server.liveMu.Lock()
	server.liveSessions[local] = replacement
	original.liveUIN.Store(0)
	server.liveMu.Unlock()
	if got := server.liveUDPSession(uin, playerID, 7); got != replacement {
		t.Fatalf("replacement route = %p, want %p", got, replacement)
	}
	server.unregisterLiveSession(original.connection)
	if got := server.liveUDPSession(uin, playerID, 7); got != replacement {
		t.Fatalf("route after old socket closed = %p, want %p", got, replacement)
	}
	replacement.setRoomID(8)
	if got := server.liveUDPSession(uin, playerID, 7); got != nil {
		t.Fatal("cache retained the connection in its previous room")
	}
}

func TestSlowLogDoesNotStopUDPReceiving(t *testing.T) {
	server, sender, receiver := newRoomPeerUDPTestServer(t)
	server.config.MaxPacketSize = 1024
	serverSocket := listenRoomPeerUDPTest(t)
	source := listenRoomPeerUDPTest(t)
	destination := listenRoomPeerUDPTest(t)
	writer := &blockedDiagnosticWriter{entered: make(chan struct{}), release: make(chan struct{}, 1)}
	server.logWriter = writer
	server.startDiagnosticOutput()
	server.wg.Add(1)
	go server.serveUDP(context.Background(), serverSocket, ListenerConfig{Name: "game-udp"})
	t.Cleanup(func() {
		close(writer.release)
		serverSocket.Close()
		source.Close()
		destination.Close()
		server.wg.Wait()
		server.captureOutput.close()
		server.logOutput.close()
	})
	server.log(logEvent{Event: "busy_writer"})
	select {
	case <-writer.entered:
	case <-time.After(time.Second):
		t.Fatal("log write did not begin")
	}
	presence := func(peer *connectionSession, client *net.UDPConn) {
		t.Helper()
		request := game.LegacyUDPControlPacket{
			Header: game.LegacyUDPControlHeader{
				PlayerID: peer.Profile.PlayerID, UIN: peer.UIN, Type: game.LegacyUDPPresenceType,
			},
			Presence: &game.LegacyUDPEndpoint{
				IPv4: [4]byte{127, 0, 0, 1}, Port: uint16(client.LocalAddr().(*net.UDPAddr).Port),
			},
		}
		wire, err := request.Encode()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := client.WriteToUDP(wire, serverSocket.LocalAddr().(*net.UDPAddr)); err != nil {
			t.Fatal(err)
		}
		expectLegacyUDPPresenceObserved(t, client, serverSocket, request)
	}
	presence(sender, source)
	presence(receiver, destination)
}

func TestAINativeUDPQueueRunsInRoomOrderWithoutWaitingForTick(t *testing.T) {
	const roomID, gameID, playerID = 7, 99, 1
	runtime := &liveCompetitiveAIRuntime{roomID: roomID, gameID: gameID}
	server := &Server{competitiveAIRuntime: map[uint32]*liveCompetitiveAIRuntime{gameID: runtime}, logWriter: io.Discard}
	t.Cleanup(server.roomActors.close)

	entered, release := make(chan struct{}), make(chan struct{})
	var unlock sync.Once
	releaseTick := func() { unlock.Do(func() { close(release) }) }
	t.Cleanup(releaseTick)

	if err := server.roomActors.enqueue(roomActorCommand{roomID: roomID, name: "tick", run: func() (any, error) {
		close(entered)
		<-release
		return nil, nil
	}}); err != nil {
		t.Fatal(err)
	}
	<-entered

	submitted := make(chan struct{})
	go func() {
		server.recordCompetitiveAIHumanUDPPackages(gameID, playerID, 12, nil)
		server.recordCompetitiveAIHumanUDPPackages(gameID, playerID, 11, nil)
		close(submitted)
	}()
	select {
	case <-submitted:
	case <-time.After(time.Second):
		t.Fatal("UDP input waited for a previously queued AI tick to complete")
	}
	if err := runRoomActor(server, roomID+1, "independent-room", func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	releaseTick()
	got, err := callRoomActor(server, roomID, "sequence-check", func() (uint32, error) {
		return runtime.nativeUDPSequence[playerID], nil
	})
	if err != nil || got != 12 {
		t.Fatalf("unexpected accepted sequence %d, error=%v", got, err)
	}
}
