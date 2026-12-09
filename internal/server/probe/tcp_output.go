package probe

import "net"

const tcpWriteQueueSize = 32

type tcpWriteRequest struct {
	connectionID, local, remote, result string
	data                                []byte
	completed                           chan bool
}

func (server *Server) serveTCPWrites(session *connectionSession) {
	for {
		select {
		case <-session.done:
			return
		case request := <-session.writes:
			if stoppedTCPWriter(session) {
				return
			}
			ok := server.writeTCPPayload(
				session.connection, request.connectionID, request.local,
				request.remote, request.data, request.result,
			)
			if request.completed != nil {
				request.completed <- ok
			}
		}
	}
}

func stoppedTCPWriter(session *connectionSession) bool {
	select {
	case <-session.done:
		return true
	default:
		return false
	}
}

func (session *connectionSession) enqueueTCPWrite(request tcpWriteRequest) bool {
	select {
	case <-session.done:
		return false
	case session.writes <- request:
		return true
	}
}

// Unsolicited room updates enter the same FIFO as synchronous responses.
// Admission backpressures a full queue rather than dropping a protocol update.
func (server *Server) queueTCPNotification(session *connectionSession, data []byte, result string) {
	if session.writes == nil {
		server.writeTCP(session.connection, session.connectionID, session.localAddress, session.remoteAddress, data, result)
		return
	}
	session.enqueueTCPWrite(tcpWriteRequest{
		connectionID: session.connectionID, local: session.localAddress,
		remote: session.remoteAddress, data: data, result: result,
	})
}

func (server *Server) writeTCP(connection net.Conn, id, local, remote string, data []byte, result string) bool {
	if session := server.liveSessionForConnection(connection); session != nil {
		if session.writes != nil {
			request := tcpWriteRequest{
				connectionID: id, local: local, remote: remote, data: data,
				result: result, completed: make(chan bool, 1),
			}
			if !session.enqueueTCPWrite(request) {
				return false
			}
			select {
			case ok := <-request.completed:
				return ok
			case <-session.done:
				return false
			}
		}
		session.sendMu.Lock()
		defer session.sendMu.Unlock()
	}
	return server.writeTCPPayload(connection, id, local, remote, data, result)
}
