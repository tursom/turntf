package cluster

import (
	"bytes"
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestWebSocketTransportSendReceivePayload(t *testing.T) {
	transport := newWebSocketTransport()
	accepted := make(chan TransportConn, 1)
	upgradeErrs := make(chan error, 1)
	server := newIPv4WebSocketTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := transport.Upgrade(w, r)
		if err != nil {
			upgradeErrs <- err
			return
		}
		accepted <- conn
	}))
	defer server.Close()

	clientConn, err := transport.Dial(context.Background(), websocketURL(server.URL))
	if err != nil {
		t.Fatalf("dial websocket transport: %v", err)
	}
	defer clientConn.Close()

	serverConn := waitForAcceptedTransport(t, accepted, upgradeErrs)
	defer serverConn.Close()

	clientPayload := []byte("client payload")
	if err := clientConn.Send(context.Background(), clientPayload); err != nil {
		t.Fatalf("send client payload: %v", err)
	}
	gotClientPayload, err := serverConn.Receive(context.Background())
	if err != nil {
		t.Fatalf("receive client payload: %v", err)
	}
	if !bytes.Equal(gotClientPayload, clientPayload) {
		t.Fatalf("unexpected client payload: got=%q want=%q", gotClientPayload, clientPayload)
	}

	serverPayload := []byte("server payload")
	if err := serverConn.Send(context.Background(), serverPayload); err != nil {
		t.Fatalf("send server payload: %v", err)
	}
	gotServerPayload, err := clientConn.Receive(context.Background())
	if err != nil {
		t.Fatalf("receive server payload: %v", err)
	}
	if !bytes.Equal(gotServerPayload, serverPayload) {
		t.Fatalf("unexpected server payload: got=%q want=%q", gotServerPayload, serverPayload)
	}
	if clientConn.Transport() != transportWebSocket || serverConn.Transport() != transportWebSocket {
		t.Fatalf("unexpected transport names: client=%q server=%q", clientConn.Transport(), serverConn.Transport())
	}
	if clientConn.Direction() != "outbound" || serverConn.Direction() != "inbound" {
		t.Fatalf("unexpected directions: client=%q server=%q", clientConn.Direction(), serverConn.Direction())
	}
}

func TestWebSocketTransportRejectsNonBinaryFrame(t *testing.T) {
	transport := newWebSocketTransport()
	receiveErrs := make(chan error, 1)
	upgradeErrs := make(chan error, 1)
	server := newIPv4WebSocketTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := transport.Upgrade(w, r)
		if err != nil {
			upgradeErrs <- err
			return
		}
		defer conn.Close()
		_, err = conn.Receive(context.Background())
		receiveErrs <- err
	}))
	defer server.Close()

	rawConn, _, err := websocket.DefaultDialer.Dial(websocketURL(server.URL), nil)
	if err != nil {
		t.Fatalf("dial raw websocket: %v", err)
	}
	defer rawConn.Close()

	if err := rawConn.WriteMessage(websocket.TextMessage, []byte("text frame")); err != nil {
		t.Fatalf("write text frame: %v", err)
	}

	select {
	case err := <-receiveErrs:
		if !errors.Is(err, errNonBinaryWebSocketFrame) {
			t.Fatalf("unexpected receive error: %v", err)
		}
	case err := <-upgradeErrs:
		t.Fatalf("upgrade websocket: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for non-binary frame rejection")
	}
}

func TestWebSocketTransportReceiveReturnsErrorAfterRemoteClose(t *testing.T) {
	transport := newWebSocketTransport()
	accepted := make(chan TransportConn, 1)
	upgradeErrs := make(chan error, 1)
	server := newIPv4WebSocketTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := transport.Upgrade(w, r)
		if err != nil {
			upgradeErrs <- err
			return
		}
		accepted <- conn
	}))
	defer server.Close()

	rawConn, _, err := websocket.DefaultDialer.Dial(websocketURL(server.URL), nil)
	if err != nil {
		t.Fatalf("dial raw websocket: %v", err)
	}
	serverConn := waitForAcceptedTransport(t, accepted, upgradeErrs)
	defer serverConn.Close()

	if err := rawConn.Close(); err != nil {
		t.Fatalf("close raw websocket: %v", err)
	}
	if _, err := serverConn.Receive(context.Background()); err == nil {
		t.Fatal("expected receive error after remote close")
	}
}

func TestWebSocketTransportBinaryTrafficRenewsReadDeadline(t *testing.T) {
	transport := newWebSocketTransport()
	transport.readTimeout = 150 * time.Millisecond
	transport.pingInterval = time.Hour // 只允许数据帧续期，不依赖 pong。
	accepted := make(chan TransportConn, 1)
	upgradeErrs := make(chan error, 1)
	server := newIPv4WebSocketTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := transport.Upgrade(w, r)
		if err != nil {
			upgradeErrs <- err
			return
		}
		accepted <- conn
	}))
	defer server.Close()
	client, err := transport.Dial(context.Background(), websocketURL(server.URL))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	remote := waitForAcceptedTransport(t, accepted, upgradeErrs)
	defer remote.Close()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for range 6 {
		<-ticker.C
		if err := client.Send(context.Background(), []byte("time-sync")); err != nil {
			t.Fatal(err)
		}
		if _, err := remote.Receive(context.Background()); err != nil {
			t.Fatalf("active binary traffic lost read deadline: %v", err)
		}
	}
	if _, err := remote.Receive(context.Background()); err == nil {
		t.Fatal("truly silent connection did not expire")
	}
}

func TestWebSocketTransportSkipsActivePingsAndKeepsIdleConnectionAlive(t *testing.T) {
	transport := newWebSocketTransport()
	transport.pingInterval = 45 * time.Millisecond
	transport.readTimeout = 2 * time.Second
	var pings atomic.Int64
	readDone := make(chan struct{})
	server := newIPv4WebSocketTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := transport.upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		defer close(readDone)
		conn.SetPingHandler(func(data string) error {
			pings.Add(1)
			return conn.WriteControl(websocket.PongMessage, []byte(data), time.Now().Add(time.Second))
		})
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer server.Close()
	client, err := transport.Dial(context.Background(), websocketURL(server.URL))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { client.Close(); <-readDone }()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for range 20 {
		<-ticker.C
		if err := client.Send(context.Background(), []byte("replication")); err != nil {
			t.Fatal(err)
		}
	}
	if pings.Load() != 0 {
		t.Fatal("active application traffic sent redundant websocket pings")
	}
	waitFor(t, 300*time.Millisecond, func() bool { return pings.Load() > 0 })
}

func waitForAcceptedTransport(t *testing.T, accepted <-chan TransportConn, errs <-chan error) TransportConn {
	t.Helper()
	select {
	case conn := <-accepted:
		return conn
	case err := <-errs:
		t.Fatalf("upgrade websocket: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for accepted websocket transport")
	}
	return nil
}

func websocketURL(httpURL string) string {
	return "ws" + strings.TrimPrefix(httpURL, "http")
}

func newIPv4WebSocketTestServer(t *testing.T, handler http.Handler) *httptest.Server {
	t.Helper()

	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen on ipv4 loopback: %v", err)
	}
	server := &httptest.Server{
		Listener: listener,
		Config:   &http.Server{Handler: handler},
	}
	server.Start()
	return server
}
