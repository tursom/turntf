package api

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/tursom/turntf/internal/kv"
	"github.com/tursom/turntf/internal/store"
)

func TestHTTPGzipResponses(t *testing.T) {
	for _, tc := range []struct {
		name, accept, contentType, encoding string
		size, status                        int
		compressed                          bool
	}{
		{"json threshold", "gzip", "application/json", "", 512, 200, true},
		{"large text", "br, gzip;q=0.5", "text/plain; charset=utf-8", "", 16384, 200, true},
		{"suffix json", "gzip", "application/problem+json", "", 2048, 400, true},
		{"sniff text", "GZIP", "", "", 2048, 200, true},
		{"small", "gzip", "application/json", "", 511, 200, false},
		{"no negotiation", "", "application/json", "", 2048, 200, false},
		{"disabled", "gzip;q=0, *;q=1", "application/json", "", 2048, 200, false},
		{"substring", "notgzip", "application/json", "", 2048, 200, false},
		{"invalid quality", "gzip;q=no", "application/json", "", 2048, 200, false},
		{"binary", "gzip", "application/octet-stream", "", 2048, 200, false},
		{"already encoded", "gzip", "application/json", "br", 2048, 200, false},
		{"event stream response", "gzip", "text/event-stream", "", 2048, 200, false},
		{"no content", "gzip", "application/json", "", 0, 204, false},
		{"not modified", "gzip", "application/json", "", 0, 304, false},
		{"partial content", "gzip", "text/plain", "", 2048, 206, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := strings.Repeat("a", tc.size)
			handler := gzipMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.contentType != "" {
					w.Header().Set("Content-Type", tc.contentType)
				}
				if tc.encoding != "" {
					w.Header().Set("Content-Encoding", tc.encoding)
				}
				w.Header().Set("Content-Length", strconv.Itoa(len(body)))
				w.Header().Add("Vary", "Origin")
				w.WriteHeader(tc.status)
				// 多次小写入跨过阈值，随后继续流式写入，覆盖头部和尾部完整性。
				for remaining := body; len(remaining) > 0; {
					n := min(len(remaining), 73)
					if _, err := io.WriteString(w, remaining[:n]); err != nil {
						t.Fatal(err)
					}
					remaining = remaining[n:]
				}
			}))
			rr := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, "/data", nil)
			req.Header.Set("Accept-Encoding", tc.accept)
			handler.ServeHTTP(rr, req)
			if rr.Code != tc.status {
				t.Fatalf("status = %d", rr.Code)
			}
			got := rr.Body.Bytes()
			if tc.compressed {
				if rr.Header().Get("Content-Encoding") != "gzip" || rr.Header().Get("Content-Length") != "" {
					t.Fatalf("compressed headers: %v", rr.Header())
				}
				got = readGzip(t, got)
			} else if rr.Header().Get("Content-Encoding") != tc.encoding {
				t.Fatalf("unexpected encoding: %v", rr.Header())
			}
			if string(got) != body {
				t.Fatalf("body mismatch: got %d bytes, want %d", len(got), len(body))
			}
			vary := strings.Join(rr.Header().Values("Vary"), ",")
			if !strings.Contains(vary, "Origin") || !strings.Contains(vary, "Accept-Encoding") {
				t.Fatalf("Vary = %q", vary)
			}
		})
	}
}

func readGzip(t *testing.T, data []byte) []byte {
	t.Helper()
	zr, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	defer zr.Close()
	decoded, err := io.ReadAll(zr)
	if err != nil {
		t.Fatal(err)
	}
	return decoded
}

func TestHTTPGzipSkipsStreamingAndSpecialRequests(t *testing.T) {
	for _, tc := range []struct{ method, path, key, value string }{
		{http.MethodHead, "/data", "", ""},
		{http.MethodOptions, "/data", "", ""},
		{http.MethodGet, "/ws/client", "", ""},
		{http.MethodGet, "/ws/realtime", "", ""},
		{http.MethodGet, "/internal/cluster/ws", "", ""},
		{http.MethodGet, "/kv/config/watch", "", ""},
		{http.MethodGet, "/stream", "Accept", "text/event-stream"},
		{http.MethodGet, "/upgrade", "Upgrade", "websocket"},
	} {
		t.Run(tc.method+tc.path, func(t *testing.T) {
			rr := httptest.NewRecorder()
			req := httptest.NewRequest(tc.method, tc.path, nil)
			req.Header.Set("Accept-Encoding", "gzip")
			if tc.key != "" {
				req.Header.Set(tc.key, tc.value)
			}
			gzipMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if w != rr {
					t.Fatalf("special request received wrapped writer %T", w)
				}
			})).ServeHTTP(rr, req)
		})
	}
}

func TestHTTPGzipFlush(t *testing.T) {
	for _, size := range []int{20, 2048} {
		t.Run(strconv.Itoa(size), func(t *testing.T) {
			rr := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, "/stream", nil)
			req.Header.Set("Accept-Encoding", "gzip")
			gzipMiddleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "text/plain")
				_, _ = io.WriteString(w, strings.Repeat("x", size))
				if err := http.NewResponseController(w).Flush(); err != nil {
					t.Fatal(err)
				}
				if !rr.Flushed || rr.Body.Len() == 0 {
					t.Fatal("Flush did not reach client")
				}
				_, _ = io.WriteString(w, "tail")
			})).ServeHTTP(rr, req)
			got := rr.Body.Bytes()
			if size >= gzipMinSize {
				got = readGzip(t, got)
			}
			if string(got) != strings.Repeat("x", size)+"tail" {
				t.Fatal("flush lost body")
			}
		})
	}
}

func TestHTTPGzipOperationsEndpoints(t *testing.T) {
	api := newAuthenticatedTestAPIWithSink(t, fakeClusterStatusSink{})
	token := loginToken(t, api.handler, store.UserKey{NodeID: testNodeID(1), UserID: store.BootstrapAdminUserID}, "root-password")
	for _, path := range []string{"/ops/status", "/metrics"} {
		t.Run(path, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, path, nil)
			req.Header.Set("Authorization", "Bearer "+token)
			req.Header.Set("Accept-Encoding", "gzip")
			rr := httptest.NewRecorder()
			api.handler.ServeHTTP(rr, req)
			if rr.Code != http.StatusOK || rr.Header().Get("Content-Encoding") != "gzip" {
				t.Fatalf("response: status=%d headers=%v body=%s", rr.Code, rr.Header(), rr.Body)
			}
			body := readGzip(t, rr.Body.Bytes())
			if path == "/ops/status" && !json.Valid(body) {
				t.Fatalf("invalid JSON: %s", body)
			}
			if path == "/metrics" && !bytes.Contains(body, []byte("turntf_")) {
				t.Fatalf("missing metrics: %s", body)
			}
		})
	}
}

func TestHTTPGzipWebSocketUpgrade(t *testing.T) {
	server := httptest.NewServer(gzipMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		_ = conn.WriteMessage(websocket.TextMessage, []byte("ready"))
	})))
	defer server.Close()
	for _, path := range []string{"/ws/client", "/ws/realtime", "/internal/cluster/ws", "/custom-upgrade"} {
		t.Run(path, func(t *testing.T) {
			conn, resp, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+path, http.Header{"Accept-Encoding": {"gzip"}})
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			if resp.Header.Get("Content-Encoding") != "" {
				t.Fatal("compressed upgrade")
			}
			_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
			_, body, err := conn.ReadMessage()
			if err != nil || string(body) != "ready" {
				t.Fatalf("websocket message = %q, %v", body, err)
			}
		})
	}
}

type gzipWatchSink struct {
	KVService
	changes <-chan kv.Change
}

func (*gzipWatchSink) Publish(store.Event) {}
func (s *gzipWatchSink) KVWatch(kv.Principal, string, string) (kv.Watch, error) {
	return kv.Watch{C: s.changes}, nil
}

func TestHTTPGzipKVWatchFlushesImmediately(t *testing.T) {
	changes := make(chan kv.Change, 1)
	api := newAuthenticatedTestAPIWithSink(t, &gzipWatchSink{changes: changes})
	token := loginToken(t, api.handler, store.UserKey{NodeID: testNodeID(1), UserID: store.BootstrapAdminUserID}, "root-password")
	server := httptest.NewServer(api.handler)
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/kv/config/watch", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept-Encoding", "gzip")
	resp, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Encoding") != "" {
		t.Fatalf("watch response = %d, %v", resp.StatusCode, resp.Header)
	}
	changes <- kv.Change{Database: "config", Key: "key", Revision: 1}
	var change kv.Change
	if err := json.NewDecoder(resp.Body).Decode(&change); err != nil || change.Key != "key" {
		t.Fatalf("watch change = %+v, %v", change, err)
	}
}
