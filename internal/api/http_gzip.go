package api

import (
	"compress/gzip"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
)

const gzipMinSize = 512

var httpGzipWriters = sync.Pool{New: func() any {
	w, _ := gzip.NewWriterLevel(io.Discard, gzip.DefaultCompression)
	return w
}}

// gzipMiddleware 对普通文本响应按需压缩。升级连接和长连接监听直接使用原始
// ResponseWriter，保留它们依赖的 Hijacker/Flusher 和即时发送语义。
func gzipMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead || r.Method == http.MethodOptions ||
			len(r.Header.Values("Upgrade")) > 0 ||
			strings.HasPrefix(r.URL.Path, "/ws/client") ||
			strings.HasPrefix(r.URL.Path, "/ws/realtime") ||
			strings.HasPrefix(r.URL.Path, "/internal/cluster/ws") ||
			strings.Contains(r.URL.Path, "/watch") ||
			strings.Contains(strings.ToLower(r.Header.Get("Accept")), "text/event-stream") {
			next.ServeHTTP(w, r)
			return
		}
		// 未协商 gzip 的同一 URL 也必须声明 Vary，避免缓存混用两个版本。
		addGzipVary(w.Header())
		if !acceptsGzip(r.Header.Values("Accept-Encoding")) {
			next.ServeHTTP(w, r)
			return
		}
		gw := &gzipResponseWriter{ResponseWriter: w}
		defer gw.release()
		next.ServeHTTP(gw, r)
		_ = gw.finish()
	})
}

func acceptsGzip(values []string) bool {
	for _, value := range values {
		for _, coding := range strings.Split(value, ",") {
			parts := strings.Split(coding, ";")
			if !strings.EqualFold(strings.TrimSpace(parts[0]), "gzip") {
				continue
			}
			quality := 1.0
			for _, parameter := range parts[1:] {
				key, raw, ok := strings.Cut(strings.TrimSpace(parameter), "=")
				if ok && strings.EqualFold(strings.TrimSpace(key), "q") {
					q, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
					if err != nil || !(q >= 0 && q <= 1) {
						return false
					}
					quality = q
				}
			}
			return quality > 0
		}
	}
	return false
}

func addGzipVary(header http.Header) {
	for _, value := range header.Values("Vary") {
		for _, token := range strings.Split(value, ",") {
			if strings.EqualFold(strings.TrimSpace(token), "Accept-Encoding") || strings.TrimSpace(token) == "*" {
				return
			}
		}
	}
	header.Add("Vary", "Accept-Encoding")
}

type gzipResponseWriter struct {
	http.ResponseWriter
	status  int
	started bool
	buffer  [gzipMinSize]byte
	size    int
	gzip    *gzip.Writer
}

// Unwrap 允许 ResponseController 访问底层 writer 的截止时间等扩展能力。
func (w *gzipResponseWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *gzipResponseWriter) WriteHeader(status int) {
	if w.status != 0 {
		return
	}
	if status >= 100 && status < 200 && status != http.StatusSwitchingProtocols {
		w.ResponseWriter.WriteHeader(status)
		return
	}
	w.status = status
}

func (w *gzipResponseWriter) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}
	if w.started {
		return w.write(p)
	}
	n := copy(w.buffer[w.size:], p)
	w.size += n
	if w.size < gzipMinSize {
		return n, nil
	}
	if err := w.start(true); err != nil {
		return n, err
	}
	m, err := w.write(p[n:])
	return n + m, err
}

func compressibleContentType(contentType string) bool {
	mediaType, _, _ := strings.Cut(strings.ToLower(contentType), ";")
	mediaType = strings.TrimSpace(mediaType)
	return mediaType != "text/event-stream" && (strings.HasPrefix(mediaType, "text/") ||
		mediaType == "application/json" || strings.HasSuffix(mediaType, "+json") ||
		mediaType == "application/javascript" || mediaType == "application/xml" ||
		strings.HasSuffix(mediaType, "+xml"))
}

// start 仅缓存至阈值，之后流式写入。Flush 在阈值前调用时直接透传，
// 避免未知的流式处理器因为等待足够字节而迟迟发不出首个响应。
func (w *gzipResponseWriter) start(compress bool) error {
	if w.started {
		return nil
	}
	if w.status == 0 {
		w.status = http.StatusOK
	}
	header := w.Header()
	if header.Get("Content-Type") == "" && w.size > 0 && header.Get("Content-Encoding") == "" {
		header.Set("Content-Type", http.DetectContentType(w.buffer[:w.size]))
	}
	if compress && w.status >= 200 && w.status != http.StatusNoContent && w.status != http.StatusNotModified &&
		w.status != http.StatusPartialContent && header.Get("Content-Encoding") == "" &&
		header.Get("Content-Range") == "" && compressibleContentType(header.Get("Content-Type")) {
		header.Set("Content-Encoding", "gzip")
		addGzipVary(header)
		header.Del("Content-Length")
		w.gzip = httpGzipWriters.Get().(*gzip.Writer)
		w.gzip.Reset(w.ResponseWriter)
	}
	w.started = true
	w.ResponseWriter.WriteHeader(w.status)
	_, err := w.write(w.buffer[:w.size])
	w.size = 0
	return err
}

func (w *gzipResponseWriter) write(p []byte) (int, error) {
	if w.gzip != nil {
		return w.gzip.Write(p)
	}
	return w.ResponseWriter.Write(p)
}

func (w *gzipResponseWriter) Flush() { _ = w.FlushError() }

func (w *gzipResponseWriter) FlushError() error {
	if err := w.start(false); err != nil {
		return err
	}
	if w.gzip != nil {
		if err := w.gzip.Flush(); err != nil {
			return err
		}
	}
	return http.NewResponseController(w.ResponseWriter).Flush()
}

func (w *gzipResponseWriter) finish() error {
	if err := w.start(false); err != nil {
		return err
	}
	if w.gzip != nil {
		return w.gzip.Close()
	}
	return nil
}

func (w *gzipResponseWriter) release() {
	if w.gzip != nil {
		w.gzip.Reset(io.Discard)
		httpGzipWriters.Put(w.gzip)
	}
}
