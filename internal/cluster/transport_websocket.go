package cluster

import (
	"context"
	"errors"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"github.com/tursom/turntf/internal/mesh"
)

// WebSocket连接的I/O缓冲区大小（32KB）和读取限制（8MB）。
const websocketReadLimit = 8 << 20

const websocketIOBufferSize = 32 << 10

// errNonBinaryWebSocketFrame 在收到非二进制WebSocket帧时返回。
var errNonBinaryWebSocketFrame = errors.New("websocket transport received non-binary frame")

// websocketWriteBufferPool 是WebSocket写入缓冲区的对象池。
var websocketWriteBufferPool = &sync.Pool{
	New: func() any {
		return make([]byte, websocketIOBufferSize)
	},
}

// webSocketTransport 实现WebSocket传输的Dialer和HTTP升级器。
type webSocketTransport struct {
	upgrader     websocket.Upgrader
	dialer       *websocket.Dialer
	readLimit    int64
	readTimeout  time.Duration
	writeWait    time.Duration
	pingInterval time.Duration
}

// webSocketTransportConn 包装gorilla WebSocket连接，实现TransportConn接口。
type webSocketTransportConn struct {
	conn            *websocket.Conn
	direction       string
	localAddr       string
	remoteAddr      string
	writeWait       time.Duration
	pingInterval    time.Duration
	readTimeout     time.Duration
	lastWriteOrRead atomic.Int64

	writeMu   transportWriteMutex
	closeOnce sync.Once
	done      chan struct{}
}

// newWebSocketTransport 创建一个新的WebSocket传输实现。
func newWebSocketTransport() *webSocketTransport {
	dialer := *websocket.DefaultDialer
	dialer.ReadBufferSize = websocketIOBufferSize
	dialer.WriteBufferSize = websocketIOBufferSize
	dialer.WriteBufferPool = websocketWriteBufferPool
	return &webSocketTransport{
		upgrader: websocket.Upgrader{
			CheckOrigin:     func(*http.Request) bool { return true },
			ReadBufferSize:  websocketIOBufferSize,
			WriteBufferSize: websocketIOBufferSize,
			WriteBufferPool: websocketWriteBufferPool,
		},
		dialer:       &dialer,
		readLimit:    websocketReadLimit,
		readTimeout:  readTimeout,
		writeWait:    writeWait,
		pingInterval: pingInterval,
	}
}

// withTCPCongestion 让出站 WSS 拨号的 TCP socket 使用指定拥塞控制算法；为空不改动。
func (t *webSocketTransport) withTCPCongestion(algo string) *webSocketTransport {
	if algo == "" {
		return t
	}
	base := t.dialer.NetDialContext
	if base == nil {
		base = (&net.Dialer{}).DialContext
	}
	t.dialer.NetDialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := base(ctx, network, addr)
		if err == nil {
			_ = setMeshTCPCongestion(conn, algo)
		}
		return conn, err
	}
	return t
}

// Dial 建立出站WebSocket连接到对等节点URL。
func (t *webSocketTransport) Dial(ctx context.Context, peerURL string) (TransportConn, error) {
	conn, _, err := t.dialer.DialContext(ctx, peerURL, nil)
	if err != nil {
		return nil, err
	}
	return t.wrapConn(conn, true), nil
}

// Upgrade 将HTTP请求升级为WebSocket连接（入站）。
func (t *webSocketTransport) Upgrade(w http.ResponseWriter, r *http.Request) (TransportConn, error) {
	conn, err := t.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return nil, err
	}
	return t.wrapConn(conn, false), nil
}

// wrapConn 包装gorilla WebSocket连接，配置读取限制、超时和ping/pong处理。
// 启动后台ping循环以保持连接活跃。
func (t *webSocketTransport) wrapConn(conn *websocket.Conn, outbound bool) TransportConn {
	conn.SetReadLimit(t.readLimit)
	_ = conn.SetReadDeadline(time.Now().Add(t.readTimeout))

	direction := "inbound"
	if outbound {
		direction = "outbound"
	}
	wrapped := &webSocketTransportConn{
		conn:         conn,
		direction:    direction,
		localAddr:    addrString(conn.LocalAddr()),
		remoteAddr:   addrString(conn.RemoteAddr()),
		writeWait:    t.writeWait,
		pingInterval: t.pingInterval,
		readTimeout:  t.readTimeout,
		done:         make(chan struct{}),
	}
	wrapped.lastWriteOrRead.Store(time.Now().UnixNano())
	conn.SetPongHandler(func(string) error {
		wrapped.lastWriteOrRead.Store(time.Now().UnixNano())
		return conn.SetReadDeadline(time.Now().Add(wrapped.readTimeout))
	})
	go wrapped.pingLoop()
	return wrapped
}

// Send 发送二进制WebSocket消息。
func (c *webSocketTransportConn) Send(ctx context.Context, payload []byte) error {
	return c.writeMessage(ctx, websocket.BinaryMessage, payload)
}

// Receive 阻塞直到收到一条二进制消息。非二进制帧会返回错误。
func (c *webSocketTransportConn) Receive(ctx context.Context) ([]byte, error) {
	select {
	case <-ctxDone(ctx):
		return nil, ctx.Err()
	default:
	}

	messageType, data, err := c.conn.ReadMessage()
	if err != nil {
		if ctx != nil && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, err
	}
	if messageType != websocket.BinaryMessage {
		return nil, errNonBinaryWebSocketFrame
	}
	c.lastWriteOrRead.Store(time.Now().UnixNano())
	_ = c.conn.SetReadDeadline(time.Now().Add(c.readTimeout))
	return data, nil
}

// Close 使用默认原因关闭WebSocket连接。
func (c *webSocketTransportConn) Close() error {
	return c.CloseWithReason("session closed")
}

// CloseWithReason 发送关闭帧并关闭底层连接。
// TCPInfo 只对出站连接返回统计：入站 WSS 通常经本机代理接入，socket 只反映本地一跳。
func (c *webSocketTransportConn) TCPInfo() (mesh.TCPInfo, bool) {
	if c.direction != "outbound" {
		return mesh.TCPInfo{}, false
	}
	return meshTCPInfo(c.conn.NetConn())
}

func (c *webSocketTransportConn) CloseWithReason(reason string) error {
	var err error
	c.closeOnce.Do(func() {
		close(c.done)
		err = c.writeControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, reason))
		if closeErr := c.conn.Close(); err == nil {
			err = closeErr
		}
	})
	return err
}

// LocalAddr 返回本地网络地址。
func (c *webSocketTransportConn) LocalAddr() string {
	return c.localAddr
}

// RemoteAddr 返回远程网络地址。
func (c *webSocketTransportConn) RemoteAddr() string {
	return c.remoteAddr
}

// Direction 返回连接方向：inbound或outbound。
func (c *webSocketTransportConn) Direction() string {
	return c.direction
}

// Transport 返回传输类型字符串websocket。
func (c *webSocketTransportConn) Transport() string {
	return transportWebSocket
}

// pingLoop 定期发送ping帧以保持连接活跃。
// 如果在ping上失败则关闭连接。
func (c *webSocketTransportConn) pingLoop() {
	ticker := time.NewTicker(c.pingInterval)
	defer ticker.Stop()

	for {
		select {
		case <-c.done:
			return
		case <-ticker.C:
			if !c.shouldSendPing(time.Now()) {
				continue
			}
			if err := c.writeMessage(context.Background(), websocket.PingMessage, nil); err != nil {
				_ = c.Close()
				return
			}
		}
	}
}

func (c *webSocketTransportConn) shouldSendPing(now time.Time) bool {
	// 随测试注入的周期缩放；生产环境是 45s 周期、40s 活动窗口。
	activityWindow := c.pingInterval * 8 / 9
	return now.Sub(time.Unix(0, c.lastWriteOrRead.Load())) >= activityWindow
}

// writeMessage 以二进制帧发送消息。支持上下文取消和写入截止时间。
func (c *webSocketTransportConn) writeMessage(ctx context.Context, messageType int, payload []byte) error {
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}

	if err := c.writeMu.LockContext(ctx); err != nil {
		return err
	}
	defer c.writeMu.Unlock()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-c.done:
		return errSessionClosed
	default:
	}

	if err := c.conn.SetWriteDeadline(writeDeadline(ctx, c.writeWait)); err != nil {
		c.abortWrite()
		return err
	}
	if err := c.conn.WriteMessage(messageType, payload); err != nil {
		// Gorilla and TLS retain a fatal write error. Waiting for the next ping
		// keeps selecting a permanently unusable adjacency until the next ping.
		// Closing the raw socket releases Receive so Runtime can remove it now.
		c.abortWrite()
		return err
	}
	c.lastWriteOrRead.Store(time.Now().UnixNano())
	return nil
}

func (c *webSocketTransportConn) abortWrite() {
	// Close the socket before entering closeOnce: a concurrent graceful close
	// may be waiting for this writer. Socket Close is safe with concurrent I/O.
	_ = c.conn.Close()
	c.closeOnce.Do(func() { close(c.done) })
}

// writeControl 可与数据写入并发；Gorilla 自身负责串行化与截止时间。
func (c *webSocketTransportConn) writeControl(messageType int, payload []byte) error {
	return c.conn.WriteControl(messageType, payload, time.Now().Add(c.writeWait))
}

// writeDeadline 计算写入截止时间，优先使用上下文截止。
func writeDeadline(ctx context.Context, wait time.Duration) time.Time {
	deadline := time.Now().Add(wait)
	if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
		return ctxDeadline
	}
	return deadline
}

// ctxDone 返回上下文的Done通道，nil安全。
func ctxDone(ctx context.Context) <-chan struct{} {
	if ctx == nil {
		return nil
	}
	return ctx.Done()
}

// addrString 将net.Addr转换为字符串，nil安全。
func addrString(addr net.Addr) string {
	if addr == nil {
		return ""
	}
	return addr.String()
}
