package dns

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	mdns "github.com/miekg/dns"
)

type Server struct {
	cfg             Config
	source          KVStateSource
	snapshot        atomic.Pointer[zoneSnapshot]
	rebuildMu       sync.Mutex
	lastSerial      uint32
	lastContentHash [32]byte
	lifecycleMu     sync.Mutex
	started, closed bool
	udp, tcp        *mdns.Server
	cancel          context.CancelFunc
	wg              sync.WaitGroup
	errors          chan error
	statsMu         sync.Mutex
	queries         map[[3]string]uint64
	axfr, notify    map[string]uint64
}

func NewServer(cfg Config, source KVStateSource) (*Server, error) {
	cfg, err := cfg.Normalize()
	if err != nil {
		return nil, err
	}
	if cfg.Enabled && source == nil {
		return nil, errors.New("dns: local KV source is required")
	}
	return &Server{cfg: cfg, source: source, errors: make(chan error, 2), queries: map[[3]string]uint64{}, axfr: map[string]uint64{}, notify: map[string]uint64{}}, nil
}

// Start binds both protocols before returning. A failed second bind releases
// the first socket, so startup never leaves a partially available DNS service.
func (s *Server) Start(ctx context.Context) error {
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()
	if s.closed {
		return errors.New("dns: server is closed")
	}
	if s.started {
		return errors.New("dns: server already started")
	}
	if !s.cfg.Enabled {
		return nil
	}
	tcp, err := net.Listen("tcp", s.cfg.ListenAddr)
	if err != nil {
		return fmt.Errorf("dns TCP listen: %w", err)
	}
	udp, err := net.ListenPacket("udp", s.cfg.ListenAddr)
	if err != nil {
		_ = tcp.Close()
		return fmt.Errorf("dns UDP listen: %w", err)
	}
	runCtx, cancel := context.WithCancel(ctx)
	s.cancel = cancel
	initial := s.current(time.Now())
	s.udp = &mdns.Server{PacketConn: udp, Handler: s, UDPSize: 4096, ReadTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second}
	s.tcp = &mdns.Server{Listener: tcp, Handler: s, ReadTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second}
	// Waiting for NotifyStartedFunc avoids racing Shutdown against server activation.
	for _, srv := range []*mdns.Server{s.udp, s.tcp} {
		ready := make(chan struct{})
		srv.NotifyStartedFunc = func() { close(ready) }
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			if err := srv.ActivateAndServe(); err != nil {
				select {
				case s.errors <- err:
				default:
				}
			}
		}()
		<-ready
	}
	s.started = true
	if len(s.cfg.NotifyTargets) > 0 {
		// Register before returning so writes immediately after Start cannot be missed.
		watch := s.source.Watch("", "")
		s.wg.Add(1)
		go func() { defer s.wg.Done(); defer watch.Close(); s.notifyLoop(runCtx, watch.C, initial.serial) }()
	}
	return nil
}
func (s *Server) Errors() <-chan error { return s.errors }
func (s *Server) Close() error {
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	if s.cancel != nil {
		s.cancel()
	}
	var result error
	for _, srv := range []*mdns.Server{s.udp, s.tcp} {
		if srv != nil {
			result = errors.Join(result, srv.Shutdown())
		}
	}
	s.wg.Wait()
	return result
}
func (s *Server) Stats() Stats {
	stats := Stats{Enabled: s.cfg.Enabled, ListenAddr: s.cfg.ListenAddr, Zone: s.cfg.Zone, ReverseZone: s.cfg.ReverseZone, ZoneSerial: map[string]uint32{}, AXFR: map[string]uint64{}, Notify: map[string]uint64{}}
	if s.cfg.Enabled {
		snap := s.current(time.Now())
		stats.StaticRecords = snap.staticRecords
		stats.DynamicRecords = snap.dynamicRecords
		for name := range snap.zones {
			stats.ZoneSerial[name] = snap.serial
		}
	}
	s.statsMu.Lock()
	defer s.statsMu.Unlock()
	for labels, count := range s.queries {
		stats.QueriesTotal += count
		stats.Queries = append(stats.Queries, QueryCounter{labels[0], labels[1], labels[2], count})
	}
	sort.Slice(stats.Queries, func(i, j int) bool {
		a, b := stats.Queries[i], stats.Queries[j]
		if a.QType != b.QType {
			return a.QType < b.QType
		}
		if a.RCode != b.RCode {
			return a.RCode < b.RCode
		}
		return a.Proto < b.Proto
	})
	for result, count := range s.axfr {
		stats.AXFR[result] = count
		stats.AXFRTotal += count
	}
	for result, count := range s.notify {
		stats.Notify[result] = count
		stats.NotifyTotal += count
	}
	return stats
}
func (s *Server) countQuery(qtype uint16, rcode int, proto string) {
	typeName := mdns.TypeToString[qtype]
	if typeName == "" {
		typeName = "OTHER"
	}
	codeName := mdns.RcodeToString[rcode]
	if codeName == "" {
		codeName = "OTHER"
	}
	s.statsMu.Lock()
	s.queries[[3]string{typeName, codeName, proto}]++
	s.statsMu.Unlock()
}
func (s *Server) countResult(kind, result string) {
	s.statsMu.Lock()
	defer s.statsMu.Unlock()
	if kind == "axfr" {
		s.axfr[result]++
	} else {
		s.notify[result]++
	}
}
