package dns

import (
	"context"
	"sync"
	"time"

	mdns "github.com/miekg/dns"
	"github.com/rs/zerolog/log"
	"github.com/tursom/turntf/internal/kv"
)

func (s *Server) notifyLoop(ctx context.Context, changes <-chan kv.Change, last uint32) {
	// Revision polling heals missed watch events, including a lost restore
	// notification. It reads local memory only and generates no network traffic.
	poll := time.NewTicker(time.Second)
	defer poll.Stop()
	debounce := time.NewTimer(time.Hour)
	if !debounce.Stop() {
		<-debounce.C
	}
	defer debounce.Stop()
	expiry := time.NewTimer(time.Hour)
	defer expiry.Stop()
	var pending <-chan time.Time
	// Keep the startup serial captured before subscribing. A query may already
	// have rebuilt the snapshot before this goroutine is first scheduled.
	armExpiry := func() {
		if !expiry.Stop() {
			select {
			case <-expiry.C:
			default:
			}
		}
		snap := s.snapshot.Load()
		if snap != nil && !snap.nextExpiry.IsZero() {
			delay := time.Until(snap.nextExpiry)
			if delay < 0 {
				delay = 0
			}
			expiry.Reset(delay)
		}
	}
	armExpiry()
	trigger := func() {
		if pending == nil {
			debounce.Reset(500 * time.Millisecond)
			pending = debounce.C
		}
	}
	for {
		select {
		case <-ctx.Done():
			return
		case change, ok := <-changes:
			if !ok {
				return
			}
			if change.Op == "restore" || change.Database == s.cfg.KVDatabase || change.Database == s.cfg.OverlayDatabase {
				trigger()
			}
		case <-expiry.C:
			trigger()
		case <-poll.C:
			snap := s.snapshot.Load()
			if !s.fresh(snap, time.Now()) || snap.serial != last {
				trigger()
			}
		case <-pending:
			pending = nil
			snap := s.current(time.Now())
			if snap.serial != last {
				s.sendNotifications(ctx, snap)
				last = snap.serial
			}
			armExpiry()
		}
	}
}

func (s *Server) sendNotifications(ctx context.Context, snap *zoneSnapshot) {
	// Only one batch runs at a time, bounding goroutines even if all targets
	// time out. Targets in a batch run concurrently with independent deadlines.
	var batch sync.WaitGroup
	for _, zone := range sortedZones(snap) {
		for _, target := range s.cfg.NotifyTargets {
			batch.Go(func() {
				message := new(mdns.Msg)
				message.SetNotify(zone)
				client := &mdns.Client{Net: "udp", Timeout: 2 * time.Second}
				response, _, err := client.ExchangeContext(ctx, message, target)
				if err != nil || response == nil || response.Rcode != mdns.RcodeSuccess || response.Opcode != mdns.OpcodeNotify {
					s.countResult("notify", "error")
					log.Warn().Err(err).Str("zone", zone).Str("target", target).Msg("dns: NOTIFY failed")
				} else {
					s.countResult("notify", "success")
				}
			})
		}
	}
	batch.Wait()
}
