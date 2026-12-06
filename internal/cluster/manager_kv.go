package cluster

import (
	"context"
	"fmt"
	"path/filepath"
	"strconv"
	"time"

	"github.com/hashicorp/raft"
	"github.com/tursom/turntf/internal/kv"
	"github.com/tursom/turntf/internal/mesh"
)

func (m *Manager) startKVConsensus() error {
	cfg := m.cfg.KVConsensus
	if !cfg.Enabled {
		return nil
	}
	voters := make([]raft.Server, 0, len(cfg.Voters))
	for _, raw := range cfg.Voters {
		id, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			return fmt.Errorf("kv voter %q: %w", raw, err)
		}
		voters = append(voters, raft.Server{ID: raft.ServerID(raw), Address: raft.ServerAddress(raw)})
		_ = id
	}
	if err := kv.ValidateVoters(raft.ServerID(strconv.FormatInt(m.cfg.NodeID, 10)), voters); err != nil {
		return err
	}
	dataDir := cfg.DataDir
	if !filepath.IsAbs(dataDir) {
		dataDir = filepath.Join(".", dataDir)
	}
	transport := kv.NewTransport(raft.ServerAddress(strconv.FormatInt(m.cfg.NodeID, 10)), nil,
		kv.WithTransportContext(m.ctx),
		kv.WithConsensusSender(func(ctx context.Context, target raft.ServerAddress, payload []byte) error {
			return m.SendConsensusMessage(ctx, parseConsensusTarget(target), cfg.GroupID, 0, payload)
		}),
		kv.WithBinaryConsensus(func(_ raft.ServerAddress) bool {
			binding := m.MeshRuntime()
			// mesh-v1alpha4 统一升级后，多跳节点也支持二进制共识和快照正文。
			return binding != nil && binding.Runtime() != nil
		}))
	node, err := kv.NewPersistentNode(kv.NodeOptions{
		ID:                 raft.ServerID(strconv.FormatInt(m.cfg.NodeID, 10)),
		Address:            raft.ServerAddress(strconv.FormatInt(m.cfg.NodeID, 10)),
		Transport:          transport,
		HeartbeatTimeout:   time.Duration(cfg.HeartbeatTimeoutMs) * time.Millisecond,
		ElectionTimeout:    time.Duration(cfg.ElectionTimeoutMs) * time.Millisecond,
		LeaderLeaseTimeout: time.Duration(cfg.LeaderLeaseTimeoutMs) * time.Millisecond,
		CommitTimeout:      time.Duration(cfg.CommitTimeoutMs) * time.Millisecond,
	}, dataDir)
	if err != nil {
		_ = transport.Close()
		return err
	}
	m.kvNode = node
	m.kvTransport = transport
	m.SetConsensusMessageHandler(func(_ context.Context, source int64, message *mesh.ConsensusMessage) error {
		if message.GetGroupId() != cfg.GroupID {
			return fmt.Errorf("kv consensus group mismatch: %q", message.GetGroupId())
		}
		return transport.DeliverFrom(raft.ServerAddress(strconv.FormatInt(source, 10)), message.GetPayload())
	})
	if cfg.Bootstrap && !node.HasExistingState() {
		if err := node.Bootstrap(voters); err != nil {
			_ = node.Close()
			_ = transport.Close()
			m.kvNode = nil
			m.kvTransport = nil
			return err
		}
	}
	if !cfg.Bootstrap && !node.HasExistingState() {
		_ = node.Close()
		_ = transport.Close()
		m.kvNode = nil
		m.kvTransport = nil
		return fmt.Errorf("kv consensus node has no durable membership; configure bootstrap on exactly one voter")
	}
	return nil
}
func parseConsensusTarget(target raft.ServerAddress) int64 {
	id, _ := strconv.ParseInt(string(target), 10, 64)
	return id
}
