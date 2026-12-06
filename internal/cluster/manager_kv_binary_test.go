package cluster

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"strconv"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/tursom/turntf/internal/kv"
	"github.com/tursom/turntf/internal/mesh"
)

func TestKVConsensusBinaryAcrossTransit(t *testing.T) {
	a, _, c := startLinearMeshManagers(t, func(slot int, cfg *Config) {
		if slot == 1 {
			cfg.KVConsensus = KVConsensusConfig{
				Enabled: true, Bootstrap: true, GroupID: "kv-test", DataDir: t.TempDir(),
				Voters:             []string{strconv.FormatInt(cfg.NodeID, 10)},
				HeartbeatTimeoutMs: 500, ElectionTimeoutMs: 500, LeaderLeaseTimeoutMs: 250,
			}
		}
	})
	waitForMeshRoute(t, a, c.cfg.NodeID, mesh.TrafficConsensus)
	waitForMeshRoute(t, c, a.cfg.NodeID, mesh.TrafficConsensus)
	if hasAdjacencyFor(a.MeshRuntime().Runtime().Adjacencies(), c.cfg.NodeID) {
		t.Fatal("test requires a multi-hop target")
	}
	if cfg := a.kvNode.Raft().ReloadableConfig(); cfg.HeartbeatTimeout != 500*time.Millisecond || cfg.ElectionTimeout != 500*time.Millisecond {
		t.Fatalf("manager did not pass raft timeouts: %+v", cfg)
	}
	// 远端使用传输层消费者，直接检查线缆前缀与快照正文，避免让真实 FSM
	// 安装测试用的任意快照。发送端使用 startKVConsensus 创建的生产传输。
	remote := kv.NewTransport(raft.ServerAddress(strconv.FormatInt(c.cfg.NodeID, 10)), c.ConsensusSender("kv-test"))
	t.Cleanup(func() { _ = remote.Close() })
	c.SetConsensusMessageHandler(func(_ context.Context, source int64, message *mesh.ConsensusMessage) error {
		if !bytes.HasPrefix(message.GetPayload(), []byte{'T', 'F', 'R', 1}) {
			return fmt.Errorf("expected binary consensus payload")
		}
		return remote.DeliverFrom(raft.ServerAddress(strconv.FormatInt(source, 10)), message.GetPayload())
	})
	snapshot := []byte("multi-hop snapshot body")
	results := make(chan error, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go func() {
		for i := 0; i < 2; i++ {
			select {
			case rpc := <-remote.Consumer():
				switch command := rpc.Command.(type) {
				case *raft.AppendEntriesRequest:
					rpc.Respond(&raft.AppendEntriesResponse{Term: command.Term, Success: true}, nil)
				case *raft.InstallSnapshotRequest:
					body, err := io.ReadAll(rpc.Reader)
					if err != nil || !bytes.Equal(body, snapshot) || command.Size != int64(len(snapshot)) {
						err = fmt.Errorf("snapshot = %q, size=%d, read error=%v", body, command.Size, err)
						rpc.Respond(nil, err)
						results <- err
						return
					}
					rpc.Respond(&raft.InstallSnapshotResponse{Term: command.Term, Success: true}, nil)
				default:
					err := fmt.Errorf("unexpected RPC %T", command)
					rpc.Respond(nil, err)
					results <- err
					return
				}
			case <-ctx.Done():
				results <- ctx.Err()
				return
			}
		}
		results <- nil
	}()
	target := raft.ServerAddress(strconv.FormatInt(c.cfg.NodeID, 10))
	var appendResponse raft.AppendEntriesResponse
	if err := a.kvTransport.AppendEntries(raft.ServerID(target), target, &raft.AppendEntriesRequest{Term: 1}, &appendResponse); err != nil || !appendResponse.Success {
		t.Fatalf("multi-hop append: %+v, %v", appendResponse, err)
	}
	var snapshotResponse raft.InstallSnapshotResponse
	if err := a.kvTransport.InstallSnapshot(raft.ServerID(target), target, &raft.InstallSnapshotRequest{Term: 1, Size: int64(len(snapshot))}, &snapshotResponse, bytes.NewReader(snapshot)); err != nil || !snapshotResponse.Success {
		t.Fatalf("multi-hop snapshot: %+v, %v", snapshotResponse, err)
	}
	if err := <-results; err != nil {
		t.Fatal(err)
	}
}
