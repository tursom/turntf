package kv

import (
	"bytes"
	"encoding/json"
	"io"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

func isolationState() State {
	return State{Revision: 7, Databases: map[string]Database{
		"dns": {
			Owner: "owner",
			ACL:   map[string]Permission{"owner": PermissionRead | PermissionWrite | PermissionAdmin},
			Data: map[string]Entry{
				"record":  {Value: []byte("original"), CreateRevision: 2, ModRevision: 7},
				"removed": {Value: []byte("keep"), CreateRevision: 3, ModRevision: 3},
			},
		},
	}}
}

func TestFSMStateDeepCopy(t *testing.T) {
	f := NewFSM()
	f.state = isolationState()
	state := f.State()
	db := state.Databases["dns"]
	db.Owner = "changed"
	db.ACL["owner"] = 0
	db.ACL["reader"] = PermissionRead
	db.Data["record"].Value[0] = 'X'
	db.Data["added"] = Entry{Value: []byte("new")}
	delete(db.Data, "removed")
	state.Databases["dns"] = db
	state.Databases["other"] = Database{}
	delete(state.Databases, "dns")
	if got := f.State(); !reflect.DeepEqual(got, isolationState()) {
		t.Fatalf("caller changed live state: %+v", got)
	}

	state = f.State()
	apply(t, f, Command{Op: "put", Database: "dns", Key: "record", Value: []byte("updated")}, 8)
	apply(t, f, Command{Op: "delete", Database: "dns", Key: "removed"}, 9)
	apply(t, f, Command{Op: "grant", Database: "dns", Principal: "reader", Permission: PermissionRead}, 10)
	apply(t, f, Command{Op: "revoke", Database: "dns", Principal: "owner"}, 11)
	apply(t, f, Command{Op: "create_database", Database: "other", Owner: "owner"}, 12)
	if !reflect.DeepEqual(state, isolationState()) {
		t.Fatalf("live writes changed detached state: %+v", state)
	}
}

func TestFSMNormalizeStateCopiesAndInitializesMaps(t *testing.T) {
	for name, copyState := range map[string]func(State) State{"normalize": normalizeState, "clone": cloneState} {
		t.Run(name, func(t *testing.T) {
			input := isolationState()
			input.Databases["empty"] = Database{Owner: "empty-owner"}
			out := copyState(input)
			empty := out.Databases["empty"]
			if empty.ACL == nil || empty.Data == nil || empty.Owner != "empty-owner" {
				t.Fatalf("maps were not normalized: %+v", empty)
			}
			if input.Databases["empty"].ACL != nil || input.Databases["empty"].Data != nil {
				t.Fatal("normalization wrote into the source database map")
			}
			out.Databases["dns"].ACL["owner"] = 0
			out.Databases["dns"].Data["record"].Value[0] = 'X'
			delete(out.Databases["dns"].Data, "removed")
			delete(out.Databases, "empty")
			want := isolationState()
			want.Databases["empty"] = Database{Owner: "empty-owner"}
			if !reflect.DeepEqual(input, want) {
				t.Fatalf("copy shares mutable storage: %+v", input)
			}
			if got := copyState(State{}); got.Databases == nil || got.Revision != 0 {
				t.Fatalf("empty state not normalized: %+v", got)
			}
		})
	}
}

type isolationSnapshotSink struct{ bytes.Buffer }

func (*isolationSnapshotSink) ID() string    { return "isolation-test" }
func (*isolationSnapshotSink) Close() error  { return nil }
func (*isolationSnapshotSink) Cancel() error { return nil }

func TestFSMSnapshotIsolatedUntilPersist(t *testing.T) {
	f := NewFSM()
	f.state = isolationState()
	snap, err := f.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Release()
	apply(t, f, Command{Op: "put", Database: "dns", Key: "record", Value: []byte("updated")}, 8)
	apply(t, f, Command{Op: "delete", Database: "dns", Key: "removed"}, 9)
	apply(t, f, Command{Op: "grant", Database: "dns", Principal: "reader", Permission: PermissionRead}, 10)
	apply(t, f, Command{Op: "create_database", Database: "other", Owner: "owner"}, 11)
	sink := &isolationSnapshotSink{}
	if err := snap.Persist(sink); err != nil {
		t.Fatal(err)
	}
	restored := NewFSM()
	if err := restored.Restore(io.NopCloser(bytes.NewReader(sink.Bytes()))); err != nil {
		t.Fatal(err)
	}
	if got := restored.State(); !reflect.DeepEqual(got, isolationState()) {
		t.Fatalf("persisted snapshot changed after capture: %+v", got)
	}
	if restored.Revision() != 7 {
		t.Fatalf("restored revision = %d, want 7", restored.Revision())
	}
}

func TestFSMRevisionAndRestoreWatchers(t *testing.T) {
	f := NewFSM()
	if f.Revision() != 0 {
		t.Fatal("new FSM has a nonzero revision")
	}
	result := apply(t, f, Command{Op: "create_database", Database: "dns", Owner: "owner"}, 1)
	if f.Revision() != result.Revision {
		t.Fatal("revision did not follow Apply")
	}
	all := f.Watch("", "")
	defer all.Close()
	filtered := f.Watch("dns", "zones/turntf/")
	defer filtered.Close()
	slow := f.Watch("other", "unrelated/")
	defer slow.Close()
	closed := f.Watch("", "")
	closed.Close()
	// Fill one subscriber without consuming it. It must not delay the restore
	// or delivery to other subscribers, even if the restored revision is lower.
	for _, ch := range f.watchers {
		if ch == slow.C {
			for len(ch) < cap(ch) {
				ch <- Change{Op: "old"}
			}
		}
	}
	data, err := json.Marshal(isolationState())
	if err != nil {
		t.Fatal(err)
	}
	for _, input := range []string{string(data), `{}`} {
		done := make(chan error, 1)
		go func() { done <- f.Restore(io.NopCloser(strings.NewReader(input))) }()
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(time.Second):
			<-slow.C // Unblock a regressed implementation before cleanup takes the lock.
			t.Fatal("Restore blocked on a full watcher")
		}
		for _, watch := range []Watch{all, filtered} {
			select {
			case change := <-watch.C:
				want := Change{Revision: f.Revision(), Op: "restore"}
				if !reflect.DeepEqual(change, want) {
					t.Fatalf("restore notification = %+v, want %+v", change, want)
				}
			default:
				t.Fatal("missing restore notification")
			}
		}
	}
	if f.Revision() != 0 || f.State().Databases == nil {
		t.Fatal("empty snapshot did not reset and normalize state")
	}
	if err := f.Restore(io.NopCloser(strings.NewReader(`{invalid`))); err == nil {
		t.Fatal("invalid restore succeeded")
	}
	if f.Revision() != 0 || len(f.State().Databases) != 0 {
		t.Fatal("failed restore changed state")
	}
	select {
	case change := <-all.C:
		t.Fatalf("failed restore emitted %+v", change)
	default:
	}
}

func TestFSMConcurrentStateReaders(t *testing.T) {
	f := NewFSM()
	f.state = isolationState()
	var readers sync.WaitGroup
	for i := 0; i < 8; i++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for j := 0; j < 100; j++ {
				state := f.State()
				entry := state.Databases["dns"].Data["record"]
				if string(entry.Value) != "original" || entry.ModRevision > state.Revision || f.Revision() < state.Revision {
					t.Error("inconsistent state snapshot")
					return
				}
				entry.Value[0] = 'X'
				delete(state.Databases["dns"].ACL, "owner")
				delete(state.Databases["dns"].Data, "record")
				delete(state.Databases, "dns")
			}
		}()
	}
	for i := uint64(8); i < 108; i++ {
		apply(t, f, Command{Op: "put", Database: "dns", Key: "record", Value: []byte("original")}, i)
	}
	readers.Wait()
	if !f.Can("dns", "owner", PermissionRead) {
		t.Fatal("detached readers changed the live ACL")
	}
}
