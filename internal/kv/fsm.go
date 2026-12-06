package kv

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"sync"

	"github.com/hashicorp/raft"
)

var (
	ErrNotFound    = errors.New("kv: key not found")
	ErrCompareFail = errors.New("kv: compare failed")
	ErrPermission  = errors.New("kv: permission denied")
)

type Permission uint8

const (
	PermissionRead Permission = 1 << iota
	PermissionWrite
	PermissionAdmin
)

type Entry struct {
	Value          []byte `json:"value"`
	CreateRevision uint64 `json:"create_revision"`
	ModRevision    uint64 `json:"mod_revision"`
}

type Database struct {
	Owner string
	ACL   map[string]Permission
	Data  map[string]Entry
}

type State struct {
	Revision  uint64
	Databases map[string]Database
}

// Command is the deterministic state-machine input replicated by Raft.
type Command struct {
	Op         string     `json:"op"`
	Database   string     `json:"database,omitempty"`
	Key        string     `json:"key,omitempty"`
	Value      []byte     `json:"value,omitempty"`
	Owner      string     `json:"owner,omitempty"`
	Principal  string     `json:"principal,omitempty"`
	Permission Permission `json:"permission,omitempty"`
	Compare    []Compare  `json:"compare,omitempty"`
	Puts       []Put      `json:"puts,omitempty"`
	Deletes    []string   `json:"deletes,omitempty"`
}
type Compare struct {
	Key      string `json:"key"`
	Revision uint64 `json:"revision"`
	Exists   *bool  `json:"exists,omitempty"`
}
type Put struct {
	Key   string `json:"key"`
	Value []byte `json:"value"`
}
type Result struct {
	Revision  uint64
	Entries   []Entry
	Succeeded bool
}

type Change struct {
	Revision uint64
	Database string
	Key      string
	Op       string
	Value    []byte
}

type Watch struct {
	C      <-chan Change
	cancel func()
}

func (w Watch) Close() {
	if w.cancel != nil {
		w.cancel()
	}
}

type FSM struct {
	mu        sync.RWMutex
	state     State
	nextWatch uint64
	watchers  map[uint64]chan Change
}

func NewFSM() *FSM {
	return &FSM{state: State{Databases: make(map[string]Database)}, watchers: make(map[uint64]chan Change)}
}
func (f *FSM) Watch(database, prefix string) Watch {
	f.mu.Lock()
	f.nextWatch++
	id := f.nextWatch
	ch := make(chan Change, 64)
	f.watchers[id] = ch
	f.mu.Unlock()
	return Watch{C: ch, cancel: func() {
		f.mu.Lock()
		if old := f.watchers[id]; old != nil {
			delete(f.watchers, id)
			close(old)
		}
		f.mu.Unlock()
	}}
}
func (f *FSM) State() State { f.mu.RLock(); defer f.mu.RUnlock(); return cloneState(f.state) }

// Revision returns the local committed revision without copying the state.
func (f *FSM) Revision() uint64 {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.state.Revision
}

func (f *FSM) Apply(log *raft.Log) any {
	var cmd Command
	if err := json.Unmarshal(log.Data, &cmd); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	result, err := f.applyLocked(cmd)
	if errors.Is(err, ErrCompareFail) {
		return result
	}
	if err != nil {
		return err
	}
	change := Change{Revision: result.Revision, Database: cmd.Database, Key: cmd.Key, Op: cmd.Op, Value: append([]byte(nil), cmd.Value...)}
	for _, ch := range f.watchers {
		select {
		case ch <- change:
		default:
		}
	}
	return result
}
func (f *FSM) applyLocked(c Command) (Result, error) {
	f.state.Revision++
	db, ok := f.state.Databases[c.Database]
	if c.Op == "create_database" {
		if ok {
			return Result{}, fmt.Errorf("kv: database exists")
		}
		f.state.Databases[c.Database] = Database{Owner: c.Owner, ACL: map[string]Permission{c.Owner: PermissionRead | PermissionWrite | PermissionAdmin}, Data: map[string]Entry{}}
		return Result{Revision: f.state.Revision, Succeeded: true}, nil
	}
	if !ok {
		return Result{}, ErrNotFound
	}
	switch c.Op {
	case "grant":
		if c.Principal == "" {
			return Result{}, ErrPermission
		}
		if db.ACL == nil {
			db.ACL = map[string]Permission{}
		}
		db.ACL[c.Principal] = c.Permission
		f.state.Databases[c.Database] = db
	case "revoke":
		delete(db.ACL, c.Principal)
		f.state.Databases[c.Database] = db
	case "put":
		db.Data[c.Key] = Entry{Value: append([]byte(nil), c.Value...), CreateRevision: entryCreate(db.Data[c.Key], f.state.Revision), ModRevision: f.state.Revision}
		f.state.Databases[c.Database] = db
	case "delete":
		delete(db.Data, c.Key)
		f.state.Databases[c.Database] = db
	case "txn":
		for _, cmp := range c.Compare {
			e, exists := db.Data[cmp.Key]
			if cmp.Exists != nil && *cmp.Exists != exists {
				return Result{Revision: f.state.Revision, Succeeded: false}, ErrCompareFail
			}
			if cmp.Revision != 0 && (!exists || e.ModRevision != cmp.Revision) {
				return Result{Revision: f.state.Revision, Succeeded: false}, ErrCompareFail
			}
		}
		for _, p := range c.Puts {
			db.Data[p.Key] = Entry{Value: append([]byte(nil), p.Value...), CreateRevision: entryCreate(db.Data[p.Key], f.state.Revision), ModRevision: f.state.Revision}
		}
		for _, k := range c.Deletes {
			delete(db.Data, k)
		}
		f.state.Databases[c.Database] = db
	default:
		return Result{}, fmt.Errorf("kv: unknown operation %q", c.Op)
	}
	return Result{Revision: f.state.Revision, Succeeded: true}, nil
}
func entryCreate(e Entry, rev uint64) uint64 {
	if e.CreateRevision != 0 {
		return e.CreateRevision
	}
	return rev
}
func (f *FSM) Snapshot() (raft.FSMSnapshot, error) { return &snapshot{state: f.State()}, nil }
func (f *FSM) Restore(r io.ReadCloser) error {
	defer r.Close()
	var s State
	if err := json.NewDecoder(r).Decode(&s); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.state = normalizeState(s)
	// A restore replaces all databases. Notify every watcher while holding the
	// lock so cancellation cannot close a channel during delivery. As with Apply,
	// slow consumers must never block Raft; revision remains the source of truth.
	change := Change{Revision: f.state.Revision, Op: "restore"}
	for _, ch := range f.watchers {
		select {
		case ch <- change:
		default:
		}
	}
	return nil
}

type snapshot struct{ state State }

func (s *snapshot) Persist(sink raft.SnapshotSink) error {
	b, err := json.Marshal(s.state)
	if err == nil {
		_, err = sink.Write(b)
	}
	if err != nil {
		_ = sink.Cancel()
		return err
	}
	return sink.Close()
}
func (*snapshot) Release()     {}
func cloneState(s State) State { return normalizeState(s) }
func normalizeState(s State) State {
	// State is copied under a read lock. Allocate every map before writing so
	// readers and Raft snapshots neither mutate nor retain the live state.
	out := State{Revision: s.Revision, Databases: make(map[string]Database, len(s.Databases))}
	for n, d := range s.Databases {
		db := Database{
			Owner: d.Owner,
			ACL:   make(map[string]Permission, len(d.ACL)),
			Data:  make(map[string]Entry, len(d.Data)),
		}
		for principal, permission := range d.ACL {
			db.ACL[principal] = permission
		}
		for k, e := range d.Data {
			e.Value = append([]byte(nil), e.Value...)
			db.Data[k] = e
		}
		out.Databases[n] = db
	}
	return out
}
func Keys(d Database) []string {
	out := make([]string, 0, len(d.Data))
	for k := range d.Data {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
