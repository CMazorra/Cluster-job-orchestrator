//go:build unix

package node

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"orchestrator/replication"
	"orchestrator/replication/filestore"
)

const token = "secret"

// cluster is five nodes in this process, with real files and real HTTP over
// the loopback interface.
type cluster struct {
	t     *testing.T
	dirs  map[replication.ReplicaID]string
	addrs map[replication.ReplicaID]string
	ids   []replication.ReplicaID
	nodes map[replication.ReplicaID]*member
}

type member struct {
	*Node
	store  *filestore.Store
	server *http.Server
}

func newCluster(t *testing.T, initialized bool) *cluster {
	t.Helper()
	c := &cluster{t: t, dirs: map[replication.ReplicaID]string{}, addrs: map[replication.ReplicaID]string{}, nodes: map[replication.ReplicaID]*member{}}
	listeners := map[replication.ReplicaID]net.Listener{}
	for id := replication.ReplicaID(1); id <= 5; id++ {
		c.ids = append(c.ids, id)
		c.dirs[id] = t.TempDir()
		if initialized {
			s, err := filestore.Open(c.dirs[id], id)
			if err != nil {
				t.Fatal(err)
			}
			if err := replication.Initialize(s); err != nil {
				t.Fatal(err)
			}
			s.Close()
		}
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners[id], c.addrs[id] = l, l.Addr().String()
	}
	for _, id := range c.ids {
		c.start(id, listeners[id])
	}
	t.Cleanup(func() {
		for _, id := range c.ids {
			c.stop(id)
		}
	})
	return c
}

func (c *cluster) config(id replication.ReplicaID) Config {
	rc := replication.DefaultConfig(id, c.ids)
	rc.HeartbeatInterval = 50 * time.Millisecond
	rc.ElectionMin, rc.ElectionMax = 250*time.Millisecond, 500*time.Millisecond
	rc.QuorumTimeout = 500 * time.Millisecond
	return Config{Replica: rc, Addrs: c.addrs, Token: token, TickInterval: 5 * time.Millisecond, RequestTimeout: 200 * time.Millisecond}
}

func (c *cluster) start(id replication.ReplicaID, l net.Listener) {
	c.t.Helper()
	store, err := filestore.Open(c.dirs[id], id)
	if err != nil {
		c.t.Fatal(err)
	}
	if l == nil {
		if l, err = net.Listen("tcp", c.addrs[id]); err != nil {
			c.t.Fatal(err)
		}
	}
	n, err := Start(c.config(id), store)
	if err != nil {
		c.t.Fatal(err)
	}
	m := &member{Node: n, store: store, server: &http.Server{Handler: n.Handler()}}
	go m.server.Serve(l)
	c.nodes[id] = m
}

func (c *cluster) stop(id replication.ReplicaID) {
	if m := c.nodes[id]; m != nil {
		m.server.Close()
		m.Close()
		m.store.Close()
		delete(c.nodes, id)
	}
}

// eventually waits for a condition that depends on real time.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		if cond() {
			return
		}
	}
	t.Fatalf("timed out waiting for %s", what)
}

// leader waits for a leader that is ready.
func (c *cluster) leader() *member {
	c.t.Helper()
	var l *member
	eventually(c.t, "a ready leader", func() bool {
		l = nil
		for _, m := range c.nodes {
			if s := m.Status(); s.Ready && (l == nil || s.Term > l.Status().Term) {
				l = m
			}
		}
		return l != nil
	})
	return l
}

// write keeps proposing until a leader accepts, and returns when it does.
func (c *cluster) write(value string) {
	c.t.Helper()
	eventually(c.t, "a write to be accepted", func() bool {
		b, err := c.leader().Propose(func([]byte) ([]byte, bool) { return []byte(value), true })
		if err != nil {
			return false
		}
		return c.wait(b) == nil
	})
}

func (c *cluster) wait(b replication.Barrier) error {
	for _, m := range c.nodes {
		if m.Status().Role == "leader" && m.Status().Term == b.Term {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			return m.Wait(ctx, b)
		}
	}
	return replication.ErrLeadershipLost
}

// onDisk reads the state file of a stopped or running replica.
func (c *cluster) onDisk(id replication.ReplicaID) string {
	n := c.nodes[id]
	if n == nil {
		return ""
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	p, _, err := n.store.Load()
	if err != nil {
		c.t.Fatal(err)
	}
	if p.State == nil {
		return ""
	}
	return string(p.State.Data)
}

func (c *cluster) holding(value string) int {
	count := 0
	for _, id := range c.ids {
		if c.onDisk(id) == value {
			count++
		}
	}
	return count
}

func TestAcceptedWriteIsOnAMajorityAndReachesAll(t *testing.T) {
	c := newCluster(t, true)
	c.write(`{"goal":3}`)
	if n := c.holding(`{"goal":3}`); n < 3 {
		t.Fatalf("accepted with %d copies on disk", n)
	}
	eventually(t, "every disk to have it", func() bool { return c.holding(`{"goal":3}`) == 5 })
}

func TestTwoFailuresAndRestart(t *testing.T) {
	c := newCluster(t, true)
	for i := range 4 {
		value := fmt.Sprintf(`{"write":%d}`, i)
		c.write(value)
		old := c.leader()
		oldID, oldTerm := old.Status().ReplicaID, old.Status().Term
		other := oldID%5 + 1
		c.stop(oldID)
		c.stop(other)
		l := c.leader()
		if s := l.Status(); s.Term <= oldTerm {
			t.Fatalf("new leader in term %d, after term %d", s.Term, oldTerm)
		}
		if got := c.onDisk(l.Status().ReplicaID); got != value {
			t.Fatalf("the new leader has %s, the accepted state was %s", got, value)
		}
		next := fmt.Sprintf(`{"write":%d,"two_down":true}`, i)
		c.write(next)
		c.start(oldID, nil)
		c.start(other, nil)
		eventually(t, "the restarted replicas to catch up", func() bool { return c.holding(next) == 5 })
	}
}

func TestWithoutMajorityNothingIsConfirmed(t *testing.T) {
	c := newCluster(t, true)
	c.write(`{"v":1}`)
	l := c.leader()
	id := l.Status().ReplicaID
	stopped := 0
	for _, other := range c.ids {
		if other != id && stopped < 3 {
			c.stop(other)
			stopped++
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if b, err := l.Propose(func([]byte) ([]byte, bool) { return []byte(`{"v":2}`), true }); err == nil {
		if err := l.Wait(ctx, b); err == nil {
			t.Fatal("a write was accepted by two replicas")
		}
	}
	if b, err := l.ConfirmLeadership(); err == nil {
		if err := l.Wait(ctx, b); err == nil {
			t.Fatal("leadership was confirmed by two replicas")
		}
	}
	eventually(t, "the isolated leader to step down", func() bool { return l.Status().Role != "leader" })
}

// Concurrent changes are applied one after another: none is lost.
func TestConcurrentProposals(t *testing.T) {
	c := newCluster(t, true)
	l := c.leader()
	const writers, each = 20, 5
	var wg sync.WaitGroup
	var accepted atomic.Int64
	for range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range each {
				b, err := l.Propose(func(data []byte) ([]byte, bool) {
					n := 0
					if len(data) > 0 {
						if err := json.Unmarshal(data, &n); err != nil {
							panic(err)
						}
					}
					return fmt.Appendf(nil, "%d", n+1), true
				})
				if err != nil {
					t.Error(err)
					return
				}
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				err = l.Wait(ctx, b)
				cancel()
				if err != nil {
					t.Error(err)
					return
				}
				accepted.Add(1)
			}
		}()
	}
	wg.Wait()
	if accepted.Load() != writers*each {
		t.Fatalf("%d accepted", accepted.Load())
	}
	eventually(t, "every replica to have the total", func() bool { return c.holding("100") == 5 })
	b, err := l.ConfirmLeadership()
	if err != nil {
		t.Fatal(err)
	}
	if err := c.wait(b); err != nil || string(b.Snapshot.Data) != "100" {
		t.Fatalf("read %s, error %v", b.Snapshot.Data, err)
	}
}

func TestUninitializedGroupNeverElects(t *testing.T) {
	c := newCluster(t, false)
	time.Sleep(1500 * time.Millisecond) // three times the longest election timeout
	for id, m := range c.nodes {
		if s := m.Status(); !s.Unseeded || s.Role != "follower" || s.Term != 0 {
			t.Fatalf("replica %d: %+v", id, s)
		}
	}
}

func TestLostDiskIsFilledByTheLeader(t *testing.T) {
	c := newCluster(t, true)
	c.write(`{"v":1}`)
	id := c.leader().Status().ReplicaID%5 + 1
	c.stop(id)
	c.dirs[id] = t.TempDir()
	c.start(id, nil)
	eventually(t, "the empty replica to receive the state", func() bool {
		return !c.nodes[id].Status().Unseeded && c.onDisk(id) == `{"v":1}`
	})
}

// --- One node ----------------------------------------------------------------

// lone starts one node whose peers are all down.
func lone(t *testing.T, storage replication.Storage) (*Node, *httptest.Server) {
	t.Helper()
	c := &cluster{t: t, addrs: map[replication.ReplicaID]string{}}
	for id := replication.ReplicaID(1); id <= 5; id++ {
		c.ids = append(c.ids, id)
		c.addrs[id] = fmt.Sprintf("127.0.0.1:%d", id) // nothing listens there
	}
	cfg := c.config(1)
	cfg.Replica.ElectionMin, cfg.Replica.ElectionMax = time.Hour, 2*time.Hour
	n, err := Start(cfg, storage)
	if err != nil {
		t.Fatal(err)
	}
	s := httptest.NewServer(n.Handler())
	t.Cleanup(func() { s.Close(); n.Close() })
	return n, s
}

type memory struct {
	p    replication.Persistent
	fail atomic.Bool
}

func (m *memory) Load() (replication.Persistent, bool, error) { return m.p, true, nil }
func (m *memory) Save(p replication.Persistent) error {
	if m.fail.Load() {
		return errors.New("disk full")
	}
	m.p = p
	return nil
}

func seeded() *memory { return &memory{p: replication.Persistent{State: &replication.State{}}} }

func post(t *testing.T, url, auth, body string) (int, string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, strings.TrimSpace(string(raw))
}

const vote = `{"term":9,"candidate_id":2,"state_term":0,"version":0}`

func TestRefusedMessagesChangeNothing(t *testing.T) {
	n, s := lone(t, seeded())
	for _, tc := range []struct {
		name, path, auth, body string
		status                 int
	}{
		{"no token", votePath, "", vote, 401},
		{"wrong token", votePath, "Bearer other", vote, 401},
		{"token without scheme", votePath, token, vote, 401},
		{"not JSON", votePath, "Bearer " + token, "{", 400},
		{"no state_term", votePath, "Bearer " + token, `{"term":9,"candidate_id":2,"version":0}`, 400},
		{"not a member", votePath, "Bearer " + token, `{"term":9,"candidate_id":7,"state_term":0,"version":0}`, 400},
		{"from itself", votePath, "Bearer " + token, `{"term":9,"candidate_id":1,"state_term":0,"version":0}`, 400},
		{"state without data", appendPath, "Bearer " + token, `{"term":9,"leader_id":2,"round":1,"state":{"state_term":9,"version":1}}`, 400},
		{"too large", votePath, "Bearer " + token, strings.Repeat(" ", maxBody) + vote, 400},
	} {
		if status, body := post(t, s.URL+tc.path, tc.auth, tc.body); status != tc.status {
			t.Errorf("%s: status %d: %s", tc.name, status, body)
		}
		if term := n.Status().Term; term != 0 {
			t.Fatalf("%s: the term moved to %d", tc.name, term)
		}
	}
	if status, body := post(t, s.URL+votePath, "Bearer "+token, vote); status != 200 || body != `{"replica_id":1,"term":9,"granted":true}` {
		t.Fatalf("valid vote: %d %s", status, body)
	}
}

// A vote that could not be saved must not be given: after a restart the
// replica would vote again in the same term.
func TestFailedSaveIsNeverAnswered(t *testing.T) {
	m := seeded()
	n, s := lone(t, m)
	m.fail.Store(true)
	if status, body := post(t, s.URL+votePath, "Bearer "+token, vote); status == 200 {
		t.Fatalf("answered %s", body)
	}
	select {
	case <-n.Done():
	case <-time.After(time.Second):
		t.Fatal("still running after a failed save")
	}
	if n.Err() == nil || !strings.Contains(n.Err().Error(), "disk full") {
		t.Fatalf("error %v", n.Err())
	}
	m.fail.Store(false)
	if status, body := post(t, s.URL+votePath, "Bearer "+token, vote); status == 200 {
		t.Fatalf("answered after failing: %s", body)
	}
	if _, err := n.Propose(func([]byte) ([]byte, bool) { return nil, false }); !errors.Is(err, ErrStopped) {
		t.Fatalf("propose: %v", err)
	}
}

// Two addresses that lead to one replica must not give two votes.
func TestAnswersFromAnotherReplicaDoNotCount(t *testing.T) {
	liar := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		var v voteRequest
		if json.NewDecoder(req.Body).Decode(&v) != nil || v.Term == nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		body, _ := encodeResponse(2, replication.VoteResponse{Term: *v.Term, Granted: true})
		writeJSON(w, body)
	}))
	defer liar.Close()
	addr := strings.TrimPrefix(liar.URL, "http://")
	_, port, _ := net.SplitHostPort(addr)
	c := &cluster{t: t, ids: []replication.ReplicaID{1, 2, 3, 4, 5}, addrs: map[replication.ReplicaID]string{
		1: "127.0.0.1:1", 2: addr, 3: "localhost:" + port, 4: "127.0.0.1:4", 5: "127.0.0.1:5",
	}}
	n, err := Start(c.config(1), seeded())
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	eventually(t, "several elections", func() bool { return n.Status().Term >= 4 })
	if s := n.Status(); s.StateTerm != 0 || s.Role == "leader" {
		t.Fatalf("elected with the votes of one other replica: %+v", s)
	}
}

// --- Encoding ----------------------------------------------------------------

func TestMessagesSurviveTheWire(t *testing.T) {
	for _, m := range []replication.Message{
		replication.VoteRequest{Term: 3, Candidate: 2, StateTerm: 2, Version: 1<<63 + 1},
		replication.AppendRequest{Term: 3, Leader: 2, Round: 9},
		replication.AppendRequest{Term: 3, Leader: 2, Round: 9, State: &replication.State{}},
		replication.AppendRequest{Term: 3, Leader: 2, Round: 9, State: &replication.State{Term: 3, Version: 4, Data: []byte(`{"a":"<b>"}`)}},
	} {
		path, body, err := encodeRequest(m)
		if err != nil {
			t.Fatal(err)
		}
		from, got, err := decodeRequest(path, body)
		if err != nil || from != 2 {
			t.Fatalf("%+v: from %d, error %v", m, from, err)
		}
		if a, b := fmt.Sprintf("%+v", flat(m)), fmt.Sprintf("%+v", flat(got)); a != b {
			t.Errorf("sent %s, received %s", a, b)
		}
	}
	for path, answers := range map[string][]replication.Message{
		votePath: {replication.VoteResponse{Term: 3, Granted: true}, replication.VoteResponse{Term: 4}},
		appendPath: {
			replication.AppendResponse{Term: 3, OK: true, Round: 9, HasState: true, StateTerm: 3, Version: 4},
			replication.AppendResponse{Term: 3, OK: true, Round: 9, HasState: true},
			replication.AppendResponse{Term: 3, OK: true, Round: 9},
			replication.AppendResponse{Term: 4},
		},
	} {
		for _, m := range answers {
			body, err := encodeResponse(5, m)
			if err != nil {
				t.Fatal(err)
			}
			from, got, err := decodeResponse(path, body)
			if err != nil || from != 5 || got != m {
				t.Errorf("sent %+v, received %+v from %d, error %v", m, got, from, err)
			}
		}
	}
}

// flat makes the state of an append comparable, keeping apart no state, a
// state without data, and a state with data.
func flat(m replication.Message) any {
	a, ok := m.(replication.AppendRequest)
	if !ok {
		return m
	}
	state := "none"
	if a.State != nil {
		// JSON may escape characters differently; the value is what counts.
		var v any
		if len(a.State.Data) > 0 {
			json.Unmarshal(a.State.Data, &v)
		}
		state = fmt.Sprintf("(%d, %d) %v empty=%v", a.State.Term, a.State.Version, v, len(a.State.Data) == 0)
	}
	a.State = nil
	return []any{a, state}
}
