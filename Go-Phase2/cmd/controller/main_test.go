//go:build unix

package main

import (
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"orchestrator/replication/node"
)

// The test binary runs the controller itself when this variable is set, so
// every replica of these tests is a process of its own.
const asController = "CONTROLLER_TEST_RUN_MAIN"

func TestMain(m *testing.M) {
	if os.Getenv(asController) != "" {
		main()
		os.Exit(0)
	}
	os.Exit(m.Run())
}

type group struct {
	t     *testing.T
	dir   string
	addrs []string // addrs[id-1]
	procs map[int]*process
}

type process struct {
	*exec.Cmd
	exited chan struct{}
}

func newGroup(t *testing.T) *group {
	g := &group{t: t, dir: t.TempDir(), procs: map[int]*process{}}
	for id := 1; id <= 5; id++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer l.Close() // only reserves distinct free ports
		g.addrs = append(g.addrs, l.Addr().String())
		if err := os.Mkdir(g.data(id), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		for id := range g.procs {
			g.kill(id)
		}
		if t.Failed() {
			for id := 1; id <= 5; id++ {
				raw, _ := os.ReadFile(g.log(id))
				t.Logf("replica %d:\n%s", id, raw)
			}
		}
	})
	return g
}

func (g *group) data(id int) string { return filepath.Join(g.dir, fmt.Sprint(id)) }
func (g *group) log(id int) string  { return g.data(id) + ".log" }

func (g *group) command(id int, args ...string) *exec.Cmd {
	var members []string
	for i, addr := range g.addrs {
		members = append(members, fmt.Sprintf("%d=%s", i+1, addr))
	}
	cmd := exec.Command(os.Args[0], args...)
	cmd.Env = append(os.Environ(), asController+"=1",
		fmt.Sprintf("REPLICA_ID=%d", id),
		"DATA_DIR="+g.data(id),
		"CONTROLLER_ADDRS="+strings.Join(members, ","),
		"LISTEN_ADDR="+g.addrs[id-1],
		"REPLICA_TOKEN=secret")
	return cmd
}

func (g *group) init(id int) (string, error) {
	out, err := g.command(id, "init").CombinedOutput()
	return string(out), err
}

func (g *group) run(id int) {
	g.t.Helper()
	log, err := os.OpenFile(g.log(id), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		g.t.Fatal(err)
	}
	defer log.Close()
	p := &process{Cmd: g.command(id, "run"), exited: make(chan struct{})}
	p.Stdout, p.Stderr = log, log
	if err := p.Start(); err != nil {
		g.t.Fatal(err)
	}
	go func() { p.Wait(); close(p.exited) }()
	g.procs[id] = p
}

func (g *group) kill(id int) {
	p := g.procs[id]
	p.Process.Kill() // SIGKILL: it cannot save or say anything
	<-p.exited
	delete(g.procs, id)
}

func (g *group) status(id int) (s node.Status, ok bool) {
	req, _ := http.NewRequest(http.MethodGet, "http://"+g.addrs[id-1]+"/internal/status", nil)
	req.Header.Set("Authorization", "Bearer secret")
	resp, err := (&http.Client{Timeout: 300 * time.Millisecond}).Do(req)
	if err != nil {
		return s, false
	}
	defer resp.Body.Close()
	return s, resp.StatusCode == 200 && json.NewDecoder(resp.Body).Decode(&s) == nil
}

func (g *group) eventually(what string, cond func() bool) {
	g.t.Helper()
	for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(25 * time.Millisecond) {
		if cond() {
			return
		}
	}
	g.t.Fatalf("timed out waiting for %s", what)
}

// settled waits until the given replicas follow one ready leader with the
// same state, and returns the status of that leader.
func (g *group) settled(ids ...int) node.Status {
	g.t.Helper()
	var leader node.Status
	g.eventually(fmt.Sprintf("replicas %v to agree on a leader", ids), func() bool {
		var all []node.Status
		leaders := 0
		for _, id := range ids {
			s, ok := g.status(id)
			if !ok {
				return false
			}
			if s.Role == "leader" && s.Ready {
				leader, leaders = s, leaders+1
			}
			all = append(all, s)
		}
		for _, s := range all {
			if leaders != 1 || s.Term != leader.Term || s.Leader != leader.ReplicaID ||
				s.StateTerm != leader.StateTerm || s.Version != leader.Version {
				return false
			}
		}
		return true
	})
	return leader
}

func without(gone ...int) (ids []int) {
next:
	for id := 1; id <= 5; id++ {
		for _, g := range gone {
			if id == g {
				continue next
			}
		}
		ids = append(ids, id)
	}
	return ids
}

func TestFiveProcessesReplaceTheirLeader(t *testing.T) {
	g := newGroup(t)
	for id := 1; id <= 5; id++ {
		if out, err := g.init(id); err != nil {
			t.Fatalf("init: %v: %s", err, out)
		}
	}
	for id := 1; id <= 5; id++ {
		g.run(id)
	}
	first := g.settled(without()...)
	a := int(first.ReplicaID)

	g.kill(a)
	killed := time.Now()
	second := g.settled(without(a)...)
	t.Logf("leader %d of term %d replaced by %d of term %d in %v", a, first.Term, second.ReplicaID, second.Term, time.Since(killed).Round(time.Millisecond))
	if second.Term <= first.Term || second.Version <= first.Version {
		t.Fatalf("after %+v came %+v", first, second)
	}

	b := int(second.ReplicaID)
	g.kill(b)
	third := g.settled(without(a, b)...)
	if third.Term <= second.Term {
		t.Fatalf("after %+v came %+v", second, third)
	}

	// With two replicas left nobody may lead.
	c := int(third.ReplicaID)
	g.kill(c)
	rest := without(a, b, c)
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(25 * time.Millisecond) {
		for _, id := range rest {
			if s, ok := g.status(id); !ok || s.Role == "leader" {
				t.Fatalf("two replicas alone: %+v, answered %v", s, ok)
			}
		}
	}

	g.run(a)
	g.run(b)
	g.run(c)
	last := g.settled(without()...)
	if last.Term <= third.Term || last.Version <= third.Version {
		t.Fatalf("after %+v came %+v", third, last)
	}

	// init must not touch a replica that already has a state.
	g.kill(a)
	before, err := os.ReadFile(filepath.Join(g.data(a), "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	out, err := g.init(a)
	after, readErr := os.ReadFile(filepath.Join(g.data(a), "state.json"))
	if err == nil || !strings.Contains(out, "already") || readErr != nil || string(before) != string(after) {
		t.Fatalf("second init: error %v, output %s", err, out)
	}
}

// A leader that is frozen and comes back finds another one and follows it.
func TestFrozenLeaderComesBackAsFollower(t *testing.T) {
	g := newGroup(t)
	for id := 1; id <= 5; id++ {
		if out, err := g.init(id); err != nil {
			t.Fatalf("init: %v: %s", err, out)
		}
		g.run(id)
	}
	first := g.settled(without()...)
	id := int(first.ReplicaID)
	g.procs[id].Process.Signal(syscall.SIGSTOP)
	second := g.settled(without(id)...)
	g.procs[id].Process.Signal(syscall.SIGCONT)
	last := g.settled(without()...)
	if second.Term <= first.Term || last.Term != second.Term || last.ReplicaID != second.ReplicaID {
		t.Fatalf("leaders: %+v, then %+v, then %+v", first, second, last)
	}
}

// A replica that cannot save exits with an error, and the others go on
// without it.
func TestProcessExitsWhenItsDiskFails(t *testing.T) {
	g := newGroup(t)
	for id := 1; id <= 5; id++ {
		if out, err := g.init(id); err != nil {
			t.Fatalf("init: %v: %s", err, out)
		}
		g.run(id)
	}
	leader := int(g.settled(without()...).ReplicaID)
	broken := leader%5 + 1
	if err := os.Rename(g.data(broken), g.data(broken)+".gone"); err != nil {
		t.Fatal(err)
	}
	p := g.procs[broken]
	g.kill(leader) // the next term has to be saved
	select {
	case <-p.exited:
	case <-time.After(10 * time.Second):
		t.Fatal("still running without its disk")
	}
	if code := p.ProcessState.ExitCode(); code != 1 {
		t.Fatalf("exit code %d", code)
	}
	g.settled(without(leader, broken)...)
}

func TestOrderlyStop(t *testing.T) {
	g := newGroup(t)
	if out, err := g.init(1); err != nil {
		t.Fatalf("init: %v: %s", err, out)
	}
	g.run(1)
	g.eventually("the replica to answer", func() bool { _, ok := g.status(1); return ok })

	// The directory belongs to the running process.
	if out, err := g.command(1, "run").CombinedOutput(); err == nil {
		t.Fatalf("two processes on one directory: %s", out)
	}
	p := g.procs[1]
	p.Process.Signal(syscall.SIGTERM)
	select {
	case <-p.exited:
	case <-time.After(5 * time.Second):
		t.Fatal("SIGTERM ignored")
	}
	if code := p.ProcessState.ExitCode(); code != 0 {
		t.Fatalf("exit code %d", code)
	}
}

func TestConfigIsChecked(t *testing.T) {
	good := map[string]string{
		"REPLICA_ID":       "2",
		"CONTROLLER_ADDRS": "1=a:1,2=b:1,3=c:1,4=d:1,5=e:1",
		"REPLICA_TOKEN":    "secret",
		"ELECTION_MAX":     "3s",
	}
	load := func(key, value string) (config, error) {
		return loadConfig(func(k string) string {
			if k == key {
				return value
			}
			return good[k]
		})
	}
	cfg, err := load("", "")
	if err != nil || cfg.node.Replica.ID != 2 || cfg.node.Addrs[5] != "e:1" || cfg.node.Replica.ElectionMax != 3*time.Second ||
		cfg.dataDir != "/data" || cfg.listen != ":8080" {
		t.Fatalf("%+v, error %v", cfg, err)
	}
	for _, bad := range [][2]string{
		{"REPLICA_ID", ""},
		{"REPLICA_ID", "0"},
		{"REPLICA_ID", "6"},
		{"REPLICA_TOKEN", ""},
		{"CONTROLLER_ADDRS", ""},
		{"CONTROLLER_ADDRS", "1=a:1,2=b:1,3=c:1"},
		{"CONTROLLER_ADDRS", "1=a:1,2=b:1,3=c:1,4=d:1,4=e:1"},
		{"CONTROLLER_ADDRS", "1=a:1,2=b:1,3=c:1,4=d:1,5=a:1"},
		{"CONTROLLER_ADDRS", "1=a:1,2=b:1,3=c:1,4=d:1,5=e"},
		{"ELECTION_MAX", "1s"},
		{"ELECTION_MIN", "100ms"},
		{"QUORUM_TIMEOUT", "-2s"},
		{"REPLICA_HEARTBEAT", "fast"},
	} {
		if _, err := load(bad[0], bad[1]); err == nil {
			t.Errorf("%s=%q was accepted", bad[0], bad[1])
		}
	}
}
