//go:build unix

package filestore

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"orchestrator/replication"
)

const writerEnv = "FILESTORE_TEST_WRITER_DIR"

// The test binary doubles as the process that saves until it is killed.
func TestMain(m *testing.M) {
	if dir := os.Getenv(writerEnv); dir != "" {
		saveForever(dir)
	}
	os.Exit(m.Run())
}

func saveForever(dir string) {
	s, err := Open(dir, 1)
	if err != nil {
		panic(err)
	}
	p, _, err := s.Load()
	if err != nil {
		panic(err)
	}
	pad := strings.Repeat("x", 20000)
	for v := p.Term + 1; ; v++ {
		data := fmt.Sprintf(`{"v":%d,"pad":"%s"}`, v, pad)
		if err := s.Save(replication.Persistent{Term: v, State: &replication.State{Term: v, Version: v, Data: []byte(data)}}); err != nil {
			panic(err)
		}
		fmt.Println(v)
	}
}

func open(t *testing.T, dir string, id replication.ReplicaID) *Store {
	t.Helper()
	s, err := Open(dir, id)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func TestRoundTrip(t *testing.T) {
	for name, p := range map[string]replication.Persistent{
		"lost disk":    {Term: 4, VotedFor: 2},
		"initialized":  {State: &replication.State{}},
		"no vote":      {Term: 7, State: &replication.State{Term: 6, Version: 3, Data: []byte(`{"a":[1,2]}`)}},
		"large values": {Term: 1<<64 - 1, VotedFor: 5, State: &replication.State{Term: 1<<64 - 1, Version: 1<<63 + 1, Data: []byte(`"x"`)}},
	} {
		t.Run(name, func(t *testing.T) {
			s := open(t, t.TempDir(), 3)
			if _, found, err := s.Load(); found || err != nil {
				t.Fatalf("new directory: found %v, error %v", found, err)
			}
			if err := s.Save(p); err != nil {
				t.Fatal(err)
			}
			got, found, err := s.Load()
			if err != nil || !found {
				t.Fatalf("found %v, error %v", found, err)
			}
			if !reflect.DeepEqual(got, p) {
				t.Fatalf("got %+v, want %+v", got, p)
			}
		})
	}
}

// A damaged file must never look like a replica without one: it would start
// without its vote.
func TestDamagedFileIsAnError(t *testing.T) {
	for _, content := range []string{
		"", "{", "null", "{}", "[]",
		`{"replica_id":1,"term":3}`,
		`{"replica_id":1,"state":null}`,
		`{"replica_id":1,"term":3,"voted_for":null,"state":{}}`,
		`{"replica_id":1,"term":3,"voted_for":null,"state":null} {`,
	} {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, stateFile), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		s := open(t, dir, 1)
		if _, found, err := s.Load(); err == nil {
			t.Errorf("%q: found %v without an error", content, found)
		}
		if err := replication.Initialize(s); err == nil {
			t.Errorf("%q: initialized over a damaged file", content)
		}
	}
}

func TestInitializeRefusesExistingFile(t *testing.T) {
	s := open(t, t.TempDir(), 1)
	if err := replication.Initialize(s); err != nil {
		t.Fatal(err)
	}
	if err := replication.Initialize(s); !errors.Is(err, replication.ErrAlreadyInitialized) {
		t.Fatalf("got %v", err)
	}
}

func TestDirectoryOfAnotherReplica(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir, 1)
	if err := replication.Initialize(s); err != nil {
		t.Fatal(err)
	}
	s.Close()
	if _, _, err := open(t, dir, 2).Load(); !errors.Is(err, ErrWrongReplica) {
		t.Fatalf("got %v", err)
	}
}

func TestDirectoryIsLocked(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir, 1)
	if _, err := Open(dir, 1); err == nil {
		t.Fatal("opened twice")
	}
	s.Close()
	open(t, dir, 1)
}

func TestMissingDirectoryIsAnError(t *testing.T) {
	if _, err := Open(filepath.Join(t.TempDir(), "missing"), 1); err == nil {
		t.Fatal("opened a directory that does not exist")
	}
}

func TestSaveFailureIsReported(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir, 1)
	if err := s.Save(replication.Persistent{State: &replication.State{Data: []byte("{not json")}}); err == nil {
		t.Error("saved data that is not JSON")
	}
	if err := os.Mkdir(filepath.Join(dir, tempFile), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := s.Save(replication.Persistent{Term: 1}); err == nil {
		t.Error("a write that failed was reported as saved")
	}
}

// A process killed at any moment leaves a whole record, at least as new as
// the last one it reported as saved. This covers a crash of the process, not
// a power cut: the kernel keeps what was written.
func TestKilledWhileSaving(t *testing.T) {
	dir := t.TempDir()
	newest := uint64(0)
	for round := range 25 {
		cmd := exec.Command(os.Args[0])
		cmd.Env = append(os.Environ(), writerEnv+"="+dir)
		out, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		time.AfterFunc(time.Duration(20+3*round)*time.Millisecond, func() { cmd.Process.Kill() })
		saved := uint64(0)
		for sc := bufio.NewScanner(out); sc.Scan(); {
			if v, err := strconv.ParseUint(sc.Text(), 10, 64); err == nil {
				saved = v
			}
		}
		cmd.Wait()
		s, err := Open(dir, 1)
		if err != nil {
			t.Fatal(err)
		}
		p, found, err := s.Load()
		s.Close()
		if err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
		if saved > 0 && (!found || p.Term < saved) {
			t.Fatalf("round %d: found term %d, but %d was reported as saved", round, p.Term, saved)
		}
		if found && !strings.Contains(string(p.State.Data), fmt.Sprintf(`"v":%d,`, p.Term)) {
			t.Fatalf("round %d: mixed record", round)
		}
		newest = max(newest, saved)
	}
	if newest < 25 {
		t.Fatalf("only %d saves: the kills did not interrupt anything", newest)
	}
}
