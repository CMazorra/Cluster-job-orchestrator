// Package filestore keeps the persistent record of a replica in one JSON
// file, replaced atomically on every save.
package filestore

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"orchestrator/replication"
)

const (
	stateFile = "state.json"
	tempFile  = "state.json.tmp"
	lockFile  = "lock"
)

// ErrWrongReplica is returned for a directory that belongs to another replica.
var ErrWrongReplica = errors.New("the data directory belongs to another replica")

// record is the file. ReplicaID ties the directory to one replica: starting a
// replica with the vote and state of another would let one vote count twice.
type record struct {
	ReplicaID replication.ReplicaID  `json:"replica_id"`
	Term      *uint64                `json:"term"`
	VotedFor  *replication.ReplicaID `json:"voted_for"`
	// State is the JSON null when the replica has no state (a lost disk), and
	// an object, with null data, when it was just initialized.
	State json.RawMessage `json:"state"`
}

type stateRecord struct {
	Term    *uint64         `json:"state_term"`
	Version *uint64         `json:"version"`
	Data    json.RawMessage `json:"data"`
}

// Store implements replication.Storage on a directory. The data of a state
// must be JSON, so that the file can be read by people.
type Store struct {
	dir  string
	id   replication.ReplicaID
	lock *os.File
}

// Open takes the directory of a replica, which must exist, and locks it: a
// second process on the same directory would vote twice in one term.
func Open(dir string, id replication.ReplicaID) (*Store, error) {
	lock, err := lockDir(filepath.Join(dir, lockFile))
	if err != nil {
		return nil, fmt.Errorf("data directory %s: %w", dir, err)
	}
	return &Store{dir: dir, id: id, lock: lock}, nil
}

// Close releases the directory.
func (s *Store) Close() error { return s.lock.Close() }

// Load reads the record. Only a missing file means that there is none; a file
// that cannot be read or understood is an error, never an empty replica.
func (s *Store) Load() (replication.Persistent, bool, error) {
	none := replication.Persistent{}
	path := filepath.Join(s.dir, stateFile)
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return none, false, nil
	}
	if err != nil {
		return none, false, err
	}
	var rec record
	if err := json.Unmarshal(raw, &rec); err != nil {
		return none, false, fmt.Errorf("damaged state file %s: %w", path, err)
	}
	if rec.Term == nil || len(rec.State) == 0 {
		return none, false, fmt.Errorf("damaged state file %s: missing term or state", path)
	}
	if rec.ReplicaID != s.id {
		return none, false, fmt.Errorf("%w: %s is from replica %d, not %d", ErrWrongReplica, path, rec.ReplicaID, s.id)
	}
	p := replication.Persistent{Term: *rec.Term}
	if rec.VotedFor != nil {
		p.VotedFor = *rec.VotedFor
	}
	if string(rec.State) != "null" {
		var st stateRecord
		if err := json.Unmarshal(rec.State, &st); err != nil {
			return none, false, fmt.Errorf("damaged state file %s: %w", path, err)
		}
		if st.Term == nil || st.Version == nil {
			return none, false, fmt.Errorf("damaged state file %s: missing state_term or version", path)
		}
		p.State = &replication.State{Term: *st.Term, Version: *st.Version}
		if string(st.Data) != "null" {
			p.State.Data = st.Data
		}
	}
	return p, true, nil
}

// Save replaces the record. When it returns nil the new record is on disk:
// the file is synced before the rename, so the name never points to a partial
// file, and the directory after it, so the rename itself is not lost.
func (s *Store) Save(p replication.Persistent) error {
	rec := record{ReplicaID: s.id, Term: &p.Term, State: json.RawMessage("null")}
	if p.VotedFor != 0 {
		rec.VotedFor = &p.VotedFor
	}
	if p.State != nil {
		st := stateRecord{Term: &p.State.Term, Version: &p.State.Version, Data: p.State.Data}
		if len(st.Data) == 0 {
			st.Data = json.RawMessage("null")
		}
		raw, err := json.Marshal(st)
		if err != nil {
			return fmt.Errorf("state data is not JSON: %w", err)
		}
		rec.State = raw
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	temp := filepath.Join(s.dir, tempFile)
	if err := writeSynced(temp, raw); err != nil {
		return err
	}
	if err := os.Rename(temp, filepath.Join(s.dir, stateFile)); err != nil {
		return err
	}
	return syncDir(s.dir)
}

func writeSynced(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}
