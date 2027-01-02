package node

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"orchestrator/replication"
)

const (
	votePath   = "/internal/vote"
	appendPath = "/internal/append"
	statusPath = "/internal/status"

	// maxBody is far above any state this design is meant for. A larger
	// message is refused and logged, never cut.
	maxBody = 64 << 20

	// maxSending bounds the requests to one replica at a time. Beyond it only
	// the newest message waits: every message replaces the older ones.
	maxSending = 4
)

// The messages on the wire. Fields that must be there are pointers, so that a
// body without them is refused instead of read as zero.

type voteRequest struct {
	Term      *uint64               `json:"term"`
	Candidate replication.ReplicaID `json:"candidate_id"`
	StateTerm *uint64               `json:"state_term"`
	Version   *uint64               `json:"version"`
}

// Responses name who answers: if an address leads to another replica, its
// answers must not count as those of the one that was asked.
type voteResponse struct {
	ReplicaID replication.ReplicaID `json:"replica_id"`
	Term      *uint64               `json:"term"`
	Granted   bool                  `json:"granted"`
}

type appendRequest struct {
	Term   *uint64               `json:"term"`
	Leader replication.ReplicaID `json:"leader_id"`
	Round  *uint64               `json:"round"`
	State  *wireState            `json:"state,omitempty"`
}

type wireState struct {
	Term    *uint64         `json:"state_term"`
	Version *uint64         `json:"version"`
	Data    json.RawMessage `json:"data"`
}

// appendResponse has null state_term and version when the follower has no
// state at all.
type appendResponse struct {
	ReplicaID replication.ReplicaID `json:"replica_id"`
	Term      *uint64               `json:"term"`
	OK        bool                  `json:"ok"`
	Round     uint64                `json:"round"`
	StateTerm *uint64               `json:"state_term"`
	Version   *uint64               `json:"version"`
}

var errIncomplete = errors.New("incomplete message")

func encodeRequest(m replication.Message) (path string, body []byte, err error) {
	var v any
	switch m := m.(type) {
	case replication.VoteRequest:
		path, v = votePath, voteRequest{Term: &m.Term, Candidate: m.Candidate, StateTerm: &m.StateTerm, Version: &m.Version}
	case replication.AppendRequest:
		w := appendRequest{Term: &m.Term, Leader: m.Leader, Round: &m.Round}
		if s := m.State; s != nil {
			w.State = &wireState{Term: &s.Term, Version: &s.Version, Data: s.Data}
			if len(s.Data) == 0 {
				w.State.Data = json.RawMessage("null")
			}
		}
		path, v = appendPath, w
	default:
		return "", nil, fmt.Errorf("%T is not a request", m)
	}
	body, err = json.Marshal(v)
	return path, body, err
}

func decodeRequest(path string, body []byte) (from replication.ReplicaID, m replication.Message, err error) {
	if path == votePath {
		var w voteRequest
		if err := json.Unmarshal(body, &w); err != nil {
			return 0, nil, err
		}
		if w.Term == nil || w.StateTerm == nil || w.Version == nil {
			return 0, nil, errIncomplete
		}
		return w.Candidate, replication.VoteRequest{Term: *w.Term, Candidate: w.Candidate, StateTerm: *w.StateTerm, Version: *w.Version}, nil
	}
	var w appendRequest
	if err := json.Unmarshal(body, &w); err != nil {
		return 0, nil, err
	}
	if w.Term == nil || w.Round == nil {
		return 0, nil, errIncomplete
	}
	req := replication.AppendRequest{Term: *w.Term, Leader: w.Leader, Round: *w.Round}
	if s := w.State; s != nil {
		if s.Term == nil || s.Version == nil || len(s.Data) == 0 {
			return 0, nil, errIncomplete
		}
		req.State = &replication.State{Term: *s.Term, Version: *s.Version}
		if string(s.Data) != "null" {
			req.State.Data = s.Data
		}
	}
	return w.Leader, req, nil
}

func encodeResponse(id replication.ReplicaID, m replication.Message) ([]byte, error) {
	switch m := m.(type) {
	case replication.VoteResponse:
		return json.Marshal(voteResponse{ReplicaID: id, Term: &m.Term, Granted: m.Granted})
	case replication.AppendResponse:
		w := appendResponse{ReplicaID: id, Term: &m.Term, OK: m.OK, Round: m.Round}
		if m.HasState {
			w.StateTerm, w.Version = &m.StateTerm, &m.Version
		}
		return json.Marshal(w)
	}
	return nil, fmt.Errorf("%T is not a response", m)
}

func decodeResponse(path string, body []byte) (from replication.ReplicaID, m replication.Message, err error) {
	if path == votePath {
		var w voteResponse
		if err := json.Unmarshal(body, &w); err != nil {
			return 0, nil, err
		}
		if w.Term == nil {
			return 0, nil, errIncomplete
		}
		return w.ReplicaID, replication.VoteResponse{Term: *w.Term, Granted: w.Granted}, nil
	}
	var w appendResponse
	if err := json.Unmarshal(body, &w); err != nil {
		return 0, nil, err
	}
	if w.Term == nil || (w.StateTerm == nil) != (w.Version == nil) {
		return 0, nil, errIncomplete
	}
	resp := replication.AppendResponse{Term: *w.Term, OK: w.OK, Round: w.Round}
	if w.Version != nil {
		resp.HasState, resp.StateTerm, resp.Version = true, *w.StateTerm, *w.Version
	}
	return w.ReplicaID, resp, nil
}

// --- Server ------------------------------------------------------------------

// Handler serves the routes under /internal/, for the other replicas. A
// request without the token is refused before anything of it is read.
func (n *Node) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+votePath, n.serveMessage)
	mux.HandleFunc("POST "+appendPath, n.serveMessage)
	mux.HandleFunc("GET "+statusPath, func(w http.ResponseWriter, _ *http.Request) {
		if n.ctx.Err() != nil {
			http.Error(w, ErrStopped.Error(), http.StatusServiceUnavailable)
			return
		}
		body, err := json.Marshal(n.Status())
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		writeJSON(w, body)
	})
	return requireToken(n.cfg.Token, mux)
}

func requireToken(token string, next http.Handler) http.Handler {
	want := sha256.Sum256([]byte("Bearer " + token))
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		got := sha256.Sum256([]byte(req.Header.Get("Authorization")))
		if subtle.ConstantTimeCompare(got[:], want[:]) != 1 {
			http.Error(w, "missing or wrong token", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, req)
	})
}

func writeJSON(w http.ResponseWriter, body []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.Write(body)
}

func (n *Node) serveMessage(w http.ResponseWriter, req *http.Request) {
	refuse := func(err error) {
		n.log.Warn("message_refused", "path", req.URL.Path, "remote", req.RemoteAddr, "error", err.Error())
		http.Error(w, err.Error(), http.StatusBadRequest)
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, req.Body, maxBody))
	if err != nil {
		refuse(err)
		return
	}
	from, msg, err := decodeRequest(req.URL.Path, body)
	if err != nil {
		refuse(err)
		return
	}
	if n.peers[from] == nil {
		refuse(fmt.Errorf("%d is not another replica of this group", from))
		return
	}
	var answer replication.Message
	err = n.step(func(now time.Duration) ([]replication.Envelope, error) {
		out, err := n.r.Receive(now, from, msg)
		if err != nil {
			return nil, err
		}
		if len(out) != 1 || out[0].To != from {
			return nil, fmt.Errorf("%T produced %d messages, expected one answer", msg, len(out))
		}
		answer = out[0].Msg
		return nil, nil
	})
	if err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	raw, err := encodeResponse(n.cfg.Replica.ID, answer)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, raw)
}

// --- Client ------------------------------------------------------------------

// peer is another replica, as this one sends to it. Its fields are protected
// by the lock of the node.
type peer struct {
	id      replication.ReplicaID
	addr    string
	sending int
	waiting replication.Message // newest message beyond maxSending
	failing bool                // the last message was lost; only for the log
}

func newClient() *http.Client {
	return &http.Client{
		// The addresses are fixed: no proxy, and no replica sends us elsewhere.
		Transport: &http.Transport{
			Proxy:               nil,
			MaxIdleConnsPerHost: maxSending,
			IdleConnTimeout:     30 * time.Second,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// send starts sending a message, without waiting. The lock must be held.
func (n *Node) send(env replication.Envelope) {
	p := n.peers[env.To]
	if p.sending == maxSending {
		p.waiting = env.Msg
		return
	}
	p.sending++
	n.wg.Add(1)
	go n.sendAll(p, env.Msg)
}

// sendAll sends a message and then whatever is waiting for the same replica.
func (n *Node) sendAll(p *peer, msg replication.Message) {
	defer n.wg.Done()
	for msg != nil {
		answer, err := n.exchange(p, msg)
		if n.ctx.Err() == nil {
			n.noteResult(p, err)
			if err == nil {
				n.step(func(now time.Duration) ([]replication.Envelope, error) {
					return n.r.Receive(now, p.id, answer)
				})
			}
		}
		n.mu.Lock()
		msg, p.waiting = p.waiting, nil
		if msg == nil || n.stopped {
			msg = nil
			p.sending--
		}
		n.mu.Unlock()
	}
}

// exchange sends one message and returns its answer. Anything but a complete
// answer of that replica in time counts as a lost message. It is not sent
// again: the next round of the replica does that.
func (n *Node) exchange(p *peer, msg replication.Message) (replication.Message, error) {
	path, body, err := encodeRequest(msg)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(n.ctx, n.cfg.RequestTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+p.addr+path, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+n.cfg.Token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := n.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("status %d: %s", resp.StatusCode, bytes.TrimSpace(raw))
	}
	from, answer, err := decodeResponse(path, raw)
	if err != nil {
		return nil, err
	}
	if from != p.id {
		return nil, fmt.Errorf("replica %d answered at the address of replica %d", from, p.id)
	}
	return answer, nil
}

// noteResult logs when a replica stops answering and when it answers again,
// not every lost message.
func (n *Node) noteResult(p *peer, err error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	switch {
	case err != nil && !p.failing:
		n.log.Warn("peer_unreachable", "peer_id", p.id, "error", err.Error())
	case err == nil && p.failing:
		n.log.Info("peer_reachable", "peer_id", p.id)
	}
	p.failing = err != nil
}
