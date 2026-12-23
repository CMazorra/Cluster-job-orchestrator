package sim

import (
	"encoding/json"
	"fmt"
	"time"

	"orchestrator/replication"
)

// appState is the replicated data in the simulation: the list of applied
// client operations and, per client, its session record. Real deployments
// replicate the orchestrator domain instead; the session rules are the same.
type appState struct {
	Ops     []string                 `json:"ops"`
	Clients map[string]*clientRecord `json:"clients,omitempty"`
	// Orch is only used in runs with agents. It is shared, never modified in
	// place: a change clones it first.
	Orch *orchState `json:"orch,omitempty"`
}

// clientRecord is the session state of one client: the current session, and
// the last (session, seq) applied, of whatever session, with its response.
type clientRecord struct {
	Session     uint64 `json:"session"`
	LastSession uint64 `json:"last_session"`
	LastSeq     uint64 `json:"last_seq"`
	LastResp    string `json:"last_resp"`
}

func encodeApp(a *appState) []byte {
	b, err := json.Marshal(a)
	if err != nil {
		panic(err)
	}
	return b
}

type requestKind int

const (
	reqOpen requestKind = iota
	reqWrite
	reqRead
)

type clientRequest struct {
	Client  int
	Nonce   uint64
	Kind    requestKind
	Session uint64
	Seq     uint64
	Op      string
}

type status int

const (
	stOK status = iota
	stNotLeader
	stUnavailable // 503: outcome unknown, retry
	stSuperseded  // 409: session superseded, never applied
)

type clientResponse struct {
	Nonce   uint64
	Status  status
	Hint    replication.ReplicaID
	Session uint64
	Resp    string
	Ops     []string // read result
	Term    uint64   // read result: pair of the state answered
	Version uint64
}

type pending struct {
	req      clientRequest
	barrier  replication.Barrier
	deadline time.Duration
	received time.Duration
	resp     clientResponse
}

// server is the client-facing side of one replica: what the HTTP handlers
// will do, including the session rules.
type server struct {
	s       *Sim
	r       *replication.Replica
	waiting []*pending
	ctl     *control
}

func newServer(s *Sim, r *replication.Replica) *server {
	sv := &server{s: s, r: r}
	sv.ctl = newControl(sv)
	return sv
}

func (sv *server) respond(req clientRequest, resp clientResponse) {
	resp.Nonce = req.Nonce
	sv.s.sendClient(&event{kind: evClientResp, client: req.Client, resp: resp})
}

func (sv *server) handle(req clientRequest) {
	r := sv.r
	if r.Role() != replication.Leader {
		sv.respond(req, clientResponse{Status: stNotLeader, Hint: r.LeaderHint()})
		return
	}
	if !r.Ready() {
		sv.respond(req, clientResponse{Status: stUnavailable})
		return
	}
	now := sv.s.now
	key := fmt.Sprint(req.Client)
	switch req.Kind {
	case reqRead:
		b, err := r.ConfirmLeadership()
		if err != nil {
			sv.respond(req, clientResponse{Status: stUnavailable})
			return
		}
		sv.wait(req, b, now, clientResponse{Status: stOK})

	case reqOpen:
		var session uint64
		version, out, err := r.Propose(now, func(data []byte) ([]byte, bool) {
			a := sv.s.check.decode(data)
			next := cloneApp(a)
			rec := next.record(key)
			rec.Session++
			session = rec.Session
			return encodeApp(next), true
		})
		sv.afterPropose(req, version, out, err, clientResponse{Status: stOK, Session: session})

	case reqWrite:
		outcome := ""
		version, out, err := r.Propose(now, func(data []byte) ([]byte, bool) {
			a := sv.s.check.decode(data)
			rec := a.Clients[key]
			switch {
			case rec != nil && req.Session == rec.LastSession && req.Seq == rec.LastSeq:
				outcome = "duplicate"
				return nil, false
			case rec == nil || req.Session != rec.Session ||
				(rec.LastSession == req.Session && req.Seq <= rec.LastSeq):
				outcome = "superseded"
				return nil, false
			}
			outcome = "applied"
			next := cloneApp(a)
			next.Ops = append(next.Ops, req.Op)
			if sv.s.opt.Agents > 0 {
				applyScale(next, req.Op, sv.s.opt.InitialDesired)
			}
			nr := next.record(key)
			nr.LastSession, nr.LastSeq, nr.LastResp = req.Session, req.Seq, "ok:"+req.Op
			return encodeApp(next), true
		})
		if err == nil && outcome == "superseded" {
			// Never applied and never will be: no need to wait.
			sv.s.stats.Superseded++
			sv.respond(req, clientResponse{Status: stSuperseded})
			return
		}
		// For a duplicate, version is the latest one: the saved response is
		// returned only once the state holding it is accepted.
		sv.afterPropose(req, version, out, err, clientResponse{Status: stOK, Resp: "ok:" + req.Op})
	}
}

func (sv *server) afterPropose(req clientRequest, version uint64, out []replication.Envelope, err error, resp clientResponse) {
	if err != nil {
		sv.respond(req, clientResponse{Status: stUnavailable})
		return
	}
	sv.s.sendAll(sv.r.ID(), out)
	b, err := sv.r.WaitAccepted(version)
	if err != nil {
		sv.respond(req, clientResponse{Status: stUnavailable})
		return
	}
	sv.wait(req, b, sv.s.now, resp)
}

func (sv *server) wait(req clientRequest, b replication.Barrier, now time.Duration, resp clientResponse) {
	sv.waiting = append(sv.waiting, &pending{req: req, barrier: b, deadline: now + sv.s.opt.ServerTimeout, received: now, resp: resp})
}

func (sv *server) tick() {
	kept := sv.waiting[:0]
	for _, p := range sv.waiting {
		done, err := sv.r.Check(p.barrier)
		switch {
		case err != nil || (!done && sv.s.now > p.deadline):
			sv.s.stats.Unavailable++
			sv.respond(p.req, clientResponse{Status: stUnavailable})
		case done:
			resp := p.resp
			if p.req.Kind == reqRead {
				snap := p.barrier.Snapshot
				resp.Ops = sv.s.check.decode(snap.Data).Ops
				resp.Term, resp.Version = snap.Term, snap.Version
				sv.s.check.onReadConfirmed(p.barrier.Term, p.received)
			}
			sv.respond(p.req, resp)
		default:
			kept = append(kept, p)
		}
	}
	sv.waiting = kept
	if sv.s.opt.Agents > 0 {
		sv.ctl.tick()
	}
}

func cloneApp(a *appState) *appState {
	n := &appState{Ops: append([]string(nil), a.Ops...), Clients: map[string]*clientRecord{}, Orch: a.Orch}
	for k, v := range a.Clients {
		c := *v
		n.Clients[k] = &c
	}
	return n
}

func (a *appState) record(key string) *clientRecord {
	if a.Clients == nil {
		a.Clients = map[string]*clientRecord{}
	}
	rec := a.Clients[key]
	if rec == nil {
		rec = &clientRecord{}
		a.Clients[key] = rec
	}
	return rec
}

// client is a CLI that sends one request at a time, repeats it unchanged
// when unanswered, follows the leader hint, and opens a new session when its
// current one is superseded.
type client struct {
	s       *Sim
	id      int
	session uint64
	seq     uint64
	nextOp  int

	cur       *clientRequest
	target    replication.ReplicaID
	sentAt    time.Duration
	resendAt  time.Duration // 0: none scheduled
	firstSent time.Duration
	waitUntil time.Duration
	pendingOp string // write waiting to be acknowledged
	nonce     uint64
}

func newClient(s *Sim, id int) *client {
	return &client{s: s, id: id, target: replication.ReplicaID(1 + id%replicaCount)}
}

func (c *client) tick() {
	now := c.s.now
	if c.cur == nil {
		if now < c.waitUntil {
			return
		}
		c.issue()
		return
	}
	if (c.resendAt != 0 && now >= c.resendAt) || now-c.sentAt >= c.s.opt.ClientRetry {
		if c.resendAt == 0 {
			c.nextTarget()
		}
		c.send()
	}
}

func (c *client) issue() {
	c.nonce++
	req := clientRequest{Client: c.id, Nonce: c.nonce}
	switch {
	case c.session == 0:
		req.Kind = reqOpen
	case c.pendingOp != "":
		c.seq++
		req.Kind, req.Session, req.Seq, req.Op = reqWrite, c.session, c.seq, c.pendingOp
	case c.s.rng.IntN(10) < 7:
		c.nextOp++
		c.pendingOp = fmt.Sprintf("c%d-%d", c.id, c.nextOp)
		if c.s.opt.Agents > 0 && !c.s.inQuiet() && c.s.rng.IntN(10) < 2 {
			c.pendingOp += fmt.Sprintf("%s%d", scaleMarker, c.s.rng.IntN(c.s.opt.MaxDesired+1))
		}
		c.seq++
		req.Kind, req.Session, req.Seq, req.Op = reqWrite, c.session, c.seq, c.pendingOp
	default:
		req.Kind = reqRead
	}
	c.cur = &req
	c.firstSent = c.s.now
	c.send()
}

func (c *client) send() {
	c.sentAt = c.s.now
	c.resendAt = 0
	c.s.sendClient(&event{kind: evClientReq, to: c.target, req: *c.cur})
}

func (c *client) nextTarget() {
	c.target = c.target%replicaCount + 1
}

func (c *client) onResponse(resp clientResponse) {
	if c.cur == nil || resp.Nonce != c.cur.Nonce {
		return // answer to an older request or a duplicate
	}
	now := c.s.now
	switch resp.Status {
	case stNotLeader:
		if resp.Hint != 0 {
			c.target = resp.Hint
		} else {
			c.nextTarget()
		}
		c.resendAt = now + 50*time.Millisecond
	case stUnavailable:
		c.nextTarget()
		c.resendAt = now + 100*time.Millisecond
	case stSuperseded:
		c.session, c.seq = 0, 0
		c.done()
	case stOK:
		switch c.cur.Kind {
		case reqOpen:
			c.session, c.seq = resp.Session, 0
			c.s.stats.SessionsOpened++
		case reqWrite:
			c.s.check.onAck(c.id, c.cur.Op)
			c.s.stats.Acked++
			c.pendingOp = ""
		case reqRead:
			c.s.check.onRead(c.id, c.firstSent, resp)
			c.s.stats.Reads++
		}
		c.s.check.onClientProgress(c.id)
		c.done()
	}
}

func (c *client) done() {
	c.cur = nil
	c.waitUntil = c.s.now + time.Duration(20+c.s.rng.IntN(200))*time.Millisecond
}
