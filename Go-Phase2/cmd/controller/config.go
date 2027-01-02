package main

import (
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"orchestrator/replication"
	"orchestrator/replication/node"
)

// Environment variables:
//
//	REPLICA_ID          which replica this is, for example 1
//	DATA_DIR            directory with its state file; must exist (/data)
//	CONTROLLER_ADDRS    every replica: 1=ctl1:8080,2=ctl2:8080,...
//	LISTEN_ADDR         where to listen (:8080)
//	REPLICA_TOKEN       secret shared by the replicas
//	REPLICA_HEARTBEAT   interval of the leader's rounds (250ms)
//	ELECTION_MIN        shortest election timeout (1s)
//	ELECTION_MAX        longest election timeout (2s)
//	QUORUM_TIMEOUT      a leader with no confirmed round for this long steps down (2s)
//	REQUEST_TIMEOUT     a message between replicas not answered by then is lost (500ms)
//
// init only needs the first two.

// replicaCount is fixed: a replica that believed in a smaller group could
// reach a majority of its own.
const replicaCount = 5

type config struct {
	node    node.Config
	dataDir string
	listen  string
}

func identity(env func(string) string) (id replication.ReplicaID, dir string, err error) {
	n, err := strconv.Atoi(env("REPLICA_ID"))
	if err != nil || n < 1 {
		return 0, "", fmt.Errorf("REPLICA_ID must be a positive integer, not %q", env("REPLICA_ID"))
	}
	return replication.ReplicaID(n), or(env("DATA_DIR"), "/data"), nil
}

func loadConfig(env func(string) string) (config, error) {
	id, dir, err := identity(env)
	if err != nil {
		return config{}, err
	}
	members, addrs, err := parseAddrs(env("CONTROLLER_ADDRS"))
	if err != nil {
		return config{}, fmt.Errorf("CONTROLLER_ADDRS: %w", err)
	}
	if addrs[id] == "" {
		return config{}, fmt.Errorf("CONTROLLER_ADDRS does not have replica %d", id)
	}
	token := env("REPLICA_TOKEN")
	if token == "" {
		return config{}, errors.New("REPLICA_TOKEN is required")
	}
	rc := replication.DefaultConfig(id, members)
	timeout := node.DefaultRequestTimeout
	for name, d := range map[string]*time.Duration{
		"REPLICA_HEARTBEAT": &rc.HeartbeatInterval,
		"ELECTION_MIN":      &rc.ElectionMin,
		"ELECTION_MAX":      &rc.ElectionMax,
		"QUORUM_TIMEOUT":    &rc.QuorumTimeout,
		"REQUEST_TIMEOUT":   &timeout,
	} {
		if v := env(name); v != "" {
			if *d, err = time.ParseDuration(v); err != nil || *d <= 0 {
				return config{}, fmt.Errorf("%s must be a positive duration, not %q", name, v)
			}
		}
	}
	if rc.ElectionMin <= rc.HeartbeatInterval || rc.ElectionMax <= rc.ElectionMin || rc.QuorumTimeout <= rc.HeartbeatInterval {
		return config{}, errors.New("timings must satisfy REPLICA_HEARTBEAT < ELECTION_MIN < ELECTION_MAX and REPLICA_HEARTBEAT < QUORUM_TIMEOUT")
	}
	return config{
		node: node.Config{
			Replica:        rc,
			Addrs:          addrs,
			Token:          token,
			TickInterval:   node.DefaultTickInterval,
			RequestTimeout: timeout,
		},
		dataDir: dir,
		listen:  or(env("LISTEN_ADDR"), ":8080"),
	}, nil
}

func parseAddrs(s string) ([]replication.ReplicaID, map[replication.ReplicaID]string, error) {
	var members []replication.ReplicaID
	addrs := map[replication.ReplicaID]string{}
	used := map[string]bool{}
	for _, entry := range strings.Split(s, ",") {
		key, addr, _ := strings.Cut(strings.TrimSpace(entry), "=")
		n, err := strconv.Atoi(key)
		if err != nil || n < 1 {
			return nil, nil, fmt.Errorf("%q is not <id>=<host>:<port>", entry)
		}
		if host, port, err := net.SplitHostPort(addr); err != nil || host == "" || port == "" {
			return nil, nil, fmt.Errorf("%q is not <id>=<host>:<port>", entry)
		}
		id := replication.ReplicaID(n)
		if addrs[id] != "" || used[addr] {
			return nil, nil, fmt.Errorf("%q repeats an ID or an address", entry)
		}
		members, addrs[id], used[addr] = append(members, id), addr, true
	}
	if len(members) != replicaCount {
		return nil, nil, fmt.Errorf("expected %d replicas, got %d", replicaCount, len(members))
	}
	return members, addrs, nil
}

func or(v, fallback string) string {
	if v == "" {
		return fallback
	}
	return v
}
