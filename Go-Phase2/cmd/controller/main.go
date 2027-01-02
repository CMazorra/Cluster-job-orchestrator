// Command controller runs one replica of the controller.
//
//	controller init   creates the state file of a new replica, once
//	controller run    runs the replica until SIGTERM or SIGINT
//
// Everything is configured with environment variables; see config.go.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"orchestrator/replication"
	"orchestrator/replication/filestore"
	"orchestrator/replication/node"
)

func main() {
	command := ""
	if len(os.Args) == 2 {
		command = os.Args[1]
	}
	var err error
	switch command {
	case "init":
		err = initialize(os.Getenv)
	case "run":
		err = run(os.Getenv)
	default:
		fmt.Fprintln(os.Stderr, "usage: controller init | run")
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "controller:", err)
		os.Exit(1)
	}
}

func initialize(env func(string) string) error {
	id, dir, err := identity(env)
	if err != nil {
		return err
	}
	store, err := filestore.Open(dir, id)
	if err != nil {
		return err
	}
	defer store.Close()
	err = replication.Initialize(store)
	if errors.Is(err, replication.ErrAlreadyInitialized) {
		return fmt.Errorf("%w: %s already has a state file, and replacing it would lose its vote and its state. "+
			"init is only for the first deployment, before the first run", err, dir)
	}
	if err != nil {
		return err
	}
	fmt.Printf("replica %d initialized in %s\n", id, dir)
	return nil
}

func run(env func(string) string) error {
	cfg, err := loadConfig(env)
	if err != nil {
		return err
	}
	log := newLogger(cfg.node.Replica.ID)
	cfg.node.Logger = log
	store, err := filestore.Open(cfg.dataDir, cfg.node.Replica.ID)
	if err != nil {
		return err
	}
	defer store.Close()
	listener, err := net.Listen("tcp", cfg.listen)
	if err != nil {
		return err
	}
	defer listener.Close()
	n, err := node.Start(cfg.node, store)
	if err != nil {
		return err
	}
	defer n.Close()

	server := &http.Server{
		Handler:           n.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       time.Minute,
		ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelWarn),
	}
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	log.Info("listening", "addr", listener.Addr().String())

	stop, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer cancel()
	select {
	case <-stop.Done():
		log.Info("stopping")
		grace, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		server.Shutdown(grace)
		return nil
	case <-n.Done():
		// Its memory may be ahead of its disk: leave at once. As a stopped
		// replica it is a fault the others tolerate.
		server.Close()
		return fmt.Errorf("replica failed: %w", n.Err())
	case err := <-served:
		return err
	}
}

// newLogger writes one JSON object per line. uptime_ms comes from the
// monotonic clock, for measuring; ts is only for people.
func newLogger(id replication.ReplicaID) *slog.Logger {
	start := time.Now()
	h := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			if len(groups) == 0 {
				switch a.Key {
				case slog.TimeKey:
					a.Key = "ts"
				case slog.MessageKey:
					a.Key = "event"
				}
			}
			return a
		},
	})
	return slog.New(uptimeHandler{h, start}).With("node_id", fmt.Sprintf("ctl%d", id))
}

type uptimeHandler struct {
	slog.Handler
	start time.Time
}

func (h uptimeHandler) Handle(ctx context.Context, r slog.Record) error {
	r.AddAttrs(slog.Int64("uptime_ms", time.Since(h.start).Milliseconds()))
	return h.Handler.Handle(ctx, r)
}

func (h uptimeHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return uptimeHandler{h.Handler.WithAttrs(attrs), h.start}
}

func (h uptimeHandler) WithGroup(name string) slog.Handler {
	return uptimeHandler{h.Handler.WithGroup(name), h.start}
}
