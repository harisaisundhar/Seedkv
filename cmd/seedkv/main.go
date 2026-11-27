// Command seedkv runs one node of a seedkv cluster.
//
//	seedkv --id 1 --data-dir ./data/1 \
//	  --client-addr :7001 --peer-addr :7101 --admin-addr :7201 \
//	  --initial-cluster 1=localhost:7101,2=localhost:7102,3=localhost:7103
//
// The same flags work on every node; only --id, the addresses and the data
// directory differ.
//
//	seedkv healthcheck [http://127.0.0.1:7201/readyz]
//
// exits 0 when the admin endpoint answers 200 (for container healthchecks,
// since the image has no shell or curl).
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/harisaisundhar/seedkv/internal/server"
)

var version = "dev"

func main() {
	if len(os.Args) > 1 && os.Args[1] == "healthcheck" {
		url := "http://127.0.0.1:7201/readyz"
		if len(os.Args) > 2 {
			url = os.Args[2]
		}
		os.Exit(healthcheck(url))
	}
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "seedkv:", err)
		os.Exit(1)
	}
}

func run() error {
	var cfg server.Config
	var cluster, tlsCA, tlsCert, tlsKey, logLevel, logFormat string
	var showVersion bool
	flag.Uint64Var(&cfg.ID, "id", 0, "this node's id (> 0)")
	flag.StringVar(&cfg.DataDir, "data-dir", "", "directory for the log and checkpoints")
	flag.StringVar(&cfg.ClientAddr, "client-addr", ":7001", "gRPC client API listen address")
	flag.StringVar(&cfg.PeerAddr, "peer-addr", ":7101", "gRPC peer listen address")
	flag.StringVar(&cfg.AdminAddr, "admin-addr", ":7201", "HTTP admin address (/livez /readyz /status /metrics /debug/pprof); empty disables")
	flag.StringVar(&cfg.AdvertiseClient, "advertise-client-addr", "", "client address handed out in not-leader redirects (default --client-addr)")
	flag.StringVar(&cluster, "initial-cluster", "", "id=peer-addr,... for every bootstrap voter (or, with --join, the running members)")
	flag.BoolVar(&cfg.Join, "join", false, "start empty and wait to be added with 'seedkvctl member add'")
	flag.StringVar(&cfg.ReadMode, "read-mode", server.ReadIndex, "how linearizable reads are served: readindex, lease or log")
	flag.StringVar(&cfg.Engine, "engine", "v1", "storage engine: v1 (memory and checkpoints) or v2 (LSM)")
	flag.IntVar(&cfg.LeaseDriftPPM, "lease-drift-ppm", 500, "clock drift bound for lease reads, in parts per million")
	flag.DurationVar(&cfg.Tick, "tick", 100*time.Millisecond, "Raft tick")
	flag.IntVar(&cfg.ElectionTicks, "election-ticks", 10, "election timeout, in ticks")
	flag.IntVar(&cfg.HeartbeatTicks, "heartbeat-ticks", 1, "heartbeat interval, in ticks")
	flag.Uint64Var(&cfg.SnapshotEntries, "snapshot-entries", 10_000, "applied entries between checkpoints")
	flag.IntVar(&cfg.MaxRequestBytes, "max-request-bytes", 1<<20, "largest key+value accepted")
	flag.DurationVar(&cfg.SessionTTL, "session-ttl", 10*time.Minute, "client sessions expire after this long without a write")
	flag.StringVar(&tlsCA, "tls-ca", "", "CA bundle; with --tls-cert and --tls-key enables mTLS for clients and peers")
	flag.StringVar(&tlsCert, "tls-cert", "", "node certificate (PEM)")
	flag.StringVar(&tlsKey, "tls-key", "", "node private key (PEM)")
	flag.StringVar(&logLevel, "log-level", "info", "debug, info, warn or error")
	flag.StringVar(&logFormat, "log-format", "text", "text or json")
	flag.BoolVar(&showVersion, "version", false, "print the version and exit")
	flag.Parse()
	if showVersion {
		fmt.Println("seedkv", version)
		return nil
	}

	var level slog.Level
	if err := level.UnmarshalText([]byte(logLevel)); err != nil {
		return fmt.Errorf("--log-level: %w", err)
	}
	hopts := &slog.HandlerOptions{Level: level}
	switch logFormat {
	case "json":
		cfg.Log = slog.New(slog.NewJSONHandler(os.Stderr, hopts))
	case "text":
		cfg.Log = slog.New(slog.NewTextHandler(os.Stderr, hopts))
	default:
		return fmt.Errorf("--log-format %q: want text or json", logFormat)
	}

	var err error
	if cfg.InitialCluster, err = server.ParseCluster(cluster); err != nil {
		return err
	}
	if tlsCA != "" || tlsCert != "" || tlsKey != "" {
		if cfg.ServerTLS, cfg.PeerTLS, err = loadTLS(tlsCA, tlsCert, tlsKey); err != nil {
			return err
		}
	}
	s, err := server.New(cfg)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	err = s.Run(ctx)
	if errors.Is(err, server.ErrRemoved) {
		cfg.Log.Info("this node was removed from the cluster; wipe its data dir before reusing the id")
		return nil
	}
	return err
}

func healthcheck(url string) int {
	c := http.Client{Timeout: 2 * time.Second}
	resp, err := c.Get(url)
	if err != nil {
		fmt.Fprintln(os.Stderr, "seedkv healthcheck:", err)
		return 1
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		fmt.Fprintf(os.Stderr, "seedkv healthcheck: %s\n%s", resp.Status, body)
		return 1
	}
	return 0
}

// loadTLS builds mutual-TLS configs: the listeners require client certs
// signed by the CA, and peer dials present the node cert.
func loadTLS(caFile, certFile, keyFile string) (srv, peer *tls.Config, err error) {
	if caFile == "" || certFile == "" || keyFile == "" {
		return nil, nil, errors.New("mTLS needs all of --tls-ca, --tls-cert and --tls-key")
	}
	ca, err := os.ReadFile(caFile)
	if err != nil {
		return nil, nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca) {
		return nil, nil, fmt.Errorf("%s: no certificates", caFile)
	}
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, nil, err
	}
	srv = &tls.Config{Certificates: []tls.Certificate{cert}, ClientCAs: pool,
		ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS13}
	peer = &tls.Config{Certificates: []tls.Certificate{cert}, RootCAs: pool, MinVersion: tls.VersionTLS13}
	return srv, peer, nil
}
