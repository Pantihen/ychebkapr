package main

import (
	"crypto/tls"
	"flag"
	"log"
	"net"
	"path/filepath"

	"github.com/Pantihen/ychebkapr/internal/agent"
	"github.com/Pantihen/ychebkapr/internal/api"
)

func main() {
	log.SetFlags(log.LstdFlags | log.LUTC)
	id := flag.String("id", "", "stable node identifier")
	address := flag.String("listen", "", "private IP and port")
	source := flag.String("controller-ip", "", "allowed controller source IP")
	capacity := flag.Int("capacity", 16, "maximum simultaneous replicas")
	binary := flag.String("workload", "/usr/local/bin/ychebka-workload", "absolute path to the permitted executable")
	cert := flag.String("tls-cert", "", "agent certificate PEM")
	key := flag.String("tls-key", "", "agent key PEM")
	flag.Parse()
	ip := net.ParseIP(*source)
	host, _, err := net.SplitHostPort(*address)
	privateIP := net.ParseIP(host)
	if err != nil || privateIP == nil || (!privateIP.IsPrivate() && !privateIP.IsLoopback()) ||
		ip == nil || (!ip.IsPrivate() && !ip.IsLoopback()) || *cert == "" || *key == "" || !filepath.IsAbs(*binary) {
		log.Fatal("set private IPs for --listen and --controller-ip, TLS certificate/key and an absolute --workload")
	}
	if err := agent.Validate(*id, *binary, *capacity, ip); err != nil {
		log.Fatal(err)
	}
	token, err := api.Token("CLUSTER_TOKEN")
	if err != nil {
		log.Fatal(err)
	}

	listener, err := net.Listen("tcp", *address)
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := api.SignalContext()
	defer cancel()
	service := agent.New(*id, *binary, *capacity)
	server := api.Server(service.Handler(token, ip))
	server.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	log.Printf("agent %s listening at %s", *id, listener.Addr())
	err = api.Serve(ctx, server, listener, *cert, *key)
	service.Close()
	if err != nil {
		log.Fatal(err)
	}
}
