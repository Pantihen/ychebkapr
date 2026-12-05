package main

import (
	"crypto/tls"
	"crypto/x509"
	"flag"
	"log"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/Pantihen/ychebkapr/internal/api"
	"github.com/Pantihen/ychebkapr/internal/controller"
)

func main() {
	log.SetFlags(log.LstdFlags | log.LUTC)
	address := flag.String("listen", "127.0.0.1:8443", "controller IP and port")
	bootstrap := flag.String("config", "/etc/ychebka/cluster.json", "initial cluster configuration")
	state := flag.String("state", "/var/lib/ychebka/state.json", "persisted cluster configuration")
	ca := flag.String("agent-ca", "/etc/ychebka/ca.crt", "CA that signs agent certificates")
	cert := flag.String("tls-cert", "", "controller certificate PEM, required off loopback")
	key := flag.String("tls-key", "", "controller private key PEM, required off loopback")
	poll := flag.Duration("poll", time.Second, "agent polling interval")
	sample := flag.Duration("sample", 5*time.Second, "traffic measurement window")
	flag.Parse()

	host, _, err := net.SplitHostPort(*address)
	if err != nil || ((*cert == "" || *key == "") && (!net.ParseIP(host).IsLoopback() || *cert != *key)) {
		log.Fatal("controller must use TLS when listening off loopback")
	}
	if *poll < 200*time.Millisecond || *sample < time.Second || *sample < *poll {
		log.Fatal("require 200ms <= poll <= sample and sample >= 1s")
	}
	token, err := api.Token("CLUSTER_TOKEN")
	if err != nil {
		log.Fatal(err)
	}
	admin, err := api.Token("ADMIN_TOKEN")
	if err != nil {
		log.Fatal(err)
	}
	if token == admin {
		log.Fatal("cluster and administrator tokens must differ")
	}

	pem, err := os.ReadFile(*ca)
	if err != nil {
		log.Fatal(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		log.Fatal("invalid agent CA")
	}
	spec, err := controller.Load(*bootstrap, *state)
	if err != nil {
		log.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(*state), 0700); err != nil {
		log.Fatal(err)
	}

	listener, err := net.Listen("tcp", *address)
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := api.SignalContext()
	defer cancel()
	service := controller.New(spec, *state, token, roots, *poll, *sample)
	done := make(chan struct{})
	go func() {
		defer close(done)
		service.Run(ctx)
	}()
	server := api.Server(service.Handler(admin))
	server.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	log.Printf("controller listening at %s", listener.Addr())
	err = api.Serve(ctx, server, listener, *cert, *key)
	cancel()
	<-done
	if err != nil {
		log.Fatal(err)
	}
}
