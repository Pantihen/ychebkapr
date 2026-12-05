package main

import (
	"flag"
	"log"
	"net"
	"os"

	"github.com/Pantihen/ychebkapr/internal/api"
	"github.com/Pantihen/ychebkapr/internal/workload"
)

func main() {
	log.SetFlags(log.LstdFlags | log.LUTC)
	id := flag.String("id", "", "replica identifier")
	node := flag.String("node", "", "agent identifier")
	ms := flag.Int("work-ms", 100, "simulated work duration in milliseconds")
	flag.Parse()
	if !api.Identifier.MatchString(*id) || !api.Identifier.MatchString(*node) || *ms < 1 || *ms > api.MaxWorkMS {
		log.Fatal("invalid id, node or work-ms")
	}

	// The agent owns port allocation and passes a pre-bound loopback listener.
	inherited := os.NewFile(3, "replica-listener")
	listener, err := net.FileListener(inherited)
	_ = inherited.Close()
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := api.SignalContext()
	defer cancel()
	log.Printf("replica %s listening at %s", *id, listener.Addr())
	if err := api.Serve(ctx, api.Server(workload.Handler(*id, *node, *ms)), listener, "", ""); err != nil {
		log.Fatal(err)
	}
}
