package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/Pantihen/ychebkapr/internal/api"
)

const historyLimit = 128

type process struct {
	cmd     *exec.Cmd
	address string
	status  api.Replica
	launch  api.Launch
	done    chan struct{}
}

type Agent struct {
	id, binary string
	capacity   int
	client     *http.Client
	transport  *http.Transport
	mu         sync.Mutex
	processes  map[string]*process
	history    []string
}

func New(id, binary string, capacity int) *Agent {
	transport := &http.Transport{
		DialContext:           (&net.Dialer{Timeout: time.Second}).DialContext,
		ResponseHeaderTimeout: 6 * time.Second, IdleConnTimeout: 30 * time.Second,
		MaxIdleConns: 128, MaxIdleConnsPerHost: 16,
	}
	return &Agent{
		id: id, binary: binary, capacity: capacity, transport: transport,
		client:    &http.Client{Timeout: 700 * time.Millisecond, Transport: transport},
		processes: make(map[string]*process),
	}
}

func (a *Agent) Handler(token string, controllerIP net.IP) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/replicas", a.inventory)
	mux.HandleFunc("PUT /v1/replicas/{id}", a.start)
	mux.HandleFunc("DELETE /v1/replicas/{id}", a.stop)
	mux.HandleFunc("GET /v1/proxy/{id}", a.proxy)
	authorized := api.Auth(token, mux)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host, _, err := net.SplitHostPort(r.RemoteAddr)
		if err != nil || !controllerIP.Equal(net.ParseIP(host)) {
			api.Error(w, http.StatusForbidden, "controller address required")
			return
		}
		authorized.ServeHTTP(w, r)
	})
}

func (a *Agent) start(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var launch api.Launch
	if !api.Identifier.MatchString(id) || api.Decode(w, r, &launch) != nil || launch.WorkMS < 1 || launch.WorkMS > api.MaxWorkMS {
		api.Error(w, http.StatusBadRequest, "invalid replica ID or launch configuration")
		return
	}

	a.mu.Lock()
	defer a.mu.Unlock()
	if current := a.processes[id]; current != nil {
		if current.launch != launch || current.status.EndedAt != nil || current.status.State == "stopping" {
			api.Error(w, http.StatusConflict, "replica ID already used")
			return
		}
		api.JSON(w, http.StatusOK, current.status)
		return
	}
	if len(a.processes)-len(a.history) >= a.capacity {
		api.Error(w, http.StatusConflict, "node is at capacity")
		return
	}
	p, err := a.spawn(id, launch)
	if err != nil {
		log.Printf("start %s: %v", id, err)
		api.Error(w, http.StatusInternalServerError, "could not start replica")
		return
	}
	a.processes[id] = p
	go a.wait(p)
	api.JSON(w, http.StatusCreated, p.status)
}

func (a *Agent) spawn(id string, launch api.Launch) (*process, error) {
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		return nil, err
	}
	defer listener.Close()
	inherited, err := listener.File()
	if err != nil {
		return nil, err
	}
	defer inherited.Close()
	cmd := exec.Command(a.binary, "--id", id, "--node", a.id, "--work-ms", strconv.Itoa(launch.WorkMS))
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	cmd.Env = []string{"LANG=C"}
	cmd.ExtraFiles = []*os.File{inherited}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	log.Printf("started replica %s pid=%d", id, cmd.Process.Pid)
	return &process{
		cmd: cmd, address: listener.Addr().String(), launch: launch, done: make(chan struct{}),
		status: api.Replica{ID: id, Node: a.id, State: "starting", StartedAt: time.Now().UTC()},
	}, nil
}

func (a *Agent) wait(p *process) {
	err := p.cmd.Wait()
	now := time.Now().UTC()
	a.mu.Lock()
	defer a.mu.Unlock()
	id := p.status.ID
	if p.status.State == "stopping" {
		p.status.State = "stopped"
	} else {
		p.status.State = "exited"
	}
	p.status.EndedAt = &now
	p.status.UptimeSeconds = int64(now.Sub(p.status.StartedAt) / time.Second)
	a.history = append(a.history, id)
	if len(a.history) > historyLimit {
		delete(a.processes, a.history[0])
		a.history = a.history[1:]
	}
	log.Printf("replica %s %s: %v", id, p.status.State, err)
	close(p.done)
}

func (a *Agent) stop(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	p := a.processes[r.PathValue("id")]
	if p == nil || p.status.EndedAt != nil {
		a.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
		return
	}
	a.terminate(p)
	a.mu.Unlock()
	w.WriteHeader(http.StatusAccepted)
}

// terminate is called under a.mu. Wait remains the sole owner of exit state.
func (a *Agent) terminate(p *process) {
	if p.status.State == "stopping" {
		return
	}
	p.status.State = "stopping"
	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil && !errors.Is(err, os.ErrProcessDone) {
		log.Printf("signal %s: %v", p.status.ID, err)
	}
	go func() {
		timer := time.NewTimer(9 * time.Second)
		defer timer.Stop()
		select {
		case <-p.done:
		case <-timer.C:
			_ = p.cmd.Process.Kill()
		}
	}()
}

func (a *Agent) inventory(w http.ResponseWriter, r *http.Request) {
	type probe struct {
		process *process
		replica api.Replica
	}
	a.mu.Lock()
	probes := make([]probe, 0, len(a.processes))
	for _, p := range a.processes {
		probes = append(probes, probe{p, p.status})
	}
	a.mu.Unlock()

	replicas := make([]api.Replica, len(probes))
	var ready sync.WaitGroup
	for i, item := range probes {
		replicas[i] = item.replica
		if item.replica.EndedAt != nil {
			continue
		}
		replicas[i].UptimeSeconds = int64(time.Since(item.replica.StartedAt) / time.Second)
		if item.replica.State == "stopping" {
			continue
		}
		ready.Add(1)
		go func() {
			defer ready.Done()
			state := a.health(r.Context(), item.process.address, item.replica)
			a.mu.Lock()
			defer a.mu.Unlock()
			p := item.process
			if p.status.EndedAt == nil && p.status.State != "stopping" {
				p.status.State = state
			}
			replicas[i].State = p.status.State
			replicas[i].EndedAt = p.status.EndedAt
			if p.status.EndedAt != nil {
				replicas[i].UptimeSeconds = p.status.UptimeSeconds
			}
		}()
	}
	ready.Wait()
	slices.SortFunc(replicas, func(a, b api.Replica) int {
		return a.StartedAt.Compare(b.StartedAt)
	})
	api.JSON(w, http.StatusOK, api.Inventory{Node: a.id, Capacity: a.capacity, Replicas: replicas})
}

func (a *Agent) health(ctx context.Context, address string, replica api.Replica) string {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+address+"/healthz", nil)
	if err == nil {
		res, err := a.client.Do(req)
		if err == nil {
			defer res.Body.Close()
			var health struct {
				ID string `json:"id"`
			}
			if res.StatusCode == http.StatusOK && json.NewDecoder(io.LimitReader(res.Body, 4096)).Decode(&health) == nil && health.ID == replica.ID {
				return "running"
			}
		}
	}
	if replica.State == "starting" && time.Since(replica.StartedAt) < 4*time.Second {
		return "starting"
	}
	return "unhealthy"
}

func (a *Agent) proxy(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	p := a.processes[r.PathValue("id")]
	if p == nil || p.status.State != "running" {
		a.mu.Unlock()
		api.Error(w, http.StatusServiceUnavailable, "replica unavailable")
		return
	}
	target := &url.URL{Scheme: "http", Host: p.address}
	a.mu.Unlock()

	proxy := &httputil.ReverseProxy{
		Transport: a.transport,
		Rewrite: func(req *httputil.ProxyRequest) {
			req.SetURL(target)
			req.Out.URL.Path, req.Out.URL.RawPath, req.Out.URL.RawQuery = "/work", "", ""
			req.Out.Header.Del("Authorization")
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			api.Error(w, http.StatusBadGateway, "replica request failed")
		},
	}
	proxy.ServeHTTP(w, r)
}

func (a *Agent) Close() {
	a.mu.Lock()
	var children []*process
	for _, p := range a.processes {
		if p.status.EndedAt == nil {
			a.terminate(p)
			children = append(children, p)
		}
	}
	a.mu.Unlock()
	for _, p := range children {
		<-p.done
	}
	a.transport.CloseIdleConnections()
}

func Validate(id, binary string, capacity int, controllerIP net.IP) error {
	if !api.Identifier.MatchString(id) || controllerIP == nil || capacity < 1 || capacity > api.MaxPerNode {
		return fmt.Errorf("invalid --id, --controller-ip or --capacity")
	}
	file, err := os.Stat(binary)
	if err != nil {
		return err
	}
	if !file.Mode().IsRegular() || file.Mode().Perm()&0111 == 0 {
		return fmt.Errorf("workload must be an executable file")
	}
	return nil
}
