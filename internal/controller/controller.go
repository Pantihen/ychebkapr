package controller

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"log"
	"maps"
	"math"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Pantihen/ychebkapr/internal/api"
)

const eventLimit = 200
const historyLimit = 256

type nodeStatus struct {
	ID        string    `json:"id"`
	Endpoint  string    `json:"endpoint"`
	Online    bool      `json:"online"`
	Healthy   int       `json:"healthy"`
	Capacity  int       `json:"capacity"`
	LastSeen  time.Time `json:"last_seen"`
	LastError string    `json:"last_error,omitempty"`
}

type event struct {
	Time      time.Time `json:"time"`
	Node      string    `json:"node"`
	ReplicaID string    `json:"replica_id,omitempty"`
	State     string    `json:"state"`
}

type clusterStatus struct {
	Minimum             int           `json:"minimum"`
	Desired             int           `json:"desired"`
	Maximum             int           `json:"maximum"`
	Healthy             int           `json:"healthy"`
	Autoscale           bool          `json:"autoscale"`
	TargetRPSPerReplica int           `json:"target_rps_per_replica"`
	RPS                 float64       `json:"rps"`
	UpdatedAt           time.Time     `json:"updated_at"`
	Nodes               []nodeStatus  `json:"nodes"`
	Replicas            []api.Replica `json:"replicas"`
	Events              []event       `json:"events"`
}

type backend struct {
	node, id, endpoint string
}

type Controller struct {
	token, statePath string
	poll, sample     time.Duration
	transport        *http.Transport
	client           *http.Client
	requests         atomic.Uint64
	next             atomic.Uint64
	wakeup           chan struct{}
	mu               sync.RWMutex
	spec             Spec
	target           int
	rps              float64
	lastSample       time.Time
	scaleDirection   int
	scaleWindows     int
	updated          time.Time
	nodes            map[string]nodeStatus
	active           map[string]api.Replica
	history          map[string]api.Replica
	terminal         []string
	events           []event
	backends         []backend
}

func New(spec Spec, statePath, token string, roots *x509.CertPool, poll, sample time.Duration) *Controller {
	transport := &http.Transport{
		TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12},
		DialContext:     (&net.Dialer{Timeout: time.Second}).DialContext, ForceAttemptHTTP2: true,
		ResponseHeaderTimeout: 7 * time.Second, IdleConnTimeout: 30 * time.Second,
		MaxIdleConnsPerHost: 24, MaxIdleConns: 128,
	}
	return &Controller{
		token: token, statePath: statePath, poll: poll, sample: sample, transport: transport,
		client: &http.Client{Transport: transport, Timeout: 2 * time.Second, CheckRedirect: refuseRedirect},
		spec:   spec, target: spec.Minimum, lastSample: time.Now(), wakeup: make(chan struct{}, 1),
		nodes: make(map[string]nodeStatus), active: make(map[string]api.Replica), history: make(map[string]api.Replica),
	}
}

func refuseRedirect(_ *http.Request, _ []*http.Request) error {
	return http.ErrUseLastResponse
}

func (c *Controller) Run(ctx context.Context) {
	defer c.transport.CloseIdleConnections()
	ticker := time.NewTicker(c.poll)
	defer ticker.Stop()
	c.reconcile(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-c.wakeup:
		}
		c.reconcile(ctx)
	}
}

func (c *Controller) wake() {
	select {
	case c.wakeup <- struct{}{}:
	default:
	}
}

func (c *Controller) Handler(adminToken string) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /status", api.Auth(adminToken, http.HandlerFunc(c.status)))
	mux.Handle("PUT /scale", api.Auth(adminToken, http.HandlerFunc(c.scale)))
	mux.Handle("PUT /nodes/{id}", api.Auth(adminToken, http.HandlerFunc(c.addNode)))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		api.JSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /work", c.proxy)
	return mux
}

func (c *Controller) status(w http.ResponseWriter, _ *http.Request) {
	c.mu.RLock()
	s := clusterStatus{
		Minimum: c.spec.Minimum, Maximum: c.spec.Maximum, Desired: c.target, Healthy: len(c.backends),
		Autoscale: c.spec.Autoscale, TargetRPSPerReplica: c.spec.TargetRPSPerReplica, RPS: c.rps, UpdatedAt: c.updated,
		Nodes: make([]nodeStatus, 0, len(c.spec.Nodes)), Replicas: make([]api.Replica, 0, len(c.active)+len(c.history)),
		Events: append([]event{}, c.events...),
	}
	for id, endpoint := range c.spec.Nodes {
		node := c.nodes[id]
		node.ID, node.Endpoint = id, endpoint
		s.Nodes = append(s.Nodes, node)
	}
	for _, replica := range c.active {
		s.Replicas = append(s.Replicas, replica)
	}
	for _, replica := range c.history {
		s.Replicas = append(s.Replicas, replica)
	}
	c.mu.RUnlock()

	slices.SortFunc(s.Nodes, func(a, b nodeStatus) int { return strings.Compare(a.ID, b.ID) })
	slices.SortFunc(s.Replicas, func(a, b api.Replica) int {
		if cmp := strings.Compare(a.Node, b.Node); cmp != 0 {
			return cmp
		}
		if cmp := a.StartedAt.Compare(b.StartedAt); cmp != 0 {
			return cmp
		}
		return strings.Compare(a.ID, b.ID)
	})
	api.JSON(w, http.StatusOK, s)
}

func (c *Controller) scale(w http.ResponseWriter, r *http.Request) {
	var request struct {
		Replicas *int `json:"replicas"`
	}
	if api.Decode(w, r, &request) != nil || request.Replicas == nil {
		api.Error(w, http.StatusBadRequest, "replicas is required")
		return
	}

	c.mu.Lock()
	next := c.spec
	next.Minimum = *request.Replicas
	if err := next.validate(); err != nil {
		c.mu.Unlock()
		api.Error(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := save(c.statePath, next); err != nil {
		c.mu.Unlock()
		log.Printf("persist scale: %v", err)
		api.Error(w, http.StatusInternalServerError, "could not save cluster configuration")
		return
	}
	c.spec, c.target = next, next.Minimum
	c.requests.Swap(0)
	c.rps, c.lastSample = 0, time.Now()
	c.scaleWindows, c.scaleDirection = 0, 0
	c.mu.Unlock()

	c.wake()
	api.JSON(w, http.StatusAccepted, map[string]int{"desired": next.Minimum})
}

func (c *Controller) addNode(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var request struct {
		Endpoint string `json:"endpoint"`
	}
	if api.Decode(w, r, &request) != nil || !api.Identifier.MatchString(id) || !validEndpoint(request.Endpoint) {
		api.Error(w, http.StatusBadRequest, "valid node id and private HTTPS endpoint are required")
		return
	}

	c.mu.Lock()
	next := c.spec
	if current, exists := next.Nodes[id]; exists && current != request.Endpoint {
		c.mu.Unlock()
		api.Error(w, http.StatusConflict, "node ID is registered with a different endpoint")
		return
	}
	next.Nodes = maps.Clone(c.spec.Nodes)
	if next.Nodes == nil {
		next.Nodes = make(map[string]string)
	}
	next.Nodes[id] = request.Endpoint
	if err := next.validate(); err != nil {
		c.mu.Unlock()
		api.Error(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := save(c.statePath, next); err != nil {
		c.mu.Unlock()
		log.Printf("persist node: %v", err)
		api.Error(w, http.StatusInternalServerError, "could not save cluster configuration")
		return
	}
	c.spec = next
	c.mu.Unlock()

	c.wake()
	api.JSON(w, http.StatusAccepted, map[string]string{"node": id, "endpoint": request.Endpoint})
}

// updateScale runs under c.mu. The low threshold and consecutive windows
// prevent oscillation around the per-replica rate limit.
func (c *Controller) updateScale(now time.Time) {
	elapsed := now.Sub(c.lastSample)
	if elapsed < c.sample {
		return
	}
	c.rps = float64(c.requests.Swap(0)) / elapsed.Seconds()
	c.lastSample = now
	if !c.spec.Autoscale {
		return
	}
	perReplica := float64(c.spec.TargetRPSPerReplica)
	wanted := min(c.spec.Maximum, max(c.spec.Minimum, int(math.Ceil(c.rps/perReplica))))
	direction, windows := 0, 0
	switch {
	case wanted > c.target:
		direction, windows = 1, 2
	case wanted < c.target && (c.rps == 0 || c.rps <= 0.75*float64(c.target)*perReplica):
		direction, windows = -1, 3
	}
	if direction == 0 {
		c.scaleWindows, c.scaleDirection = 0, 0
		return
	}
	if direction != c.scaleDirection {
		c.scaleWindows, c.scaleDirection = 0, direction
	}
	c.scaleWindows++
	if c.scaleWindows >= windows {
		log.Printf("autoscale %d -> %d (%.2f requests/s)", c.target, wanted, c.rps)
		c.target = wanted
		c.scaleWindows = 0
	}
}
