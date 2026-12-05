package controller

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Pantihen/ychebkapr/internal/api"
)

func demoSpec() Spec {
	return Spec{
		Minimum: 2, Maximum: 8, Autoscale: true, TargetRPSPerReplica: 6,
		Launch: api.Launch{WorkMS: 100},
		Nodes:  map[string]string{"worker-1": "https://192.168.104.10:9443"},
	}
}

func TestAssignSpreadsAndRespectsCapacity(t *testing.T) {
	nodes := []placement{
		{id: "one", capacity: 4, running: make([]api.Replica, 4)},
		{id: "two", capacity: 4},
		{id: "three", capacity: 1},
	}
	if allocated := assign(nodes, 6); allocated != 6 {
		t.Fatalf("allocated %d, want 6", allocated)
	}
	for i, want := range []int{3, 1, 2} {
		if nodes[i].goal != want {
			t.Fatalf("node %s has goal %d, want %d", nodes[i].id, nodes[i].goal, want)
		}
	}
	limited := []placement{{id: "only", capacity: 3}}
	if allocated := assign(limited, 8); allocated != 3 || limited[0].goal != 3 {
		t.Fatalf("insufficient capacity was ignored: allocated=%d placement=%+v", allocated, limited)
	}
}

func TestAutoscaleUsesConsecutiveWindows(t *testing.T) {
	c := New(demoSpec(), "", "", nil, time.Second, time.Second)
	now := c.lastSample
	tick := func(requests uint64, want int) {
		t.Helper()
		now = now.Add(time.Second)
		c.requests.Add(requests)
		c.updateScale(now)
		if c.target != want {
			t.Fatalf("rps=%v: got target %d, want %d", c.rps, c.target, want)
		}
	}
	tick(24, 2)
	tick(0, 2)
	tick(24, 2)
	tick(24, 4)
	tick(21, 4)
	tick(0, 4)
	tick(0, 4)
	tick(0, 2)
	tick(0, 2)
}

func TestScaleAndNodeChangesSurviveRestart(t *testing.T) {
	spec := demoSpec()
	path := filepath.Join(t.TempDir(), "state.json")
	c := New(spec, path, "", nil, time.Second, time.Second)
	adminToken := strings.Repeat("x", 32)
	handler := c.Handler(adminToken)
	call := func(method, path, body string, authorized bool, want int) {
		t.Helper()
		req := httptest.NewRequest(method, path, bytes.NewBufferString(body))
		if authorized {
			req.Header.Set("Authorization", "Bearer "+adminToken)
		}
		res := httptest.NewRecorder()
		handler.ServeHTTP(res, req)
		if res.Code != want {
			t.Fatalf("%s %s: got %d %s, want %d", method, path, res.Code, res.Body, want)
		}
	}
	call(http.MethodPut, "/scale", `{"replicas":7}`, false, http.StatusUnauthorized)
	call(http.MethodPut, "/scale", `{}`, true, http.StatusBadRequest)
	call(http.MethodPut, "/scale", `{"replicas":4}`, true, http.StatusAccepted)
	call(http.MethodPut, "/nodes/worker-2", `{"endpoint":"https://192.168.104.11:9443"}`, true, http.StatusAccepted)
	call(http.MethodPut, "/nodes/worker-2", `{"endpoint":"https://192.168.104.12:9443"}`, true, http.StatusConflict)

	loaded, err := Load("", path)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Minimum != 4 || len(loaded.Nodes) != 2 || loaded.Nodes["worker-2"] != "https://192.168.104.11:9443" {
		t.Fatalf("unexpected persisted spec: %+v", loaded)
	}
}

func TestOfflineReplicaIsUnroutedAndPreservedInHistory(t *testing.T) {
	c := New(demoSpec(), "", "", nil, time.Second, time.Second)
	now := c.lastSample
	replica := api.Replica{ID: "r-1", Node: "worker-1", State: "running", StartedAt: now, UptimeSeconds: 30}
	observed := observation{id: "worker-1", endpoint: c.spec.Nodes["worker-1"],
		inventory: api.Inventory{Node: "worker-1", Capacity: 4, Replicas: []api.Replica{replica}}}
	c.apply([]observation{observed}, now)
	if len(c.backends) != 1 {
		t.Fatalf("healthy replica missing from routing table: %v", c.backends)
	}
	unavailable := observed
	unavailable.err = http.ErrServerClosed
	c.apply([]observation{unavailable}, now.Add(time.Second))
	if len(c.backends) != 0 || c.nodes["worker-1"].Online || c.history[replica.ID].State != "lost" ||
		c.history[replica.ID].UptimeSeconds != 30 {
		t.Fatalf("unexpected offline state: nodes=%v backends=%v history=%v", c.nodes, c.backends, c.history)
	}
	c.apply([]observation{observed}, now.Add(2*time.Second))
	if len(c.backends) != 1 || !c.nodes["worker-1"].Online || slices.Contains(c.terminal, replica.ID) {
		t.Fatalf("replica was not rediscovered: nodes=%v backends=%v history=%v", c.nodes, c.backends, c.history)
	}
}
