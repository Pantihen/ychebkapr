package controller

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Pantihen/ychebkapr/internal/api"
)

type observation struct {
	id, endpoint string
	inventory    api.Inventory
	err          error
}

type placement struct {
	id, endpoint string
	capacity     int
	occupied     int
	starting     int
	running      []api.Replica
	unhealthy    []api.Replica
	goal         int
}

func (c *Controller) reconcile(ctx context.Context) {
	c.mu.RLock()
	nodes := c.spec.Nodes
	c.mu.RUnlock()

	observations := make(chan observation, len(nodes))
	for id, endpoint := range nodes {
		go func() {
			inventory, err := c.inspect(ctx, id, endpoint)
			observations <- observation{id: id, endpoint: endpoint, inventory: inventory, err: err}
		}()
	}
	batch := make([]observation, 0, len(nodes))
	for range nodes {
		batch = append(batch, <-observations)
	}
	slices.SortFunc(batch, func(a, b observation) int { return strings.Compare(a.id, b.id) })
	if ctx.Err() != nil {
		return
	}

	placements, target, launch := c.apply(batch, time.Now())
	allocated := assign(placements, target)

	var operations sync.WaitGroup
	for i := range placements {
		node := placements[i]
		operations.Add(1)
		go func() {
			defer operations.Done()
			for _, replica := range node.unhealthy {
				c.stopReplica(ctx, node, replica.ID)
			}
			deficit := node.goal - len(node.running) - node.starting
			for range min(deficit, node.capacity-node.occupied, 8) {
				if !c.startReplica(ctx, node, launch) {
					break
				}
			}
		}()
	}
	operations.Wait()

	// Count only replicas observed ready. Start replacements before removing
	// surplus replicas, including when a new node is empty during rebalance.
	surplus := 0
	for _, node := range placements {
		surplus += len(node.running)
	}
	surplus -= allocated
	for _, node := range placements {
		for _, replica := range node.running[min(node.goal, len(node.running)):] {
			if surplus <= 0 {
				return
			}
			if !c.stopReplica(ctx, node, replica.ID) {
				break
			}
			surplus--
		}
	}
}

// assign gives each node one seat per round until the requested total is
// reached. With equal capacity, nodes differ by at most one replica.
func assign(nodes []placement, target int) int {
	slices.SortFunc(nodes, func(a, b placement) int {
		if cmp := len(b.running) + b.starting - len(a.running) - a.starting; cmp != 0 {
			return cmp
		}
		return strings.Compare(a.id, b.id)
	})

	allocated := 0
	for level := 1; level <= api.MaxPerNode && allocated < target; level++ {
		for i := range nodes {
			if allocated == target {
				break
			}
			if nodes[i].capacity >= level {
				nodes[i].goal++
				allocated++
			}
		}
	}
	return allocated
}

func (c *Controller) apply(batch []observation, now time.Time) ([]placement, int, api.Launch) {
	now = now.UTC()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.updated = now
	c.updateScale(now)
	next := make(map[string]api.Replica)
	backends := make([]backend, 0)
	placements := make([]placement, 0, len(batch))

	for _, obs := range batch {
		previous, known := c.nodes[obs.id]
		node := nodeStatus{ID: obs.id, Endpoint: obs.endpoint, LastSeen: previous.LastSeen, Capacity: previous.Capacity}
		if obs.err != nil {
			node.LastError = obs.err.Error()
			if !known || previous.Online {
				c.record(event{Time: now, Node: obs.id, State: "offline"})
				log.Printf("node %s offline: %v", obs.id, obs.err)
			}
			c.nodes[obs.id] = node
			continue
		}

		node.Online, node.Capacity, node.LastSeen = true, obs.inventory.Capacity, now
		if !previous.Online {
			c.record(event{Time: now, Node: obs.id, State: "online"})
			log.Printf("node %s online", obs.id)
		}
		p := placement{id: obs.id, endpoint: obs.endpoint, capacity: node.Capacity}
		for _, replica := range obs.inventory.Replicas {
			if replica.EndedAt != nil {
				c.remember(replica, now)
				continue
			}
			if _, restored := c.history[replica.ID]; restored {
				delete(c.history, replica.ID)
				c.terminal = slices.DeleteFunc(c.terminal, func(id string) bool { return id == replica.ID })
			}
			if previous := c.active[replica.ID]; previous.State != replica.State {
				c.record(event{Time: now, Node: obs.id, ReplicaID: replica.ID, State: replica.State})
			}
			next[replica.ID] = replica
			p.occupied++
			switch replica.State {
			case "running":
				p.running = append(p.running, replica)
				backends = append(backends, backend{node: obs.id, id: replica.ID, endpoint: obs.endpoint})
				node.Healthy++
			case "starting":
				p.starting++
			case "unhealthy":
				p.unhealthy = append(p.unhealthy, replica)
			}
		}
		c.nodes[obs.id] = node
		placements = append(placements, p)
	}

	for id, previous := range c.active {
		if _, present := next[id]; !present {
			if _, recorded := c.history[id]; !recorded {
				previous.State = "lost"
				c.remember(previous, now)
			}
		}
	}
	c.active, c.backends = next, backends
	return placements, c.target, c.spec.Launch
}

func (c *Controller) remember(replica api.Replica, now time.Time) {
	prior, present := c.history[replica.ID]
	if present && prior.State == replica.State {
		return
	}
	if !present {
		if len(c.terminal) == historyLimit {
			oldest := c.history[c.terminal[0]]
			if replica.EndedAt != nil && oldest.EndedAt != nil && replica.EndedAt.Before(*oldest.EndedAt) {
				return
			}
			delete(c.history, c.terminal[0])
			c.terminal = c.terminal[1:]
		}
		c.terminal = append(c.terminal, replica.ID)
	}
	c.history[replica.ID] = replica
	c.record(event{Time: now, Node: replica.Node, ReplicaID: replica.ID, State: replica.State})
}

func (c *Controller) record(e event) {
	if len(c.events) == eventLimit {
		copy(c.events, c.events[1:])
		c.events = c.events[:eventLimit-1]
	}
	c.events = append(c.events, e)
}

func (c *Controller) inspect(ctx context.Context, id, endpoint string) (api.Inventory, error) {
	var inventory api.Inventory
	if err := c.call(ctx, http.MethodGet, endpoint+"/v1/replicas", nil, http.StatusOK, &inventory); err != nil {
		return inventory, err
	}
	if inventory.Node != id || inventory.Capacity < 1 || inventory.Capacity > api.MaxPerNode ||
		len(inventory.Replicas) > inventory.Capacity+128 {
		return inventory, errors.New("invalid agent inventory")
	}
	seen := make(map[string]bool)
	for _, replica := range inventory.Replicas {
		if replica.Node != id || !api.Identifier.MatchString(replica.ID) || seen[replica.ID] {
			return inventory, errors.New("invalid replica identity in inventory")
		}
		seen[replica.ID] = true
	}
	return inventory, nil
}

func (c *Controller) startReplica(ctx context.Context, node placement, launch api.Launch) bool {
	var random [12]byte
	if _, err := rand.Read(random[:]); err != nil {
		log.Printf("could not generate replica ID: %v", err)
		return false
	}
	id := "r-" + hex.EncodeToString(random[:])
	err := c.call(ctx, http.MethodPut, node.endpoint+"/v1/replicas/"+id, launch, http.StatusCreated, nil)
	if err != nil {
		log.Printf("start %s on %s: %v", id, node.id, err)
		return false
	}
	return true
}

func (c *Controller) stopReplica(ctx context.Context, node placement, id string) bool {
	c.mu.Lock()
	i := slices.IndexFunc(c.backends, func(b backend) bool { return b.id == id })
	if i >= 0 {
		c.backends = slices.Delete(c.backends, i, i+1)
		status := c.nodes[node.id]
		status.Healthy--
		c.nodes[node.id] = status
		replica := c.active[id]
		replica.State = "stopping"
		c.active[id] = replica
		c.record(event{Time: time.Now().UTC(), Node: node.id, ReplicaID: id, State: "stopping"})
	}
	c.mu.Unlock()

	if err := c.call(ctx, http.MethodDelete, node.endpoint+"/v1/replicas/"+id, nil, http.StatusAccepted, nil); err != nil {
		log.Printf("stop %s on %s: %v", id, node.id, err)
		return false
	}
	return true
}

func (c *Controller) call(ctx context.Context, method, address string, body any, expected int, result any) error {
	var payload io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return err
		}
		payload = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, address, payload)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	res, err := c.client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	limited := io.LimitReader(res.Body, 256<<10)
	if res.StatusCode != expected &&
		!(method == http.MethodDelete && res.StatusCode == http.StatusNoContent) &&
		!(method == http.MethodPut && res.StatusCode == http.StatusOK) {
		_, _ = io.Copy(io.Discard, limited)
		return fmt.Errorf("agent returned HTTP %d", res.StatusCode)
	}
	if result == nil {
		_, err = io.Copy(io.Discard, limited)
		return err
	}
	return json.NewDecoder(limited).Decode(result)
}
