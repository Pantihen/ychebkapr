package controller

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strconv"

	"github.com/Pantihen/ychebkapr/internal/api"
)

type Spec struct {
	Minimum             int               `json:"minimum"`
	Maximum             int               `json:"maximum"`
	Autoscale           bool              `json:"autoscale"`
	TargetRPSPerReplica int               `json:"target_rps_per_replica"`
	Launch              api.Launch        `json:"launch"`
	Nodes               map[string]string `json:"nodes"`
}

func Load(bootstrap, state string) (Spec, error) {
	file, err := os.ReadFile(state)
	if errors.Is(err, os.ErrNotExist) {
		file, err = os.ReadFile(bootstrap)
	}
	if err != nil {
		return Spec{}, err
	}
	var spec Spec
	if err := json.Unmarshal(file, &spec); err != nil {
		return Spec{}, err
	}
	return spec, spec.validate()
}

func (s Spec) validate() error {
	if s.Minimum < 0 || s.Minimum > s.Maximum || s.Maximum < 1 || s.Maximum > api.MaxReplicas {
		return fmt.Errorf("require 0 <= minimum <= maximum <= %d and maximum >= 1", api.MaxReplicas)
	}
	if s.TargetRPSPerReplica < 1 || s.TargetRPSPerReplica > 10000 || s.Launch.WorkMS < 1 || s.Launch.WorkMS > api.MaxWorkMS {
		return errors.New("invalid target_rps_per_replica or launch.work_ms")
	}
	if len(s.Nodes) > 32 {
		return errors.New("at most 32 nodes are supported")
	}
	endpoints := make(map[string]bool)
	for id, address := range s.Nodes {
		if !api.Identifier.MatchString(id) || !validEndpoint(address) {
			return fmt.Errorf("invalid agent endpoint for %s", id)
		}
		if endpoints[address] {
			return errors.New("agent endpoints must be unique")
		}
		endpoints[address] = true
	}
	return nil
}

func validEndpoint(address string) bool {
	endpoint, err := url.Parse(address)
	if err != nil || endpoint.Scheme != "https" || endpoint.User != nil || endpoint.Path != "" ||
		endpoint.RawQuery != "" || endpoint.ForceQuery || endpoint.Fragment != "" {
		return false
	}
	ip := net.ParseIP(endpoint.Hostname())
	port, err := strconv.Atoi(endpoint.Port())
	return ip != nil && (ip.IsPrivate() || ip.IsLoopback()) && err == nil && port > 0 && port <= 65535
}

func save(state string, spec Spec) error {
	file, err := os.CreateTemp(filepath.Dir(state), ".state-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	err = json.NewEncoder(file).Encode(spec)
	if err == nil {
		err = file.Sync()
	}
	closeErr := file.Close()
	if err != nil || closeErr != nil {
		return errors.Join(err, closeErr)
	}
	return os.Rename(file.Name(), state)
}
