package api

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"regexp"
	"syscall"
	"time"
)

const (
	MaxReplicas = 128
	MaxPerNode  = 32
	MaxWorkMS   = 5000
)

var Identifier = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)

type Launch struct {
	WorkMS int `json:"work_ms"`
}

type Replica struct {
	ID            string     `json:"id"`
	Node          string     `json:"node"`
	State         string     `json:"state"`
	StartedAt     time.Time  `json:"started_at"`
	EndedAt       *time.Time `json:"ended_at,omitempty"`
	UptimeSeconds int64      `json:"uptime_seconds"`
}

type Inventory struct {
	Node     string    `json:"node"`
	Capacity int       `json:"capacity"`
	Replicas []Replica `json:"replicas"`
}

func JSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func Error(w http.ResponseWriter, status int, message string) {
	JSON(w, status, map[string]string{"error": message})
}

func Decode(w http.ResponseWriter, r *http.Request, dest any) error {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dest); err != nil {
		return err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return errors.New("expected exactly one JSON value")
	}
	return nil
}

func Auth(token string, next http.Handler) http.Handler {
	want := []byte("Bearer " + token)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if subtle.ConstantTimeCompare(want, []byte(r.Header.Get("Authorization"))) != 1 {
			w.Header().Set("WWW-Authenticate", "Bearer")
			Error(w, http.StatusUnauthorized, "authentication required")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func Token(name string) (string, error) {
	token := os.Getenv(name)
	if len(token) < 32 {
		return "", fmt.Errorf("%s must contain at least 32 characters", name)
	}
	return token, nil
}

func SignalContext() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
}

func Serve(ctx context.Context, server *http.Server, listener net.Listener, certFile, keyFile string) error {
	defer listener.Close()
	result := make(chan error, 1)
	go func() {
		if certFile != "" {
			result <- server.ServeTLS(listener, certFile, keyFile)
		} else {
			result <- server.Serve(listener)
		}
	}()
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			_ = server.Close()
			return err
		}
		return nil
	}
}

func Server(handler http.Handler) *http.Server {
	return &http.Server{
		Handler: handler, ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second,
		WriteTimeout: 10 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16 << 10,
	}
}
