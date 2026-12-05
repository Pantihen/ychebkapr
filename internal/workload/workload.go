package workload

import (
	"net/http"
	"time"

	"github.com/Pantihen/ychebkapr/internal/api"
)

func Handler(id, node string, workMS int) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		api.JSON(w, http.StatusOK, map[string]string{"status": "ok", "id": id})
	})
	mux.HandleFunc("GET /work", func(w http.ResponseWriter, r *http.Request) {
		timer := time.NewTimer(time.Duration(workMS) * time.Millisecond)
		defer timer.Stop()
		select {
		case <-timer.C:
			api.JSON(w, http.StatusOK, map[string]any{"replica_id": id, "node": node, "work_ms": workMS})
		case <-r.Context().Done():
		}
	})
	return mux
}
