package controller

import (
	"net/http"
	"net/http/httputil"
	"net/url"

	"github.com/Pantihen/ychebkapr/internal/api"
)

func (c *Controller) proxy(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		c.requests.Add(1)
	}
	c.mu.RLock()
	if len(c.backends) == 0 {
		c.mu.RUnlock()
		api.Error(w, http.StatusServiceUnavailable, "no healthy replicas")
		return
	}
	index := (c.next.Add(1) - 1) % uint64(len(c.backends))
	chosen := c.backends[index]
	c.mu.RUnlock()

	target, _ := url.Parse(chosen.endpoint)
	proxy := &httputil.ReverseProxy{
		Transport: c.transport,
		Rewrite: func(req *httputil.ProxyRequest) {
			req.SetURL(target)
			req.Out.URL.Path, req.Out.URL.RawPath, req.Out.URL.RawQuery = "/v1/proxy/"+chosen.id, "", ""
			req.Out.Header.Set("Authorization", "Bearer "+c.token)
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			api.Error(w, http.StatusBadGateway, "node request failed")
		},
	}
	proxy.ServeHTTP(w, r)
}
