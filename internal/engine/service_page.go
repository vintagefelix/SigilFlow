// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

// Per-service pages reached from the flow diagram. The flow-engine proxies the
// service's own GET / page through a same-origin path, so an AUTO service
// shows its intentionally empty default page and a MANUAL service shows its
// operator console (pending assessments/reviews and confirm/approve actions).

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"

	"github.com/vintagefelix/sigilflow/internal/configcenter"
)

type serviceDef struct {
	ID      string `json:"id"`
	Name    string `json:"name"`
	Address string `json:"address"`
	Port    int    `json:"port"`
}

type serviceView struct {
	serviceDef
	Mode    string `json:"mode"`
	PageURL string `json:"page_url"`
}

func parseCatalogServices(e *configcenter.Entry) []serviceDef {
	if e == nil || len(e.Data) == 0 {
		return nil
	}
	var data struct {
		Services []serviceDef `json:"services"`
	}
	if json.Unmarshal(e.Data, &data) != nil {
		return nil
	}
	out := make([]serviceDef, 0, len(data.Services))
	for _, s := range data.Services {
		if s.ID == "" || s.Address == "" {
			continue
		}
		if s.Port <= 0 || s.Port > 65535 {
			s.Port = 8080
		}
		out = append(out, s)
	}
	return out
}

func (s *HTTPServer) catalogServices() []serviceDef {
	if s.catalogClient == nil {
		return nil
	}
	return parseCatalogServices(s.catalogClient.Entry())
}

func (s *HTTPServer) findService(id string) (serviceDef, bool) {
	for _, svc := range s.catalogServices() {
		if svc.ID == id || serviceKey(svc.Address) == serviceKey(id) {
			return svc, true
		}
	}
	return serviceDef{}, false
}

// serviceMode resolves the effective AUTO/MANUAL policy for a service. The
// orchestration node wins over the registry fallback, exactly as it does for
// the retry manager.
func (s *HTTPServer) serviceMode(key string) string {
	modes := DefaultNodeModes().normalized()
	policies := map[string]nodePolicy{}
	if s.nodeRetry != nil {
		modes = s.nodeRetry.currentModes()
		policies = s.nodeRetry.currentPolicies()
	}
	p := effectivePolicy(modes, policies, []string{serviceKey(key)})
	if p.Mode != "" {
		return p.Mode
	}
	return modes.Mode(key)
}

func (s *HTTPServer) listServices(w http.ResponseWriter, _ *http.Request) {
	views := []serviceView{}
	for _, svc := range s.catalogServices() {
		views = append(views, serviceView{
			serviceDef: svc,
			Mode:       s.serviceMode(svc.Address),
			PageURL:    "/api/v1/service-page/" + url.PathEscape(svc.ID) + "/",
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{"services": views})
}

// servicePage proxies every request below /api/v1/service-page/{id}/ to the
// registered service. The injected fetch shim rewrites the service console's
// absolute paths (for example /assessments and /confirm) back to this proxy,
// so the console works without NodePort exposure or CORS changes.
func (s *HTTPServer) servicePage(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	svc, ok := s.findService(id)
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "service not registered: " + id})
		return
	}
	prefix := "/api/v1/service-page/" + id
	if r.URL.Path == prefix {
		http.Redirect(w, r, prefix+"/", http.StatusTemporaryRedirect)
		return
	}
	targetURL := &url.URL{
		Scheme: "http",
		Host:   fmt.Sprintf("%s:%d", svc.Address, svc.Port),
	}
	proxy := httputil.NewSingleHostReverseProxy(targetURL)
	r.URL.Path = strings.TrimPrefix(r.URL.Path, prefix)
	if r.URL.Path == "" {
		r.URL.Path = "/"
	}
	r.URL.RawPath = ""
	proxy.ModifyResponse = func(resp *http.Response) error {
		if !strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "text/html") {
			return nil
		}
		b, err := io.ReadAll(resp.Body)
		if err != nil {
			return err
		}
		_ = resp.Body.Close()
		shim := fmt.Sprintf(`<script>(function(){var p=%q;var f=window.fetch;window.fetch=function(u,o){if(typeof u==="string"&&u.charAt(0)==="/"&&u.indexOf(p+"/")!==0)u=p+u;return f.apply(this,arguments);};})();</script>`, prefix)
		if i := bytes.Index(b, []byte("<head>")); i >= 0 {
			b = append(b[:i+6], append([]byte(shim), b[i+6:]...)...)
		} else {
			b = append([]byte(shim), b...)
		}
		resp.Body = io.NopCloser(bytes.NewReader(b))
		resp.ContentLength = -1
		resp.Header.Del("Content-Length")
		return nil
	}
	proxy.ServeHTTP(w, r)
}
