// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package flowagent

import (
	"bytes"
	"context"
	"encoding/binary"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type connCtxKey struct{}

// ContextWithConn attaches the accepted TCP connection to the request context
// so transparent mode can resolve the socket cookie recorded by flow-bpf.
func ContextWithConn(ctx context.Context, conn net.Conn) context.Context {
	return context.WithValue(ctx, connCtxKey{}, conn)
}

// OrigDstLookup reads the original IPv4/IPv6 destination recorded by flow-bpf's
// cgroup/connect4 / cgroup/connect6 redirect maps, keyed by the accepted
// socket's cookie.
type OrigDstLookup interface {
	LookupOrigDst(cookie uint64) (net.IP, uint16, bool)
	Close() error
}

// resolveTransparent derives the output tag and path suffix for a request whose
// TCP connection was transparently redirected to the pod-local proxy. Tag
// resolution order: explicit x-flow-tag header, then reverse route lookup from
// the destination host and path. The original destination can also be supplied
// by flow-bpf via the socket-cookie map (used when Host is not DNS-based).
func (p *proxyRuntime) resolveTransparent(r *http.Request) (string, string, bool) {
	a := p.agent
	a.mu.Lock()
	routes := append([]*Route(nil), a.routes...)
	a.mu.Unlock()

	if tag := strings.TrimSpace(r.Header.Get("x-flow-tag")); tag != "" {
		// The caller addressed the target's rewrite path directly (for example
		// POST /processInfo for tag info). Strip that target prefix before the
		// proxy re-applies its own selected target's rewrite, otherwise the
		// path would be duplicated as /processInfo/processInfo.
		rootRewrite := false
		for _, route := range routes {
			if route == nil || !route.Enabled || route.Tag != tag {
				continue
			}
			for _, t := range route.Targets {
				rewrite := t.Rewrite
				if rewrite == "" || rewrite == "/" {
					rootRewrite = true
					continue
				}
				if r.URL.Path == rewrite {
					return tag, "", true
				}
				if strings.HasPrefix(r.URL.Path, rewrite+"/") {
					return tag, strings.TrimPrefix(r.URL.Path, rewrite), true
				}
			}
		}
		if rootRewrite {
			return tag, r.URL.Path, true
		}
		return tag, "", true
	}
	// Reverse route lookup only applies to orchestrated hops. Internal
	// service-to-service calls (for example a manual-todo registration) carry
	// no SigilFlow tracing identity and must pass through to their original
	// destination untouched.
	if r.Header.Get("taskid") == "" || r.Header.Get("spanid") == "" {
		return "passthrough", r.URL.Path, true
	}
	host := r.Host
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	host = strings.TrimSuffix(strings.ToLower(host), ".")
	origIP, origPort, hasOrig := p.origDstFor(r)

	// Prefer exact (host + path) matches, then host-only matches.
	for _, route := range routes {
		if route == nil || !route.Enabled {
			continue
		}
		for _, t := range route.Targets {
			if !targetMatchesDest(t, host, origIP, origPort, hasOrig) {
				continue
			}
			rewrite := t.Rewrite
			if rewrite == "" {
				rewrite = "/"
			}
			if rewrite != "/" && !strings.HasPrefix(r.URL.Path, rewrite) {
				continue
			}
			return route.Tag, strings.TrimPrefix(r.URL.Path, rewrite), true
		}
	}
	for _, route := range routes {
		if route == nil || !route.Enabled {
			continue
		}
		for _, t := range route.Targets {
			if targetMatchesDest(t, host, origIP, origPort, hasOrig) {
				return route.Tag, r.URL.Path, true
			}
		}
	}
	// Unmapped destination: still capture it as a passthrough hop so the
	// engine and trace UI never see a blind spot.
	return "passthrough", r.URL.Path, true
}

func (p *proxyRuntime) origDstFor(r *http.Request) (net.IP, uint16, bool) {
	if p.origDst == nil || r.Context() == nil {
		return nil, 0, false
	}
	conn, ok := r.Context().Value(connCtxKey{}).(net.Conn)
	if !ok || conn == nil {
		return nil, 0, false
	}
	sc, ok := conn.(interface {
		SyscallConn() (syscallRawConn, error)
	})
	if !ok {
		return nil, 0, false
	}
	raw, err := sc.SyscallConn()
	if err != nil {
		return nil, 0, false
	}
	var cookie uint64
	var sockErr error
	if err := raw.Control(func(fd uintptr) error {
		cookie, sockErr = socketCookie(int(fd))
		return sockErr
	}); err != nil || sockErr != nil || cookie == 0 {
		return nil, 0, false
	}
	return p.origDst.LookupOrigDst(cookie)
}

// syscallRawConn mirrors syscall.RawConn without importing syscall on non-Linux
// builds; *net.TCPConn satisfies SyscallConn() with syscall.RawConn, whose
// Control method has the exact signature below.
type syscallRawConn interface {
	Control(func(fd uintptr) error) error
}

func targetMatchesDest(t Target, host string, origIP net.IP, origPort uint16, hasOrig bool) bool {
	service := strings.ToLower(strings.TrimSuffix(t.Service, "."))
	if host != "" && (host == service || strings.HasPrefix(host, service+".")) {
		return true
	}
	if !hasOrig || origIP == nil {
		return false
	}
	// Resolve the configured target service once and compare with the kernel
	// original destination recorded for this socket.
	ips, err := net.LookupIP(service)
	if err != nil {
		return false
	}
	for _, ip := range ips {
		if ip.Equal(origIP) && (t.Port == 0 || int(origPort) == int(t.Port)) {
			return true
		}
	}
	return false
}

// decodeOrigDstValue parses the flowbpf.OrigDst struct layout {ip u32, port u32}.
func decodeOrigDstValue(b []byte) (net.IP, uint16, bool) {
	if len(b) < 8 {
		return nil, 0, false
	}
	ip := binary.LittleEndian.Uint32(b[0:4])
	port := binary.LittleEndian.Uint32(b[4:8])
	addr := net.IPv4(byte(ip), byte(ip>>8), byte(ip>>16), byte(ip>>24))
	p := uint16(port>>8) | uint16(port&0xff)<<8
	return addr, p, true
}

// decodeOrigDstValue6 parses the flowbpf IPv6 value {ip6[16], port u32}
// written by the cgroup/connect6 program.
func decodeOrigDstValue6(b []byte) (net.IP, uint16, bool) {
	if len(b) < 20 {
		return nil, 0, false
	}
	addr := net.IP(append([]byte(nil), b[0:16]...))
	port := binary.LittleEndian.Uint32(b[16:20])
	p := uint16(port>>8) | uint16(port&0xff)<<8
	return addr, p, true
}

// servePassthrough forwards a transparent request with no matching route to
// its original destination while still emitting request/response trace events.
func (p *proxyRuntime) servePassthrough(w http.ResponseWriter, r *http.Request) {
	host := r.Host
	dest := "http://" + host + r.URL.RequestURI()
	if origIP, origPort, ok := p.origDstFor(r); ok && origIP != nil && origPort != 0 {
		dest = "http://" + net.JoinHostPort(origIP.String(), strconv.Itoa(int(origPort))) + r.URL.RequestURI()
	}
	rawBody, truncated := readCappedBody(r.Body)
	headers := headerMap(r.Header)
	capturedBody, capturedHeaders := ApplyRedaction(string(rawBody), headers)
	event := TraceEvent{
		Phase:         "request",
		Tag:           "passthrough",
		TaskID:        lookupHeader(headers, "taskid"),
		SpanID:        lookupHeader(headers, "spanid"),
		ParentSpanID:  lookupHeader(headers, "parent-spanid"),
		Method:        r.Method,
		Path:          r.URL.Path,
		Body:          capturedBody,
		Headers:       capturedHeaders,
		BodyTruncated: truncated,
		TargetPath:    r.URL.Path,
		Pod:           p.agent.cfg.PodName,
		SourceService: p.agent.serviceName,
		Timestamp:     time.Now(),
	}
	// Only orchestrated hops carry tracing identity; emitting incomplete trace
	// events for direct internal calls would break downstream decision hooks.
	traceable := event.TaskID != "" && event.SpanID != ""
	if traceable {
		p.report(event)
	}
	req, err := http.NewRequestWithContext(r.Context(), r.Method, dest, bytes.NewReader(rawBody))
	if err != nil {
		p.report(responseEvent(event, http.StatusBadGateway))
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	for k, values := range r.Header {
		if strings.EqualFold(k, "x-flow-tag") {
			continue // never leak a stale tag to a direct passthrough destination
		}
		for _, v := range values {
			req.Header.Add(k, v)
		}
	}
	resp, err := p.client.Do(req)
	if err != nil {
		if traceable {
			p.report(responseEvent(event, http.StatusBadGateway))
		}
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	respBody, respTruncated := readCappedBody(resp.Body)
	respCaptured, _ := ApplyRedaction(string(respBody), capturedHeaders)
	if traceable {
		p.report(responseEvent(event, resp.StatusCode, respCaptured, respTruncated || event.BodyTruncated))
	}
	for k, values := range resp.Header {
		for _, v := range values {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = w.Write(respBody)
}
