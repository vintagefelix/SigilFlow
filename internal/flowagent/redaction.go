// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package flowagent

import (
	"regexp"
	"strings"
	"sync"
)

// RedactedValue replaces sensitive JSON field values in captured payloads.
const RedactedValue = "***"

// RedactedHeaderValue replaces sensitive header values.
const RedactedHeaderValue = "[REDACTED]"

// DefaultSensitiveHeaders are masked by default in every captured trace event.
var DefaultSensitiveHeaders = []string{
	"authorization", "cookie", "set-cookie", "x-api-key",
	"proxy-authorization", "x-auth-token",
}

var redactionMu sync.RWMutex
var redactionFields []string
var redactionHeaders = append([]string(nil), DefaultSensitiveHeaders...)
var redactionCaptureBody = true

// SetRedaction configures payload/header masking and body capture globally.
// Empty fields disables body field redaction; headers are always lowercased.
// captureBody=false suppresses body storage while keeping header/timing telemetry.
func SetRedaction(fields, headers []string, captureBody bool) {
	clean := func(list []string) []string {
		out := make([]string, 0, len(list))
		seen := map[string]bool{}
		for _, raw := range list {
			s := strings.ToLower(strings.TrimSpace(raw))
			if s == "" || seen[s] {
				continue
			}
			seen[s] = true
			out = append(out, s)
		}
		return out
	}
	redactionMu.Lock()
	redactionFields = clean(fields)
	redactionHeaders = clean(headers)
	redactionCaptureBody = captureBody
	redactionMu.Unlock()
}

// RedactionConfig returns a snapshot of the active redaction settings.
func RedactionConfig() (fields, headers []string, captureBody bool) {
	redactionMu.RLock()
	defer redactionMu.RUnlock()
	return append([]string(nil), redactionFields...),
		append([]string(nil), redactionHeaders...),
		redactionCaptureBody
}

var fieldRedactionRe sync.Map

// ApplyRedaction masks configured JSON fields and sensitive headers. It is
// idempotent and is applied both in the flow-agent proxy and defensively at
// the collector / PostgreSQL boundary so direct producers cannot bypass it.
func ApplyRedaction(body string, headers map[string]string) (string, map[string]string) {
	fields, sensitive, captureBody := RedactionConfig()
	if !captureBody {
		body = ""
	}
	if body != "" && len(fields) > 0 {
		for _, field := range fields {
			cached, _ := fieldRedactionRe.LoadOrStore(field, regexp.MustCompile(
				`"`+regexp.QuoteMeta(field)+`"\s*:\s*(?:"(?:[^"\\]|\\.)*"|-?[0-9]+(?:\.[0-9]+)?)`))
			body = cached.(*regexp.Regexp).ReplaceAllString(body, `"`+field+`":"`+RedactedValue+`"`)
		}
	}
	if len(headers) > 0 {
		masked := make(map[string]string, len(headers))
		blocked := make(map[string]bool, len(sensitive))
		for _, h := range sensitive {
			blocked[h] = true
		}
		for k, v := range headers {
			if blocked[strings.ToLower(k)] {
				masked[k] = RedactedHeaderValue
			} else {
				masked[k] = v
			}
		}
		return body, masked
	}
	return body, headers
}
