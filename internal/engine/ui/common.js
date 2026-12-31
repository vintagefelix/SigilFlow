/* Author: Felix Wu */
/* Copyright 2026 Felix Wu */
/* SPDX-License-Identifier: Apache-2.0 */

/* Shared top-bar behaviour for all management pages:
   - Advanced dropdown toggle and active-page highlight
   - Optional API credentials (Bearer token + tenant) entered once per browser
     tab and injected into every same-origin /api/v1/* request
   - Fetch-based SSE stream with auth headers (EventSource cannot send them) */
(function () {
  "use strict";

  var TOKEN_KEY = "sigilflow.apiToken";
  var TENANT_KEY = "sigilflow.tenant";
  var nativeFetch = window.fetch;

  function readStore(key) {
    try { return sessionStorage.getItem(key) || ""; } catch (_) { return ""; }
  }
  function writeStore(key, value) {
    try {
      if (value) sessionStorage.setItem(key, value);
      else sessionStorage.removeItem(key);
    } catch (_) {}
  }
  function credentials() {
    return { token: readStore(TOKEN_KEY), tenant: readStore(TENANT_KEY) };
  }
  function mergeHeaders(base) {
    var h = new Headers(base || undefined);
    var creds = credentials();
    if (creds.token && !h.has("Authorization")) h.set("Authorization", "Bearer " + creds.token);
    if (creds.tenant && !h.has("X-SigilFlow-Tenant")) h.set("X-SigilFlow-Tenant", creds.tenant);
    return h;
  }
  function isEngineAPI(input) {
    var raw = typeof input === "string" ? input : (input && input.url) || "";
    try {
      var u = new URL(raw, location.href);
      return u.origin === location.origin && u.pathname.indexOf("/api/v1/") === 0;
    } catch (_) {
      return false;
    }
  }
  function authFailed(status) {
    var btn = document.querySelector(".sf-auth-btn");
    if (btn && (status === 401 || status === 403)) {
      btn.classList.add("warn");
      btn.title = "Authentication failed (HTTP " + status + ") — check API credentials";
    }
  }

  // Inject credentials into every same-origin engine API call, including
  // streaming POSTs and page-specific helpers that build their own headers.
  window.fetch = function (input, init) {
    if (isEngineAPI(input)) {
      init = init || {};
      init.headers = mergeHeaders(init.headers);
      return nativeFetch.call(this, input, init).then(function (resp) {
        authFailed(resp.status);
        return resp;
      });
    }
    return nativeFetch.apply(this, arguments);
  };

  // Drop-in EventSource replacement that can carry auth headers.
  function EventStream(url) {
    this.readyState = 0;
    this.listeners = {};
    this.onopen = null;
    this.onerror = null;
    this._closed = false;
    this._abort = null;
    this._connect(url);
  }
  EventStream.prototype.addEventListener = function (type, fn) {
    (this.listeners[type] = this.listeners[type] || []).push(fn);
  };
  EventStream.prototype.close = function () {
    this._closed = true;
    this.readyState = 2;
    if (this._abort) this._abort.abort();
  };
  EventStream.prototype._connect = function (url) {
    var self = this;
    self._abort = new AbortController();
    window.fetch(url, { cache: "no-store", signal: self._abort.signal }).then(function (resp) {
      if (!resp.ok || !resp.body) throw new Error("HTTP " + resp.status);
      authFailed(resp.status);
      self.readyState = 1;
      self._retry = 0;
      if (self.onopen) self.onopen({});
      var reader = resp.body.getReader();
      var decoder = new TextDecoder();
      var buf = "";
      function pump() {
        return reader.read().then(function (res) {
          if (res.done) throw new Error("stream closed");
          buf += decoder.decode(res.value, { stream: true });
          var idx;
          while ((idx = buf.indexOf("\n\n")) >= 0) {
            var frame = buf.slice(0, idx);
            buf = buf.slice(idx + 2);
            var ev = "message";
            frame.split("\n").forEach(function (line) {
              if (line.indexOf("event:") === 0) ev = line.slice(6).trim();
            });
            var fns = self.listeners[ev];
            if (fns) fns.forEach(function (fn) { fn({ data: "" }); });
          }
          return pump();
        });
      }
      return pump();
    }).catch(function () {
      if (self._closed) return;
      self.readyState = 2;
      if (self.onerror) self.onerror({});
      self._retry = (self._retry || 0) + 1;
      setTimeout(function () {
        if (!self._closed) {
          self.readyState = 0;
          self._connect(url);
        }
      }, 3000);
    });
  };
  window.SigilFlowAuth = {
    credentials: credentials,
    headers: mergeHeaders,
    EventStream: EventStream
  };

  function initNav() {
    var more = document.querySelector(".nav-more");
    if (!more) return;
    var btn = more.querySelector(".nav-more-btn");
    var active = more.querySelector(".nav-menu a.on");
    if (active) {
      btn.classList.add("on");
      btn.setAttribute("aria-current", "page");
    }
    function setOpen(open) {
      more.classList.toggle("open", open);
      btn.setAttribute("aria-expanded", open ? "true" : "false");
    }
    btn.addEventListener("click", function (e) {
      e.stopPropagation();
      setOpen(!more.classList.contains("open"));
    });
    document.addEventListener("click", function (e) {
      if (!more.contains(e.target)) setOpen(false);
    });
    document.addEventListener("keydown", function (e) {
      if (e.key === "Escape") setOpen(false);
    });
  }

  function initAuthControl() {
    var host = document.querySelector(".top-actions") || document.querySelector(".topbar");
    if (!host) return;
    var wrap = document.createElement("div");
    wrap.className = "sf-auth";
    wrap.innerHTML =
      '<button type="button" class="sf-auth-btn" title="API credentials">Auth</button>' +
      '<div class="sf-auth-pop">' +
      '<label>API Token (Bearer)</label>' +
      '<input class="sf-token" type="password" autocomplete="off" placeholder="optional">' +
      '<label>Tenant (X-SigilFlow-Tenant)</label>' +
      '<input class="sf-tenant" type="text" autocomplete="off" placeholder="optional">' +
      '<div class="sf-auth-actions">' +
      '<button type="button" class="sf-save">Save</button>' +
      '<button type="button" class="sf-clear">Clear</button>' +
      '</div>' +
      '<div class="sf-auth-note">Held in this browser tab only; sent to this origin.</div>' +
      '</div>';
    host.appendChild(wrap);

    var btn = wrap.querySelector(".sf-auth-btn");
    var token = wrap.querySelector(".sf-token");
    var tenant = wrap.querySelector(".sf-tenant");
    function refresh() {
      var creds = credentials();
      token.value = creds.token;
      tenant.value = creds.tenant;
      var has = !!(creds.token || creds.tenant);
      btn.classList.toggle("on", has);
      btn.textContent = has ? "Auth •" : "Auth";
      btn.title = has ? "API credentials configured (click to edit)" : "API credentials (optional)";
    }
    function setOpen(open) {
      wrap.classList.toggle("open", open);
      btn.setAttribute("aria-expanded", open ? "true" : "false");
    }
    btn.addEventListener("click", function (e) {
      e.stopPropagation();
      btn.classList.remove("warn");
      setOpen(!wrap.classList.contains("open"));
    });
    wrap.querySelector(".sf-save").addEventListener("click", function () {
      writeStore(TOKEN_KEY, token.value.trim());
      writeStore(TENANT_KEY, tenant.value.trim());
      btn.classList.remove("warn");
      refresh();
      setOpen(false);
    });
    wrap.querySelector(".sf-clear").addEventListener("click", function () {
      writeStore(TOKEN_KEY, "");
      writeStore(TENANT_KEY, "");
      btn.classList.remove("warn");
      refresh();
      setOpen(false);
    });
    document.addEventListener("click", function (e) {
      if (!wrap.contains(e.target)) setOpen(false);
    });
    document.addEventListener("keydown", function (e) {
      if (e.key === "Escape") setOpen(false);
    });
    refresh();
  }

  function init() {
    initNav();
    initAuthControl();
  }
  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", init);
  } else {
    init();
  }
})();
