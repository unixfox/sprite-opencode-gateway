package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"time"
)

type ctxKey int

const reqInfoKey ctxKey = 0

// reqInfo travels with a forwarded request so responses can teach Auth which
// tokens are valid.
type reqInfo struct {
	secret    string
	kind      credKind
	capture   bool // /auth/connect: record the issued session token
	cacheInfo bool // /api/info: remember the response for heartbeats while asleep
}

// Origins opencode's own CORS policy accepts (web app + Tauri desktop/mobile).
var defaultOrigins = []string{
	"https://app.opencode.ai",
	"tauri://localhost",
	"http://tauri.localhost",
	"https://tauri.localhost",
}

type handler struct {
	g     *Gateway
	proxy *httputil.ReverseProxy
}

func (g *Gateway) Handler() http.Handler {
	h := &handler{g: g}
	h.proxy = &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.Out.URL.Scheme = "http"
			pr.Out.URL.Host = upstreamHost
			pr.Out.Host = pr.In.Host
			pr.SetXForwarded()
		},
		Transport:      g.transport,
		FlushInterval:  -1,
		ModifyResponse: h.modifyResponse,
		ErrorHandler:   h.proxyError,
	}
	return h
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	g := h.g
	path := r.URL.Path

	switch {
	case path == "/_gateway/healthz":
		w.Header().Set("Content-Type", "text/plain")
		io.WriteString(w, "ok\n")
		return
	case strings.HasPrefix(path, "/_gateway/"):
		h.serveGateway(w, r)
		return
	}

	h.cors(w, r)

	// CORS preflights carry no credentials. Forward them when awake so
	// opencode answers; otherwise answer locally rather than wake the sprite.
	if r.Method == http.MethodOptions && r.Header.Get("Access-Control-Request-Method") != "" {
		if _, awake := g.Awake(); awake {
			h.forward(w, r, &reqInfo{})
			return
		}
		h.preflight(w, r)
		return
	}

	if code, ok := strings.CutPrefix(path, "/auth/connect/"); ok {
		if !codeRe.MatchString(code) {
			h.notOpencode(w, r)
			return
		}
		_, awake := g.Awake()
		// Codes minted through /_gateway/pair are known; codes minted some
		// other way (e.g. `opencode pair` run inside the sprite) are given a
		// rate-limited chance.
		if !g.auth.ConsumeCode(code) && !awake && !g.auth.AllowTrial("code:"+code) {
			writeOpencodeError(w, http.StatusUnauthorized, "UnauthorizedError", "Invalid or expired pairing code")
			return
		}
		h.forward(w, r, &reqInfo{capture: true})
		return
	}

	secret := extractSecret(r)
	kind := g.auth.Classify(secret)
	info := &reqInfo{secret: secret, kind: kind}
	isAPI := path == "/api" || strings.HasPrefix(path, "/api/")

	switch kind {
	case credPassword, credToken:
		h.forward(w, r, info)
	case credUnverified:
		if _, awake := g.Awake(); awake || g.auth.AllowTrial(secret) {
			h.forward(w, r, info)
			return
		}
		w.Header().Set("Retry-After", "30")
		writeOpencodeError(w, http.StatusServiceUnavailable, "ServiceUnavailable", "Too many unverified credentials; retry later")
	case credInvalid:
		h.unauthorized(w, r, isAPI)
	default: // no credentials
		if isAPI {
			h.unauthorized(w, r, true)
			return
		}
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			h.notOpencode(w, r)
			return
		}
		// Static web UI assets don't need auth in opencode. Serve them when
		// the sprite is already up; never wake it for an anonymous request.
		if _, awake := g.Awake(); awake {
			h.forward(w, r, info)
			return
		}
		if path == "/" || strings.Contains(r.Header.Get("Accept"), "text/html") {
			h.landing(w, r)
			return
		}
		h.notOpencode(w, r)
	}
}

func (h *handler) unauthorized(w http.ResponseWriter, r *http.Request, api bool) {
	if !api && strings.Contains(r.Header.Get("Accept"), "text/html") {
		h.landing(w, r)
		return
	}
	w.Header().Set("WWW-Authenticate", `Basic realm="Secure Area"`)
	writeOpencodeError(w, http.StatusUnauthorized, "UnauthorizedError", "Authentication required")
}

func (h *handler) notOpencode(w http.ResponseWriter, r *http.Request) {
	h.g.log.Debug("ignored non-opencode request", "method", r.Method, "path", r.URL.Path, "remote", r.RemoteAddr)
	http.NotFound(w, r)
}

func writeOpencodeError(w http.ResponseWriter, code int, tag, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(map[string]string{"_tag": tag, "message": msg})
}

// ---- CORS ----

func (h *handler) originAllowed(origin string) bool {
	if origin == "" {
		return false
	}
	if u, err := url.Parse(h.g.cfg.PublicURL); err == nil && origin == u.Scheme+"://"+u.Host {
		return true
	}
	return slices.Contains(defaultOrigins, origin) || slices.Contains(h.g.cfg.CORSOrigins, origin)
}

// cors adds CORS headers so clients can read responses the gateway generates
// itself. Forwarded responses get opencode's own headers (proxied ones win).
func (h *handler) cors(w http.ResponseWriter, r *http.Request) {
	w.Header().Add("Vary", "Origin")
	if o := r.Header.Get("Origin"); h.originAllowed(o) {
		w.Header().Set("Access-Control-Allow-Origin", o)
	}
}

func (h *handler) preflight(w http.ResponseWriter, r *http.Request) {
	w.Header().Add("Vary", "Access-Control-Request-Headers")
	w.Header().Set("Access-Control-Allow-Methods", "GET, HEAD, PUT, PATCH, POST, DELETE")
	w.Header().Set("Access-Control-Max-Age", "86400")
	if hdrs := r.Header.Get("Access-Control-Request-Headers"); hdrs != "" {
		w.Header().Set("Access-Control-Allow-Headers", hdrs)
	}
	w.WriteHeader(http.StatusNoContent)
}

// ---- forwarding ----

func isWebsocket(r *http.Request) bool {
	return strings.EqualFold(r.Header.Get("Upgrade"), "websocket")
}

func isEventStream(r *http.Request) bool {
	return r.Method == http.MethodGet && !isWebsocket(r) &&
		(r.URL.Path == "/api/event" || strings.Contains(r.Header.Get("Accept"), "text/event-stream"))
}

// isHeartbeat matches the health check clients poll periodically (the web UI
// calls GET /api/info every minute). It must neither keep the sprite awake nor
// wake it.
func isHeartbeat(r *http.Request) bool {
	return (r.Method == http.MethodGet || r.Method == http.MethodHead) && r.URL.Path == "/api/info"
}

// serveHeartbeat answers health polls from the last /api/info response while
// the sprite sleeps, and forwards them without counting as activity while it
// is awake.
func (h *handler) serveHeartbeat(w http.ResponseWriter, r *http.Request, info *reqInfo) {
	g := h.g
	if _, awake := g.Awake(); !awake && (info.kind == credPassword || info.kind == credToken) {
		if body, ct, ok := g.cachedInfo(); ok {
			h.cors(w, r)
			w.Header().Set("Content-Type", ct)
			w.Header().Set("Cache-Control", "no-store")
			if r.Method == http.MethodGet {
				w.Write(body)
			}
			return
		}
	}
	if _, err := g.EnsureAwake(r.Context()); err != nil {
		h.wakeFailed(w, r, err)
		return
	}
	info.cacheInfo = r.Method == http.MethodGet
	h.proxy.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), reqInfoKey, info)))
}

func (h *handler) forward(w http.ResponseWriter, r *http.Request, info *reqInfo) {
	g := h.g
	// Drop CORS headers we set for local responses; opencode sets its own.
	w.Header().Del("Access-Control-Allow-Origin")
	w.Header().Del("Vary")

	if isEventStream(r) {
		h.serveEvents(w, r, info)
		return
	}
	if isHeartbeat(r) {
		h.serveHeartbeat(w, r, info)
		return
	}

	actx, err := g.EnsureAwake(r.Context())
	if err != nil {
		h.wakeFailed(w, r, err)
		return
	}
	ctx := context.WithValue(r.Context(), reqInfoKey, info)

	if isWebsocket(r) {
		// Terminals etc.: cut on sleep, client traffic counts as activity.
		g.Touch()
		wctx, cancel := context.WithCancel(ctx)
		stop := context.AfterFunc(actx, cancel)
		defer stop()
		defer cancel()
		h.proxy.ServeHTTP(&activityWriter{ResponseWriter: w, g: g}, r.WithContext(wctx))
		return
	}

	done := g.Begin()
	defer done()
	h.proxy.ServeHTTP(w, r.WithContext(ctx))
}

func (h *handler) wakeFailed(w http.ResponseWriter, r *http.Request, err error) {
	if r.Context().Err() != nil {
		return
	}
	h.g.log.Error("could not wake sprite", "path", r.URL.Path, "err", err)
	h.cors(w, r)
	w.Header().Set("Retry-After", "10")
	writeOpencodeError(w, http.StatusServiceUnavailable, "ServiceUnavailable", "opencode sprite is starting or unavailable: "+err.Error())
}

func (h *handler) learn(req *http.Request, resp *http.Response) {
	info, _ := req.Context().Value(reqInfoKey).(*reqInfo)
	if info == nil {
		return
	}
	if info.kind == credUnverified || info.kind == credToken {
		h.g.auth.Learn(info.secret, resp.StatusCode != http.StatusUnauthorized)
	}
	if info.cacheInfo && resp.StatusCode == http.StatusOK && resp.Body != nil {
		body, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		resp.Body.Close()
		resp.Body = io.NopCloser(bytes.NewReader(body))
		if err == nil {
			h.g.setCachedInfo(body, resp.Header.Get("Content-Type"))
		}
	}
	if !info.capture || resp.StatusCode >= 400 {
		return
	}
	// Redeemed pairing code: browsers get a cookie, apps get {"token": ...}.
	for _, c := range resp.Cookies() {
		if isSessionCookie(c.Name) {
			h.g.auth.Learn(c.Value, true)
		}
	}
	if strings.Contains(resp.Header.Get("Content-Type"), "application/json") && resp.Body != nil {
		body, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		resp.Body.Close()
		resp.Body = io.NopCloser(bytes.NewReader(body))
		if err == nil {
			var out struct {
				Token string `json:"token"`
			}
			if json.Unmarshal(body, &out) == nil && out.Token != "" {
				h.g.auth.Learn(out.Token, true)
			}
		}
	}
	h.g.log.Info("pairing code redeemed", "status", resp.StatusCode)
}

func (h *handler) modifyResponse(resp *http.Response) error {
	h.learn(resp.Request, resp)
	return nil
}

func (h *handler) proxyError(w http.ResponseWriter, r *http.Request, err error) {
	if r.Context().Err() != nil || errors.Is(err, context.Canceled) {
		return
	}
	h.g.log.Warn("upstream error", "method", r.Method, "path", r.URL.Path, "err", err)
	var opErr *net.OpError
	if errors.As(err, &opErr) && opErr.Op == "dial" {
		h.g.Sleep("upstream unreachable")
	}
	writeOpencodeError(w, http.StatusBadGateway, "BadGateway", "opencode upstream error")
}

// activityWriter counts websocket traffic from the client as user activity.
type activityWriter struct {
	http.ResponseWriter
	g *Gateway
}

func (a *activityWriter) Unwrap() http.ResponseWriter { return a.ResponseWriter }

func (a *activityWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, brw, err := http.NewResponseController(a.ResponseWriter).Hijack()
	if err != nil {
		return nil, nil, err
	}
	return &activityConn{Conn: conn, g: a.g}, brw, nil
}

type activityConn struct {
	net.Conn
	g    *Gateway
	last atomic.Int64
}

func (c *activityConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		now := time.Now().Unix()
		if now-c.last.Load() >= 5 {
			c.last.Store(now)
			c.g.Touch()
		}
	}
	return n, err
}

// ---- event streams ----

// serveEvents decouples a client's SSE stream from the upstream one. While
// the sprite sleeps the client connection stays open with heartbeats
// ("parked"); on wake it re-attaches to a fresh upstream stream, so clients
// never notice the sprite pausing.
func (h *handler) serveEvents(w http.ResponseWriter, r *http.Request, info *reqInfo) {
	g := h.g
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	// A client opening a stream is starting to use opencode: wake for it.
	actx, err := g.EnsureAwake(r.Context())
	if err != nil {
		h.wakeFailed(w, r, err)
		return
	}
	g.Touch()

	var sig *wakeSignal
	headersSent := false // response headers written to the client
	connected := false   // client already received opencode's server.connected
	quickDrops := 0      // consecutive upstream streams that ended within seconds
	for {
		resp, cancel, err := h.openUpstreamEvents(r, actx, info)
		if sig != nil {
			sig.done()
			sig = nil
		}
		if err != nil {
			if r.Context().Err() != nil {
				return
			}
			if actx.Err() == nil {
				g.log.Warn("event stream: upstream connect failed", "err", err)
				if !headersSent {
					h.wakeFailed(w, r, err)
				}
				return
			}
			// Went to sleep while connecting: park below.
		} else {
			if resp.StatusCode != http.StatusOK {
				if !headersSent {
					copyHeaders(w.Header(), resp.Header)
					w.WriteHeader(resp.StatusCode)
					io.Copy(w, resp.Body)
				}
				// Otherwise (credentials revoked, …) end the stream so the
				// client reconnects and sees the real error.
				resp.Body.Close()
				cancel()
				return
			}
			if !headersSent {
				copyHeaders(w.Header(), resp.Header)
				w.WriteHeader(http.StatusOK)
				flusher.Flush()
				headersSent = true
			}
			started := time.Now()
			err = pipeEvents(w, flusher, resp.Body, connected)
			resp.Body.Close()
			cancel()
			connected = true
			if r.Context().Err() != nil || errors.Is(err, errClientWrite) {
				return
			}
			if actx.Err() == nil {
				// Upstream dropped while awake. Long-lived tunnels get cut
				// periodically (~5 min), so reconnect transparently. Only if
				// it keeps failing quickly (opencode restarting?) close the
				// client stream so it reconnects and resyncs its state.
				if time.Since(started) < 10*time.Second {
					quickDrops++
				} else {
					quickDrops = 0
				}
				if quickDrops >= 3 {
					g.log.Info("event stream: upstream keeps ending, closing client stream", "err", err)
					return
				}
				g.log.Debug("event stream: upstream ended while awake, reconnecting", "err", err, "lasted", time.Since(started).Round(time.Second))
				select {
				case <-r.Context().Done():
					return
				case <-time.After(300 * time.Millisecond):
				}
				continue
			}
		}

		// Sprite went to sleep: park until it wakes again.
		if !headersSent {
			w.Header().Set("Content-Type", "text/event-stream")
			w.Header().Set("Cache-Control", "no-cache, no-transform")
			w.Header().Set("X-Accel-Buffering", "no")
			w.WriteHeader(http.StatusOK)
			flusher.Flush()
			headersSent = true
		}
		p, s := g.Park()
		if s == nil {
			s = h.parkLoop(r.Context(), w, flusher, p)
			if s == nil {
				return
			}
		}
		sig = s
		actx = s.ctx
	}
}

func (h *handler) parkLoop(ctx context.Context, w http.ResponseWriter, flusher http.Flusher, p *parkedStream) *wakeSignal {
	t := time.NewTicker(15 * time.Second)
	defer t.Stop()
	for {
		select {
		case s := <-p.ch:
			return &s
		case <-ctx.Done():
			h.g.Unpark(p)
			return nil
		case <-t.C:
			if _, err := io.WriteString(w, ": heartbeat\n\n"); err != nil {
				h.g.Unpark(p)
				return nil
			}
			flusher.Flush()
		}
	}
}

func (h *handler) openUpstreamEvents(r *http.Request, actx context.Context, info *reqInfo) (*http.Response, context.CancelFunc, error) {
	ctx, cancel := context.WithCancel(r.Context())
	stop := context.AfterFunc(actx, cancel)
	cleanup := func() { stop(); cancel() }

	out := r.Clone(context.WithValue(ctx, reqInfoKey, info))
	out.RequestURI = ""
	out.URL.Scheme = "http"
	out.URL.Host = upstreamHost
	out.Host = r.Host
	for _, hh := range []string{"Connection", "Keep-Alive", "Proxy-Connection", "Te", "Trailer", "Transfer-Encoding", "Upgrade"} {
		out.Header.Del(hh)
	}
	if ip, _, err := net.SplitHostPort(r.RemoteAddr); err == nil {
		out.Header.Set("X-Forwarded-For", ip)
	}
	// Bound the wait for response headers so a stuck tunnel can't hold the
	// client silently.
	headerTimer := time.AfterFunc(20*time.Second, cancel)
	resp, err := h.g.transport.RoundTrip(out)
	if !headerTimer.Stop() && err == nil {
		resp.Body.Close()
		err = errors.New("timed out waiting for upstream event stream headers")
	}
	if err != nil {
		cleanup()
		return nil, nil, err
	}
	h.learn(out, resp)
	return resp, cleanup, nil
}

var errClientWrite = errors.New("client write failed")

func copyHeaders(dst, src http.Header) {
	for k, vs := range src {
		for _, v := range vs {
			dst.Add(k, v)
		}
	}
}

// pipeEvents copies SSE events from upstream to the client, flushing after
// each event. When the client already got a server.connected event (we are
// resuming after a sleep), the upstream's initial one is dropped: from the
// client's point of view its stream never broke.
func pipeEvents(w io.Writer, flusher http.Flusher, src io.Reader, skipConnected bool) error {
	br := bufio.NewReaderSize(src, 64<<10)
	var event bytes.Buffer
	skipFirst := skipConnected
	for {
		line, err := br.ReadBytes('\n')
		event.Write(line)
		blank := len(bytes.TrimRight(line, "\r\n")) == 0 && len(line) > 0
		if blank || (err != nil && event.Len() > 0) {
			out := event.Bytes()
			drop := false
			if skipFirst && bytes.HasPrefix(out, []byte("data:")) {
				skipFirst = false
				drop = bytes.Contains(out, []byte(`"server.connected"`))
			}
			if !drop {
				if _, werr := w.Write(out); werr != nil {
					return errClientWrite
				}
				flusher.Flush()
			}
			event.Reset()
		}
		if err != nil {
			return err
		}
	}
}
