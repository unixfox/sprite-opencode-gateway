package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

type gwState string

const (
	stateAsleep gwState = "asleep"
	stateWaking gwState = "waking"
	stateAwake  gwState = "awake"
)

// upstreamHost is a placeholder: every upstream connection is dialed through
// Gateway.dial regardless of the address in the request URL.
const upstreamHost = "opencode.upstream"

// wakeSignal is sent to parked event streams when the sprite wakes. Each
// stream calls done() once it has re-attached (or failed to), so the request
// that triggered the wake is only forwarded after event streams are listening.
type wakeSignal struct {
	ctx  context.Context
	done func()
}

type parkedStream struct {
	ch chan wakeSignal
}

// Gateway owns the sprite lifecycle: it wakes the sprite on demand, keeps it
// running while opencode is in use, and lets it go back to sleep when idle.
type Gateway struct {
	cfg     *Config
	log     *slog.Logger
	sprites *SpritesClient
	auth    *Auth

	transport *http.Transport
	client    *http.Client // upstream client with password auth for internal calls

	mu           sync.Mutex
	state        gwState
	awakeCtx     context.Context
	awakeCancel  context.CancelFunc
	wakeDone     chan struct{}
	wakeErr      error
	awakeSince   time.Time
	lastActivity time.Time
	inflight     int
	busy         bool
	parked       map[*parkedStream]struct{}
	setupMu      sync.Mutex

	infoMu   sync.Mutex
	infoBody []byte // last /api/info response, served to heartbeats while asleep
	infoType string
}

func (g *Gateway) setCachedInfo(body []byte, contentType string) {
	if contentType == "" {
		contentType = "application/json"
	}
	g.infoMu.Lock()
	g.infoBody, g.infoType = body, contentType
	g.infoMu.Unlock()
}

func (g *Gateway) cachedInfo() ([]byte, string, bool) {
	g.infoMu.Lock()
	defer g.infoMu.Unlock()
	return g.infoBody, g.infoType, len(g.infoBody) > 0
}

func NewGateway(cfg *Config, log *slog.Logger) *Gateway {
	g := &Gateway{
		cfg:    cfg,
		log:    log,
		auth:   NewAuth(cfg.OpencodePassword),
		state:  stateAsleep,
		parked: map[*parkedStream]struct{}{},
	}
	if cfg.UpstreamURL == "" {
		g.sprites = NewSpritesClient(cfg.SpritesAPI, cfg.SpritesToken, cfg.SpriteName)
	}
	g.transport = &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return g.dial(ctx)
		},
		MaxIdleConns:        32,
		MaxIdleConnsPerHost: 32,
		// opencode closes idle keep-alive connections after 5s, but the
		// Sprites tunnel does not propagate that close: a pooled connection
		// older than that is dead and a request on it would hang. Drop idle
		// tunnels well before. (Short-lived tunnels also let the sprite pause.)
		IdleConnTimeout:       3 * time.Second,
		ResponseHeaderTimeout: 0,
		ExpectContinueTimeout: time.Second,
		DisableCompression:    true,
	}
	g.client = &http.Client{Transport: g.transport, Timeout: 30 * time.Second}
	return g
}

func (g *Gateway) dial(ctx context.Context) (net.Conn, error) {
	if g.cfg.UpstreamURL != "" {
		u, err := url.Parse(g.cfg.UpstreamURL)
		if err != nil {
			return nil, err
		}
		var d net.Dialer
		return d.DialContext(ctx, "tcp", u.Host)
	}
	dctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	return g.sprites.DialPort(dctx, "localhost", g.cfg.OpencodePort)
}

// upstreamRequest builds an internal request to opencode authenticated with
// the server password.
func (g *Gateway) upstreamRequest(ctx context.Context, method, path string, body io.Reader) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, "http://"+upstreamHost+path, body)
	if err != nil {
		return nil, err
	}
	req.SetBasicAuth("opencode", g.cfg.OpencodePassword)
	req.Header.Set("Accept", "application/json")
	return req, nil
}

// ---- activity tracking ----

// Begin marks the start of a user request that counts as activity.
func (g *Gateway) Begin() func() {
	g.mu.Lock()
	g.inflight++
	g.lastActivity = time.Now()
	g.mu.Unlock()
	return func() {
		g.mu.Lock()
		g.inflight--
		g.lastActivity = time.Now()
		g.mu.Unlock()
	}
}

func (g *Gateway) Touch() {
	g.mu.Lock()
	g.lastActivity = time.Now()
	g.mu.Unlock()
}

func (g *Gateway) Awake() (context.Context, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.awakeCtx, g.state == stateAwake
}

// ---- wake ----

// EnsureAwake wakes the sprite if needed and returns a context that is
// cancelled when the gateway puts the sprite back to sleep.
func (g *Gateway) EnsureAwake(ctx context.Context) (context.Context, error) {
	g.mu.Lock()
	if g.state == stateAwake {
		actx := g.awakeCtx
		g.mu.Unlock()
		return actx, nil
	}
	if g.state == stateAsleep {
		g.state = stateWaking
		g.wakeDone = make(chan struct{})
		g.wakeErr = nil
		go g.doWake()
	}
	done := g.wakeDone
	g.mu.Unlock()

	select {
	case <-done:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.state == stateAwake {
		return g.awakeCtx, nil
	}
	if g.wakeErr != nil {
		return nil, g.wakeErr
	}
	return nil, errors.New("sprite went back to sleep while waking")
}

func (g *Gateway) doWake() {
	start := time.Now()
	g.log.Info("waking sprite")
	ctx, cancel := context.WithTimeout(context.Background(), g.cfg.WakeTimeout)
	defer cancel()
	err := g.bringUp(ctx)

	g.mu.Lock()
	if err != nil {
		g.state = stateAsleep
		g.wakeErr = err
		close(g.wakeDone)
		g.mu.Unlock()
		g.log.Error("wake failed", "err", err, "after", time.Since(start).Round(time.Millisecond))
		return
	}
	g.state = stateAwake
	g.awakeCtx, g.awakeCancel = context.WithCancel(context.Background())
	g.awakeSince = time.Now()
	g.lastActivity = time.Now()
	actx := g.awakeCtx
	// Re-attach parked event streams before releasing the waiting requests so
	// clients see the events those requests generate. Signals are sent under
	// the lock (channels are buffered) so Unpark always observes them.
	var wg sync.WaitGroup
	nparked := len(g.parked)
	for p := range g.parked {
		wg.Add(1)
		var once sync.Once
		p.ch <- wakeSignal{ctx: actx, done: func() { once.Do(wg.Done) }}
	}
	clear(g.parked)
	done := g.wakeDone
	g.mu.Unlock()

	go g.keeper(actx)
	go g.monitor(actx)

	waitTimeout(&wg, 5*time.Second)
	close(done)
	g.log.Info("sprite awake", "took", time.Since(start).Round(time.Millisecond), "reattached_streams", nparked)
}

func waitTimeout(wg *sync.WaitGroup, d time.Duration) {
	ch := make(chan struct{})
	go func() { wg.Wait(); close(ch) }()
	select {
	case <-ch:
	case <-time.After(d):
	}
}

// bringUp makes sure opencode answers inside the sprite, starting or
// (re)configuring the service when it doesn't.
func (g *Gateway) bringUp(ctx context.Context) error {
	backoff := 300 * time.Millisecond
	var lastErr error
	for attempt := 0; ; attempt++ {
		err := g.health(ctx)
		if err == nil {
			return nil
		}
		lastErr = err
		g.log.Debug("health check failed", "attempt", attempt, "err", err)
		if g.sprites != nil && (attempt == 1 || attempt%8 == 7) {
			if err := g.ensureService(ctx); err != nil {
				g.log.Warn("ensure service", "err", err)
				lastErr = err
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("opencode did not become healthy: %w", lastErr)
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 3*time.Second)
	}
}

func (g *Gateway) health(ctx context.Context) error {
	hctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	req, err := g.upstreamRequest(hctx, http.MethodGet, "/api/info", nil)
	if err != nil {
		return err
	}
	resp, err := g.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode == http.StatusOK && len(body) > 0 {
		g.setCachedInfo(body, resp.Header.Get("Content-Type"))
	}
	if resp.StatusCode == http.StatusUnauthorized {
		return errors.New("opencode rejected the gateway password (service config out of date?)")
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("opencode /api/info: HTTP %d", resp.StatusCode)
	}
	return nil
}

// ---- keep awake / idle ----

// keeper holds an event stream open while awake. The open connection is what
// keeps the sprite from pausing, independent of any client being connected.
func (g *Gateway) keeper(actx context.Context) {
	for actx.Err() == nil {
		req, err := g.upstreamRequest(actx, http.MethodGet, "/api/event", nil)
		if err != nil {
			return
		}
		req.Header.Set("Accept", "text/event-stream")
		started := time.Now()
		resp, err := g.transport.RoundTrip(req)
		if err == nil {
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}
		if actx.Err() != nil {
			return
		}
		// Long-lived tunnels are cut periodically (~5 min); that's expected.
		if time.Since(started) > time.Minute {
			g.log.Debug("keeper stream ended, reconnecting", "err", err, "lasted", time.Since(started).Round(time.Second))
		} else {
			g.log.Warn("keeper stream ended quickly, reconnecting", "err", err)
		}
		select {
		case <-actx.Done():
			return
		case <-time.After(2 * time.Second):
		}
	}
}

// monitor polls opencode for busy sessions and puts the sprite to sleep once
// there is neither user activity nor running work for IdleTimeout.
func (g *Gateway) monitor(actx context.Context) {
	tick := time.NewTicker(g.cfg.BusyPollInterval)
	defer tick.Stop()
	fails := 0
	for {
		select {
		case <-actx.Done():
			return
		case <-tick.C:
		}
		busy, err := g.activeSessions(actx)
		if actx.Err() != nil {
			return
		}
		if err != nil {
			fails++
			g.log.Warn("busy poll failed", "err", err, "consecutive", fails)
			if fails >= 3 {
				g.log.Warn("opencode unreachable, marking asleep so the next request re-wakes it")
				g.Sleep("unhealthy")
				return
			}
			continue
		}
		fails = 0

		g.mu.Lock()
		if busy > 0 {
			g.lastActivity = time.Now()
		}
		g.busy = busy > 0
		idleFor := time.Since(g.lastActivity)
		idle := g.inflight == 0 && busy == 0 && idleFor >= g.cfg.IdleTimeout
		g.mu.Unlock()
		if idle {
			g.Sleep(fmt.Sprintf("idle for %s", idleFor.Round(time.Second)))
			return
		}
	}
}

// activeSessions returns how many sessions opencode is currently running.
func (g *Gateway) activeSessions(ctx context.Context) (int, error) {
	req, err := g.upstreamRequest(ctx, http.MethodGet, "/api/session/active", nil)
	if err != nil {
		return 0, err
	}
	resp, err := g.client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	var out struct {
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return 0, err
	}
	var asMap map[string]json.RawMessage
	if json.Unmarshal(out.Data, &asMap) == nil {
		return len(asMap), nil
	}
	var asList []json.RawMessage
	if json.Unmarshal(out.Data, &asList) == nil {
		return len(asList), nil
	}
	return 0, nil
}

// Sleep drops every upstream connection so the sprite can pause. Client event
// streams stay open (parked) and re-attach on the next wake.
func (g *Gateway) Sleep(reason string) {
	g.mu.Lock()
	if g.state != stateAwake {
		g.mu.Unlock()
		return
	}
	g.state = stateAsleep
	g.busy = false
	g.awakeCancel()
	awakeFor := time.Since(g.awakeSince)
	g.mu.Unlock()

	g.transport.CloseIdleConnections()
	g.log.Info("sprite going to sleep", "reason", reason, "awake_for", awakeFor.Round(time.Second))
	if g.cfg.StopServiceOnSleep && g.sprites != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := g.sprites.StopService(ctx, g.cfg.ServiceName); err != nil {
			g.log.Warn("stop service", "err", err)
		}
	}
}

// Park registers an event stream that should resume once the sprite wakes.
// If the sprite is already awake it returns immediately.
func (g *Gateway) Park() (*parkedStream, *wakeSignal) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.state == stateAwake {
		return nil, &wakeSignal{ctx: g.awakeCtx, done: func() {}}
	}
	p := &parkedStream{ch: make(chan wakeSignal, 1)}
	g.parked[p] = struct{}{}
	return p, nil
}

func (g *Gateway) Unpark(p *parkedStream) {
	g.mu.Lock()
	delete(g.parked, p)
	g.mu.Unlock()
	// A wake signal may already be queued; release its waiter.
	select {
	case sig := <-p.ch:
		sig.done()
	default:
	}
}

type Status struct {
	State          gwState `json:"state"`
	Sprite         string  `json:"sprite"`
	SpriteStatus   string  `json:"sprite_status,omitempty"`
	AwakeSince     string  `json:"awake_since,omitempty"`
	LastActivity   string  `json:"last_activity,omitempty"`
	IdleTimeout    string  `json:"idle_timeout"`
	Busy           bool    `json:"busy"`
	Inflight       int     `json:"inflight"`
	ParkedStreams  int     `json:"parked_streams"`
	KnownTokens    int     `json:"known_tokens"`
	PendingCodes   int     `json:"pending_pair_codes"`
	LastWakeError  string  `json:"last_wake_error,omitempty"`
}

func (g *Gateway) Status(ctx context.Context) Status {
	g.mu.Lock()
	s := Status{
		State:         g.state,
		Sprite:        g.cfg.SpriteName,
		IdleTimeout:   g.cfg.IdleTimeout.String(),
		Busy:          g.busy,
		Inflight:      g.inflight,
		ParkedStreams: len(g.parked),
	}
	if g.state == stateAwake {
		s.AwakeSince = g.awakeSince.UTC().Format(time.RFC3339)
	}
	if !g.lastActivity.IsZero() {
		s.LastActivity = g.lastActivity.UTC().Format(time.RFC3339)
	}
	if g.wakeErr != nil {
		s.LastWakeError = g.wakeErr.Error()
	}
	g.mu.Unlock()
	s.KnownTokens, s.PendingCodes = g.auth.Stats()
	if g.sprites != nil {
		if sp, err := g.sprites.GetSprite(ctx); err == nil {
			s.SpriteStatus = sp.Status
		}
	}
	return s
}

// ---- provisioning ----

func (g *Gateway) desiredService() *Service {
	envs := map[string]string{"OPENCODE_SERVER_PASSWORD": g.cfg.OpencodePassword}
	maps.Copy(envs, g.cfg.OpencodeEnv)
	args := []string{"serve", "--hostname", "0.0.0.0", "--port", strconv.Itoa(g.cfg.OpencodePort)}
	for _, o := range g.cfg.CORSOrigins {
		args = append(args, "--cors", o)
	}
	return &Service{
		Cmd:      g.opencodeBin(),
		Args:     args,
		Dir:      g.cfg.OpencodeDir,
		Env:      envs,
		HTTPPort: g.cfg.OpencodePort,
	}
}

func (g *Gateway) opencodeBin() string { return "/home/sprite/.opencode/bin/opencode" }

func serviceMatches(have, want *Service) bool {
	return have.Cmd == want.Cmd &&
		slices.Equal(have.Args, want.Args) &&
		have.Dir == want.Dir &&
		have.HTTPPort == want.HTTPPort &&
		maps.Equal(have.Env, want.Env)
}

// ensureService starts the opencode service, provisioning it if missing or
// out of date.
func (g *Gateway) ensureService(ctx context.Context) error {
	svc, err := g.sprites.GetService(ctx, g.cfg.ServiceName)
	if errors.Is(err, errNotFound) || (err == nil && !serviceMatches(svc, g.desiredService())) {
		return g.Setup(ctx)
	}
	if err != nil {
		return err
	}
	status := ""
	if svc.State != nil {
		status = svc.State.Status
	}
	if status == "running" || status == "starting" {
		return nil
	}
	g.log.Info("starting opencode service", "was", status)
	return g.sprites.StartService(ctx, g.cfg.ServiceName)
}

// Setup creates the sprite if needed, installs the pinned opencode version,
// and creates/updates the opencode service. It is idempotent.
func (g *Gateway) Setup(ctx context.Context) error {
	g.setupMu.Lock()
	defer g.setupMu.Unlock()

	if _, err := g.sprites.GetSprite(ctx); errors.Is(err, errNotFound) {
		g.log.Info("creating sprite", "name", g.cfg.SpriteName)
		if err := g.sprites.CreateSprite(ctx); err != nil {
			return fmt.Errorf("create sprite: %w", err)
		}
	} else if err != nil {
		return fmt.Errorf("get sprite: %w", err)
	}

	want := "v" + strings.TrimPrefix(g.cfg.OpencodeVersion, "v")
	res, err := g.sprites.Exec(ctx, []string{g.opencodeBin(), "--version"}, nil, "")
	have := ""
	if err == nil && res.ExitCode == 0 {
		have = strings.TrimSpace(res.Stdout)
	}
	if !strings.Contains(have, want) {
		g.log.Info("installing opencode", "version", g.cfg.OpencodeVersion, "found", have)
		script := fmt.Sprintf("curl -fsSL https://opencode.ai/v2/install | bash -s -- --version %s --no-modify-path", strings.TrimPrefix(g.cfg.OpencodeVersion, "v"))
		res, err := g.sprites.Exec(ctx, []string{"bash", "-c", script}, nil, "/home/sprite")
		if err != nil {
			return fmt.Errorf("install opencode: %w", err)
		}
		if res.ExitCode != 0 {
			return fmt.Errorf("install opencode: exit %d: %s", res.ExitCode, tail(res.Stderr+res.Stdout, 500))
		}
	}

	desired := g.desiredService()
	svc, err := g.sprites.GetService(ctx, g.cfg.ServiceName)
	if err == nil && serviceMatches(svc, desired) {
		if svc.State == nil || (svc.State.Status != "running" && svc.State.Status != "starting") {
			return g.sprites.StartService(ctx, g.cfg.ServiceName)
		}
		return nil
	}
	if err != nil && !errors.Is(err, errNotFound) {
		return fmt.Errorf("get service: %w", err)
	}
	if err == nil {
		// Replace the service so the new definition takes effect.
		g.log.Info("updating opencode service definition")
		_ = g.sprites.StopService(ctx, g.cfg.ServiceName)
	} else {
		g.log.Info("creating opencode service")
	}
	if err := g.sprites.PutService(ctx, g.cfg.ServiceName, desired); err != nil {
		return fmt.Errorf("put service: %w", err)
	}
	svc, err = g.sprites.GetService(ctx, g.cfg.ServiceName)
	if err == nil && svc.State != nil && svc.State.Status != "running" && svc.State.Status != "starting" {
		return g.sprites.StartService(ctx, g.cfg.ServiceName)
	}
	return nil
}

func tail(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return "…" + s[len(s)-n:]
}
