package main

import (
	"bytes"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestClassify(t *testing.T) {
	a := NewAuth("s3cret")
	future := fmt.Sprintf("%d.%s", time.Now().Add(time.Hour).Unix(), strings.Repeat("A", 43))
	past := fmt.Sprintf("%d.%s", time.Now().Add(-time.Hour).Unix(), strings.Repeat("B", 43))

	cases := map[string]credKind{
		"":         credNone,
		"s3cret":   credPassword,
		"wrong":    credInvalid,
		past:       credInvalid,
		future:     credUnverified,
		"123.abc!": credInvalid,
	}
	for in, want := range cases {
		if got := a.Classify(in); got != want {
			t.Errorf("Classify(%q) = %v, want %v", in, got, want)
		}
	}
	a.Learn(future, true)
	if got := a.Classify(future); got != credToken {
		t.Errorf("learned token = %v, want token", got)
	}
	a.Learn(future, false)
	if got := a.Classify(future); got != credInvalid {
		t.Errorf("rejected token = %v, want invalid", got)
	}
}

func TestCodesAreSingleUse(t *testing.T) {
	a := NewAuth("x")
	a.AddCode("abcdefghijklmnopqrstuv", time.Minute)
	if !a.ConsumeCode("abcdefghijklmnopqrstuv") {
		t.Fatal("first use rejected")
	}
	if a.ConsumeCode("abcdefghijklmnopqrstuv") {
		t.Fatal("second use accepted")
	}
	a.AddCode("expiredexpiredexpired0", -time.Second)
	if a.ConsumeCode("expiredexpiredexpired0") {
		t.Fatal("expired code accepted")
	}
}

func TestAllowTrialLimitsDistinctSecrets(t *testing.T) {
	a := NewAuth("x")
	for i := range 5 {
		if !a.AllowTrial(fmt.Sprint(i)) {
			t.Fatalf("trial %d rejected", i)
		}
	}
	if a.AllowTrial("6") {
		t.Fatal("6th distinct secret allowed")
	}
	if !a.AllowTrial("0") {
		t.Fatal("retry of an allowed secret rejected")
	}
}

func TestExtractSecret(t *testing.T) {
	r := httptest.NewRequest("GET", "/", nil)
	r.SetBasicAuth("opencode", "pw")
	if got := extractSecret(r); got != "pw" {
		t.Errorf("basic: %q", got)
	}
	r = httptest.NewRequest("GET", "/", nil)
	r.SetBasicAuth("admin", "pw")
	if got := extractSecret(r); got != "" {
		t.Errorf("wrong user accepted: %q", got)
	}
	r = httptest.NewRequest("GET", "/", nil)
	r.AddCookie(&http.Cookie{Name: "opencode_session_8080", Value: "tok"})
	if got := extractSecret(r); got != "tok" {
		t.Errorf("cookie: %q", got)
	}
	// Behind https on the default port the cookie has no port suffix.
	r = httptest.NewRequest("GET", "/", nil)
	r.AddCookie(&http.Cookie{Name: "opencode_session", Value: "tok2"})
	if got := extractSecret(r); got != "tok2" {
		t.Errorf("default-port cookie: %q", got)
	}
	r = httptest.NewRequest("GET", "/", nil)
	r.AddCookie(&http.Cookie{Name: "opencode_sessionX", Value: "nope"})
	if got := extractSecret(r); got != "" {
		t.Errorf("unrelated cookie accepted: %q", got)
	}
}

type flushRecorder struct{ bytes.Buffer }

func (*flushRecorder) Flush() {}

func TestPipeEventsSkipsReconnectEvent(t *testing.T) {
	src := "data: {\"type\":\"server.connected\",\"data\":{}}\n\n: heartbeat\n\ndata: {\"type\":\"session.created\"}\n\n"
	var out flushRecorder
	pipeEvents(&out, &out, strings.NewReader(src), true)
	if strings.Contains(out.String(), "server.connected") {
		t.Errorf("server.connected not skipped: %q", out.String())
	}
	if !strings.Contains(out.String(), "session.created") || !strings.Contains(out.String(), ": heartbeat") {
		t.Errorf("events lost: %q", out.String())
	}
	out.Reset()
	pipeEvents(&out, &out, strings.NewReader(src), false)
	if !strings.HasPrefix(out.String(), "data: {\"type\":\"server.connected\"") {
		t.Errorf("first connect should pass server.connected: %q", out.String())
	}
}

// fakeOpencode mimics the bits of the opencode API the gateway relies on.
func fakeOpencode(t *testing.T, password string, busy *atomic.Bool) *httptest.Server {
	t.Helper()
	token := fmt.Sprintf("%d.%s", time.Now().Add(24*time.Hour).Unix(), strings.Repeat("T", 43))
	mux := http.NewServeMux()
	authed := func(r *http.Request) bool {
		_, p, ok := r.BasicAuth()
		if c, err := r.Cookie("opencode_session_8080"); err == nil && c.Value == token {
			return true
		}
		return ok && (p == password || p == token)
	}
	mux.HandleFunc("/api/", func(w http.ResponseWriter, r *http.Request) {
		if !authed(r) {
			w.WriteHeader(401)
			return
		}
		switch r.URL.Path {
		case "/api/info":
			io.WriteString(w, `{"version":"test"}`)
		case "/api/pair":
			io.WriteString(w, `{"code":"PAIRCODEPAIRCODEPAIR00","expires_in":300}`)
		case "/api/session/active":
			if busy.Load() {
				io.WriteString(w, `{"data":{"ses_1":{}}}`)
			} else {
				io.WriteString(w, `{"data":{}}`)
			}
		case "/api/event":
			w.Header().Set("Content-Type", "text/event-stream")
			io.WriteString(w, "data: {\"type\":\"server.connected\",\"data\":{}}\n\n")
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		default:
			io.WriteString(w, `{"data":[]}`)
		}
	})
	mux.HandleFunc("/auth/connect/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"token":"`+token+`"}`)
	})
	return httptest.NewServer(mux)
}

func newTestGateway(t *testing.T, upstream string) (*Gateway, *httptest.Server) {
	t.Helper()
	cfg := &Config{
		PublicURL:        "https://gw.example",
		OpencodePassword: "pw",
		IdleTimeout:      300 * time.Millisecond,
		WakeTimeout:      5 * time.Second,
		BusyPollInterval: 50 * time.Millisecond,
		UpstreamURL:      upstream,
	}
	g := NewGateway(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	srv := httptest.NewServer(g.Handler())
	t.Cleanup(srv.Close)
	return g, srv
}

func get(t *testing.T, url string, mod func(*http.Request)) *http.Response {
	t.Helper()
	req, _ := http.NewRequest("GET", url, nil)
	if mod != nil {
		mod(req)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return resp
}

func TestGatewayLifecycle(t *testing.T) {
	var busy atomic.Bool
	up := fakeOpencode(t, "pw", &busy)
	defer up.Close()
	g, srv := newTestGateway(t, up.URL)

	// Non-opencode and unauthenticated requests never wake.
	if r := get(t, srv.URL+"/wp-login.php", nil); r.StatusCode != 404 {
		t.Errorf("junk: %d", r.StatusCode)
	}
	if r := get(t, srv.URL+"/api/session", nil); r.StatusCode != 401 {
		t.Errorf("no auth: %d", r.StatusCode)
	}
	if _, awake := g.Awake(); awake {
		t.Fatal("woke for unauthenticated traffic")
	}

	// Authenticated request wakes and is proxied.
	if r := get(t, srv.URL+"/api/session", func(r *http.Request) { r.SetBasicAuth("opencode", "pw") }); r.StatusCode != 200 {
		t.Fatalf("authed: %d", r.StatusCode)
	}
	if _, awake := g.Awake(); !awake {
		t.Fatal("not awake after authed request")
	}

	// Busy sessions keep it awake past the idle timeout.
	busy.Store(true)
	time.Sleep(600 * time.Millisecond)
	if _, awake := g.Awake(); !awake {
		t.Fatal("slept while busy")
	}
	busy.Store(false)
	deadline := time.Now().Add(3 * time.Second)
	for {
		if _, awake := g.Awake(); !awake {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("did not sleep when idle")
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestPairingFlow(t *testing.T) {
	var busy atomic.Bool
	up := fakeOpencode(t, "pw", &busy)
	defer up.Close()
	g, srv := newTestGateway(t, up.URL)

	// Unknown codes are rejected while asleep once the trial budget is spent.
	for i := range 6 {
		get(t, fmt.Sprintf("%s/auth/connect/unknowncodeunknown%04d", srv.URL, i), nil)
		g.Sleep("test")
	}

	req, _ := http.NewRequest("GET", srv.URL+"/_gateway/pair?format=json", nil)
	req.SetBasicAuth("opencode", "pw")
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("pair: %v %v", err, resp.StatusCode)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !strings.Contains(string(body), "https://gw.example/auth/connect/PAIRCODEPAIRCODEPAIR00") {
		t.Fatalf("pair body: %s", body)
	}
	g.Sleep("test")

	// The minted code is accepted even while asleep, and the issued token is learned.
	r := get(t, srv.URL+"/auth/connect/PAIRCODEPAIRCODEPAIR00", func(r *http.Request) { r.Header.Set("Accept", "application/json") })
	if r.StatusCode != 200 {
		t.Fatalf("connect: %d", r.StatusCode)
	}
	if good, _ := g.auth.Stats(); good != 1 {
		t.Fatalf("token not learned: %d", good)
	}
}

func TestHeartbeatDoesNotKeepAwakeOrWake(t *testing.T) {
	var busy atomic.Bool
	up := fakeOpencode(t, "pw", &busy)
	defer up.Close()
	g, srv := newTestGateway(t, up.URL)
	auth := func(r *http.Request) { r.SetBasicAuth("opencode", "pw") }

	// First poll wakes (nothing cached yet) and seeds the cache.
	if r := get(t, srv.URL+"/api/info", auth); r.StatusCode != 200 {
		t.Fatalf("info: %d", r.StatusCode)
	}
	// Polling every 100ms must not prevent sleeping after IdleTimeout (300ms).
	deadline := time.Now().Add(3 * time.Second)
	for {
		get(t, srv.URL+"/api/info", auth)
		if _, awake := g.Awake(); !awake {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("heartbeats kept the sprite awake")
		}
		time.Sleep(100 * time.Millisecond)
	}
	// While asleep, heartbeats are answered from cache without waking.
	for range 5 {
		r := get(t, srv.URL+"/api/info", auth)
		if r.StatusCode != 200 {
			t.Fatalf("cached info: %d", r.StatusCode)
		}
	}
	if _, awake := g.Awake(); awake {
		t.Fatal("heartbeat woke the sprite")
	}
	// Unauthenticated heartbeats are still rejected.
	if r := get(t, srv.URL+"/api/info", nil); r.StatusCode != 401 {
		t.Fatalf("anonymous info: %d", r.StatusCode)
	}
}
