package main

import (
	"crypto/subtle"
	"encoding/base64"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

// credKind describes what a request presented to authenticate with opencode.
type credKind int

const (
	credNone       credKind = iota // nothing presented
	credInvalid                    // presented something we know is wrong/expired
	credPassword                   // the opencode server password
	credToken                      // a paired session token we've seen accepted
	credUnverified                 // a well-formed session token we haven't verified yet
)

func (k credKind) String() string {
	return [...]string{"none", "invalid", "password", "token", "unverified"}[k]
}

// Session tokens issued by opencode look like "<unix-expiry>.<base64url-mac>".
var tokenRe = regexp.MustCompile(`^([0-9]{9,11})\.[A-Za-z0-9_-]{32,64}$`)

// Pairing codes are short base64url strings.
var codeRe = regexp.MustCompile(`^[A-Za-z0-9_-]{16,64}$`)

// opencode names its session cookie "opencode_session" on default ports and
// "opencode_session_<port>" otherwise.
const sessionCookieName = "opencode_session"

func isSessionCookie(name string) bool {
	return name == sessionCookieName || strings.HasPrefix(name, sessionCookieName+"_")
}

// Auth decides, without contacting the sprite, whether a request is plausibly
// a legitimate opencode client. It learns which session tokens are valid by
// watching opencode's responses, so a sleeping sprite is only woken for
// requests carrying credentials that are known good, or (rate limited) for
// well-formed credentials it hasn't seen yet, e.g. after a gateway restart.
type Auth struct {
	password string

	mu     sync.Mutex
	good   map[string]time.Time // token → expiry
	bad    map[string]time.Time // token → negative cache until
	codes  map[string]time.Time // pairing code minted via the gateway → expiry
	trials map[string]time.Time // unverified secrets allowed to wake recently
}

func NewAuth(password string) *Auth {
	return &Auth{
		password: password,
		good:     map[string]time.Time{},
		bad:      map[string]time.Time{},
		codes:    map[string]time.Time{},
		trials:   map[string]time.Time{},
	}
}

// extract returns the opencode credential carried by a request, if any.
func extractSecret(r *http.Request) string {
	if h := r.Header.Get("Authorization"); h != "" {
		if scheme, val, ok := strings.Cut(h, " "); ok && strings.EqualFold(scheme, "Basic") {
			if dec, err := base64.StdEncoding.DecodeString(strings.TrimSpace(val)); err == nil {
				if user, pass, ok := strings.Cut(string(dec), ":"); ok && user == "opencode" {
					return pass
				}
			}
		}
	}
	for _, c := range r.Cookies() {
		if isSessionCookie(c.Name) && c.Value != "" {
			return c.Value
		}
	}
	return ""
}

func tokenExpiry(tok string) (time.Time, bool) {
	m := tokenRe.FindStringSubmatch(tok)
	if m == nil {
		return time.Time{}, false
	}
	sec, err := strconv.ParseInt(m[1], 10, 64)
	if err != nil {
		return time.Time{}, false
	}
	return time.Unix(sec, 0), true
}

func (a *Auth) Classify(secret string) credKind {
	if secret == "" {
		return credNone
	}
	if subtle.ConstantTimeCompare([]byte(secret), []byte(a.password)) == 1 {
		return credPassword
	}
	exp, ok := tokenExpiry(secret)
	if !ok || time.Now().After(exp) {
		return credInvalid
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if _, ok := a.good[secret]; ok {
		return credToken
	}
	if until, ok := a.bad[secret]; ok && time.Now().Before(until) {
		return credInvalid
	}
	return credUnverified
}

// Learn records opencode's verdict for a token it was shown.
func (a *Auth) Learn(tok string, accepted bool) {
	exp, ok := tokenExpiry(tok)
	if !ok {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if accepted {
		a.good[tok] = exp
		delete(a.bad, tok)
	} else {
		delete(a.good, tok)
		a.bad[tok] = time.Now().Add(time.Hour)
	}
}

// AllowTrial rate limits waking the sprite for unverified secrets: at most
// `max` distinct secrets per `window`; the same secret may retry freely
// within the window.
func (a *Auth) AllowTrial(secret string) bool {
	const max, window = 5, time.Minute
	a.mu.Lock()
	defer a.mu.Unlock()
	now := time.Now()
	for k, t := range a.trials {
		if now.Sub(t) > window {
			delete(a.trials, k)
		}
	}
	if _, ok := a.trials[secret]; ok {
		return true
	}
	if len(a.trials) >= max {
		return false
	}
	a.trials[secret] = now
	return true
}

func (a *Auth) AddCode(code string, ttl time.Duration) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.codes[code] = time.Now().Add(ttl)
}

// ConsumeCode reports whether code was minted by the gateway and is unexpired,
// removing it (codes are single use).
func (a *Auth) ConsumeCode(code string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	now := time.Now()
	for k, exp := range a.codes {
		if now.After(exp) {
			delete(a.codes, k)
		}
	}
	if _, ok := a.codes[code]; ok {
		delete(a.codes, code)
		return true
	}
	return false
}

func (a *Auth) Prune() {
	a.mu.Lock()
	defer a.mu.Unlock()
	now := time.Now()
	for k, exp := range a.good {
		if now.After(exp) {
			delete(a.good, k)
		}
	}
	for k, until := range a.bad {
		if now.After(until) {
			delete(a.bad, k)
		}
	}
}

func (a *Auth) Stats() (good, codes int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.good), len(a.codes)
}
