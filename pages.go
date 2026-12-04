package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"html/template"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	qrcode "github.com/skip2/go-qrcode"
)

// gatewayAuth requires the opencode password or a paired session token.
// Browsers get a Basic auth prompt (user "opencode").
func (h *handler) gatewayAuth(w http.ResponseWriter, r *http.Request) bool {
	kind := h.g.auth.Classify(extractSecret(r))
	if kind == credPassword || kind == credToken {
		return true
	}
	w.Header().Set("WWW-Authenticate", `Basic realm="opencode gateway (user: opencode)", charset="UTF-8"`)
	writeOpencodeError(w, http.StatusUnauthorized, "UnauthorizedError", "Authentication required (user opencode, password = server password or a paired token)")
	return false
}

func (h *handler) serveGateway(w http.ResponseWriter, r *http.Request) {
	g := h.g
	w.Header().Set("Cache-Control", "no-store")
	switch r.URL.Path {
	case "/_gateway/pair":
		if h.gatewayAuth(w, r) {
			h.pair(w, r)
		}
	case "/_gateway/status":
		if h.gatewayAuth(w, r) {
			writeJSON(w, g.Status(r.Context()))
		}
	case "/_gateway/wake":
		if !h.gatewayAuth(w, r) {
			return
		}
		if _, err := g.EnsureAwake(r.Context()); err != nil {
			h.wakeFailed(w, r, err)
			return
		}
		g.Touch()
		if next := r.URL.Query().Get("next"); strings.HasPrefix(next, "/") && !strings.HasPrefix(next, "//") {
			http.Redirect(w, r, next, http.StatusSeeOther)
			return
		}
		writeJSON(w, g.Status(r.Context()))
	case "/_gateway/sleep":
		if !h.gatewayAuth(w, r) {
			return
		}
		if r.Method != http.MethodPost {
			http.Error(w, "use POST", http.StatusMethodNotAllowed)
			return
		}
		g.Sleep("requested")
		writeJSON(w, g.Status(r.Context()))
	default:
		http.NotFound(w, r)
	}
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	enc.Encode(v)
}

type pairResult struct {
	Link      string    `json:"link"`
	Code      string    `json:"code"`
	ExpiresIn int       `json:"expires_in"`
	ExpiresAt time.Time `json:"expires_at"`
	Server    string    `json:"server"`
}

// pair wakes the sprite, asks opencode for a one-time pairing code (what
// `opencode pair --url <PUBLIC_URL>` does), and returns the link.
func (h *handler) pair(w http.ResponseWriter, r *http.Request) {
	g := h.g
	actx, err := g.EnsureAwake(r.Context())
	if err != nil {
		h.wakeFailed(w, r, err)
		return
	}
	done := g.Begin()
	defer done()

	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	stop := context.AfterFunc(actx, cancel)
	defer stop()
	req, _ := g.upstreamRequest(ctx, http.MethodPost, "/api/pair", nil)
	resp, err := g.client.Do(req)
	if err != nil {
		h.wakeFailed(w, r, err)
		return
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	var pc struct {
		Code      string `json:"code"`
		ExpiresIn int    `json:"expires_in"`
	}
	if resp.StatusCode != http.StatusOK || json.Unmarshal(body, &pc) != nil || pc.Code == "" {
		g.log.Error("pair failed", "status", resp.StatusCode, "body", tail(string(body), 300))
		writeOpencodeError(w, http.StatusBadGateway, "BadGateway", "opencode did not return a pairing code")
		return
	}
	if pc.ExpiresIn <= 0 {
		pc.ExpiresIn = 300
	}
	g.auth.AddCode(pc.Code, time.Duration(pc.ExpiresIn)*time.Second)
	res := pairResult{
		Link:      g.cfg.PublicURL + "/auth/connect/" + url.PathEscape(pc.Code),
		Code:      pc.Code,
		ExpiresIn: pc.ExpiresIn,
		ExpiresAt: time.Now().Add(time.Duration(pc.ExpiresIn) * time.Second).UTC(),
		Server:    g.cfg.PublicURL,
	}
	g.log.Info("pairing code issued", "expires_in", pc.ExpiresIn)

	accept := r.Header.Get("Accept")
	switch {
	case r.URL.Query().Get("format") == "json" || (strings.Contains(accept, "application/json") && !strings.Contains(accept, "text/html")):
		writeJSON(w, res)
	case strings.Contains(accept, "text/html"):
		png, _ := qrcode.Encode(res.Link, qrcode.Medium, 320)
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		pairTmpl.Execute(w, map[string]any{
			"R":   res,
			"QR":  template.URL("data:image/png;base64," + base64.StdEncoding.EncodeToString(png)),
			"Exp": res.ExpiresAt.Unix(),
		})
	default:
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		qr, _ := qrcode.New(res.Link, qrcode.Low)
		fmt.Fprintf(w, "\n  Open a link to connect. Links work once and expire in %d minutes.\n\n  %s\n\n", res.ExpiresIn/60, res.Link)
		if qr != nil {
			io.WriteString(w, indent(qr.ToSmallString(false), "  "))
		}
		fmt.Fprintf(w, "\n  CLI: OPENCODE_PASSWORD=<password-or-token> opencode --server %s\n", res.Server)
		fmt.Fprintf(w, "  Token for the CLI: curl -s -H 'Accept: application/json' %s\n\n", res.Link)
	}
}

func indent(s, prefix string) string {
	lines := strings.Split(strings.TrimRight(s, "\n"), "\n")
	for i, l := range lines {
		lines[i] = prefix + l
	}
	return strings.Join(lines, "\n") + "\n"
}

func (h *handler) landing(w http.ResponseWriter, _ *http.Request) {
	_, awake := h.g.Awake()
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	landingTmpl.Execute(w, map[string]any{"Awake": awake, "Sprite": h.g.cfg.SpriteName})
}

const pageCSS = `
:root{--bg:#f6f6f4;--fg:#1b1b1a;--muted:#6b6b66;--card:#fff;--line:#e3e3de;--accent:#2b6cb0}
@media (prefers-color-scheme:dark){:root{--bg:#141413;--fg:#ecece8;--muted:#9a9a93;--card:#1e1e1c;--line:#2e2e2b;--accent:#7fb2ec}}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--fg);font:15px/1.5 system-ui,-apple-system,Segoe UI,sans-serif}
main{max-width:520px;margin:0 auto;padding:40px 16px}
.card{background:var(--card);border:1px solid var(--line);border-radius:12px;padding:24px}
h1{font-size:20px;margin:0 0 6px}p{margin:8px 0;color:var(--muted)}
a.btn{display:inline-block;margin:12px 8px 0 0;padding:9px 14px;border-radius:8px;background:var(--accent);color:var(--bg);text-decoration:none;font-weight:600}
a.link{color:var(--accent);word-break:break-all}
code,pre{font:13px ui-monospace,SFMono-Regular,Menlo,monospace}
pre{background:var(--bg);border:1px solid var(--line);border-radius:8px;padding:10px;overflow-x:auto;white-space:pre-wrap;word-break:break-all}
img.qr{display:block;width:100%;max-width:280px;margin:16px auto;border-radius:8px;background:#fff;padding:8px}
`

var landingTmpl = template.Must(template.New("landing").Parse(`<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>opencode on Sprites</title><style>` + pageCSS + `</style></head>
<body><main><div class="card">
<h1>opencode{{if .Awake}} is running{{else}} is asleep{{end}}</h1>
<p>{{if .Awake}}The opencode sprite is awake.{{else}}The <code>{{.Sprite}}</code> sprite sleeps while nobody uses it and wakes up on the first authenticated request.{{end}}</p>
<p>Pair a browser, the desktop app or the Android app with a one-time link, or sign in with the server password.</p>
<a class="btn" href="/_gateway/pair">Get a pairing link</a>
<a class="btn" href="/_gateway/wake?next=/">Wake &amp; open web UI</a>
</div></main></body></html>`))

var pairTmpl = template.Must(template.New("pair").Parse(`<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Pair opencode</title><style>` + pageCSS + `</style></head>
<body><main><div class="card">
<h1>Pair with opencode</h1>
<p>Scan with the opencode app or open the link. It works once and expires <span id="exp">in {{.R.ExpiresIn}}s</span>.</p>
<img class="qr" src="{{.QR}}" alt="QR code for the pairing link">
<p><a class="link" href="{{.R.Link}}">{{.R.Link}}</a></p>
<p>CLI (server password or a paired token):</p>
<pre>OPENCODE_PASSWORD=… opencode --server {{.R.Server}}</pre>
<a class="btn" href="/_gateway/pair">New link</a>
</div></main>
<script>
const exp={{.Exp}}*1000, el=document.getElementById('exp');
setInterval(()=>{const s=Math.max(0,Math.round((exp-Date.now())/1000));el.textContent=s?('in '+Math.floor(s/60)+'m '+(s%60)+'s'):'— expired, get a new one';},1000);
</script></body></html>`))
