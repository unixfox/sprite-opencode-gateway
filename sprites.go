package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/coder/websocket"
)

var errNotFound = errors.New("not found")

// SpritesClient talks to the Sprites REST + websocket API for a single sprite.
type SpritesClient struct {
	base  string // e.g. https://api.sprites.dev
	token string
	name  string
	http  *http.Client
}

func NewSpritesClient(base, token, name string) *SpritesClient {
	return &SpritesClient{
		base:  strings.TrimRight(base, "/"),
		token: token,
		name:  name,
		http:  &http.Client{Timeout: 120 * time.Second},
	}
}

func (c *SpritesClient) spritePath(suffix string) string {
	return "/v1/sprites/" + url.PathEscape(c.name) + suffix
}

func (c *SpritesClient) authHeader() http.Header {
	h := http.Header{}
	h.Set("Authorization", "Bearer "+c.token)
	return h
}

// do performs a JSON request. Non-2xx responses become errors (404 → errNotFound).
// The raw body is returned so callers can parse NDJSON streams.
func (c *SpritesClient) do(ctx context.Context, method, path string, body any) ([]byte, error) {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, rd)
	if err != nil {
		return nil, err
	}
	req.Header = c.authHeader()
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == http.StatusNotFound {
		return data, errNotFound
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return data, fmt.Errorf("%s %s: HTTP %d: %s", method, path, resp.StatusCode, strings.TrimSpace(string(data)))
	}
	return data, nil
}

type Sprite struct {
	Name   string `json:"name"`
	Status string `json:"status"`
	URL    string `json:"url"`
}

func (c *SpritesClient) GetSprite(ctx context.Context) (*Sprite, error) {
	data, err := c.do(ctx, http.MethodGet, c.spritePath(""), nil)
	if err != nil {
		return nil, err
	}
	var s Sprite
	return &s, json.Unmarshal(data, &s)
}

func (c *SpritesClient) CreateSprite(ctx context.Context) error {
	_, err := c.do(ctx, http.MethodPost, "/v1/sprites", map[string]any{
		"name":         c.name,
		"url_settings": map[string]string{"auth": "sprite"},
	})
	return err
}

type Service struct {
	Name     string            `json:"name,omitempty"`
	Cmd      string            `json:"cmd"`
	Args     []string          `json:"args"`
	Dir      string            `json:"dir,omitempty"`
	Env      map[string]string `json:"env,omitempty"`
	HTTPPort int               `json:"http_port,omitempty"`
	Needs    []string          `json:"needs,omitempty"`
	State    *ServiceState     `json:"state,omitempty"`
}

type ServiceState struct {
	Status       string `json:"status"`
	Pid          int    `json:"pid"`
	RestartCount int    `json:"restart_count"`
	Error        string `json:"error"`
}

func (c *SpritesClient) GetService(ctx context.Context, name string) (*Service, error) {
	data, err := c.do(ctx, http.MethodGet, c.spritePath("/services/"+url.PathEscape(name)), nil)
	if err != nil {
		return nil, err
	}
	var s Service
	return &s, json.Unmarshal(data, &s)
}

// serviceEvents scans an NDJSON service event stream and returns an error if the
// stream reports a failure.
func serviceEvents(data []byte) error {
	sc := bufio.NewScanner(bytes.NewReader(data))
	sc.Buffer(make([]byte, 1<<20), 8<<20)
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 || line[0] != '{' {
			continue
		}
		var ev struct {
			Type     string `json:"type"`
			Data     string `json:"data"`
			ExitCode *int   `json:"exit_code"`
		}
		if json.Unmarshal(line, &ev) != nil {
			continue
		}
		switch ev.Type {
		case "error":
			return fmt.Errorf("service error: %s", ev.Data)
		case "exit":
			if ev.ExitCode != nil && *ev.ExitCode != 0 {
				return fmt.Errorf("service exited with code %d", *ev.ExitCode)
			}
		}
	}
	return nil
}

func (c *SpritesClient) PutService(ctx context.Context, name string, svc *Service) error {
	data, err := c.do(ctx, http.MethodPut, c.spritePath("/services/"+url.PathEscape(name)+"?duration=3s"), svc)
	if err != nil {
		return err
	}
	return serviceEvents(data)
}

func (c *SpritesClient) StartService(ctx context.Context, name string) error {
	data, err := c.do(ctx, http.MethodPost, c.spritePath("/services/"+url.PathEscape(name)+"/start?duration=3s"), nil)
	if err != nil {
		return err
	}
	return serviceEvents(data)
}

func (c *SpritesClient) StopService(ctx context.Context, name string) error {
	_, err := c.do(ctx, http.MethodPost, c.spritePath("/services/"+url.PathEscape(name)+"/stop"), nil)
	return err
}

func (c *SpritesClient) wsURL(suffix string) string {
	u := c.base + c.spritePath(suffix)
	if rest, ok := strings.CutPrefix(u, "https://"); ok {
		return "wss://" + rest
	}
	return "ws://" + strings.TrimPrefix(u, "http://")
}

// ExecResult is the outcome of a non-interactive command run in the sprite.
type ExecResult struct {
	Stdout   string
	Stderr   string
	ExitCode int
}

// Exec runs a command in the sprite over the exec websocket and waits for it to exit.
func (c *SpritesClient) Exec(ctx context.Context, cmd []string, env []string, dir string) (*ExecResult, error) {
	q := url.Values{}
	for _, a := range cmd {
		q.Add("cmd", a)
	}
	for _, e := range env {
		q.Add("env", e)
	}
	if dir != "" {
		q.Set("dir", dir)
	}
	q.Set("stdin", "false")
	conn, _, err := websocket.Dial(ctx, c.wsURL("/exec")+"?"+q.Encode(), &websocket.DialOptions{HTTPHeader: c.authHeader()})
	if err != nil {
		return nil, fmt.Errorf("exec dial: %w", err)
	}
	defer conn.CloseNow()
	conn.SetReadLimit(64 << 20)

	var stdout, stderr bytes.Buffer
	res := &ExecResult{ExitCode: -1}
	for {
		typ, msg, err := conn.Read(ctx)
		if err != nil {
			if res.ExitCode >= 0 {
				break
			}
			var ce websocket.CloseError
			if errors.As(err, &ce) && ce.Code == websocket.StatusNormalClosure {
				break
			}
			return nil, fmt.Errorf("exec read: %w (stdout=%q stderr=%q)", err, stdout.String(), stderr.String())
		}
		if typ == websocket.MessageText {
			var ev struct {
				Type     string `json:"type"`
				ExitCode int    `json:"exit_code"`
			}
			if json.Unmarshal(msg, &ev) == nil && ev.Type == "exit" {
				res.ExitCode = ev.ExitCode
			}
			continue
		}
		if len(msg) == 0 {
			continue
		}
		switch msg[0] {
		case 1:
			stdout.Write(msg[1:])
		case 2:
			stderr.Write(msg[1:])
		case 3:
			if len(msg) > 1 {
				res.ExitCode = int(msg[1])
			} else {
				res.ExitCode = 0
			}
		}
	}
	res.Stdout, res.Stderr = stdout.String(), stderr.String()
	return res, nil
}

// DialPort opens a raw TCP tunnel to host:port inside the sprite via the
// websocket proxy API. Connecting wakes the sprite if it is paused.
func (c *SpritesClient) DialPort(ctx context.Context, host string, port int) (net.Conn, error) {
	conn, _, err := websocket.Dial(ctx, c.wsURL("/proxy"), &websocket.DialOptions{HTTPHeader: c.authHeader()})
	if err != nil {
		return nil, fmt.Errorf("proxy dial: %w", err)
	}
	conn.SetReadLimit(-1)
	init, _ := json.Marshal(map[string]any{"host": host, "port": port})
	if err := conn.Write(ctx, websocket.MessageText, init); err != nil {
		conn.CloseNow()
		return nil, fmt.Errorf("proxy init: %w", err)
	}
	// The proxy acknowledges with a JSON text frame, e.g.
	// {"status":"connected","target":"10.0.0.1:8080"}, before raw bytes flow.
	typ, msg, err := conn.Read(ctx)
	if err != nil {
		conn.CloseNow()
		return nil, fmt.Errorf("proxy handshake: %w", err)
	}
	if typ != websocket.MessageText {
		conn.CloseNow()
		return nil, fmt.Errorf("proxy handshake: unexpected binary frame")
	}
	var ack struct {
		Status  string `json:"status"`
		Error   string `json:"error"`
		Message string `json:"message"`
	}
	_ = json.Unmarshal(msg, &ack)
	if ack.Status != "connected" {
		conn.CloseNow()
		return nil, fmt.Errorf("proxy handshake: %s", strings.TrimSpace(string(msg)))
	}
	return websocket.NetConn(context.Background(), conn, websocket.MessageBinary), nil
}
