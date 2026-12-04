package main

import (
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	ListenAddr string
	PublicURL  string

	SpritesAPI   string
	SpritesToken string
	SpriteName   string
	ServiceName  string

	OpencodePassword string
	OpencodePort     int
	OpencodeVersion  string
	OpencodeDir      string
	OpencodeEnv      map[string]string
	CORSOrigins      []string

	IdleTimeout        time.Duration
	WakeTimeout        time.Duration
	BusyPollInterval   time.Duration
	SetupOnStart       bool
	StopServiceOnSleep bool

	// UpstreamURL bypasses the Sprites API and proxies to a plain opencode
	// server (local testing). Sleep/wake then only affects connections.
	UpstreamURL string
}

func env(key, def string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return def
}

// secretEnv reads KEY, or the file named by KEY_FILE.
func secretEnv(key string) (string, error) {
	if v := os.Getenv(key); v != "" {
		return strings.TrimSpace(v), nil
	}
	if f := os.Getenv(key + "_FILE"); f != "" {
		b, err := os.ReadFile(f)
		if err != nil {
			return "", fmt.Errorf("%s_FILE: %w", key, err)
		}
		return strings.TrimSpace(string(b)), nil
	}
	return "", nil
}

func durationEnv(key string, def time.Duration) (time.Duration, error) {
	v := os.Getenv(key)
	if v == "" {
		return def, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", key, err)
	}
	return d, nil
}

func boolEnv(key string, def bool) bool {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return def
	}
	return b
}

func LoadConfig() (*Config, error) {
	c := &Config{
		ListenAddr:         env("LISTEN_ADDR", ":8080"),
		PublicURL:          strings.TrimRight(env("PUBLIC_URL", ""), "/"),
		SpritesAPI:         env("SPRITES_API", "https://api.sprites.dev"),
		SpriteName:         env("SPRITE_NAME", "opencode"),
		ServiceName:        env("SPRITE_SERVICE", "opencode"),
		OpencodeVersion:    env("OPENCODE_VERSION", "2.4.1"),
		OpencodeDir:        env("OPENCODE_DIR", "/home/sprite"),
		SetupOnStart:       boolEnv("SETUP_ON_START", true),
		StopServiceOnSleep: boolEnv("STOP_SERVICE_ON_SLEEP", false),
		UpstreamURL:        os.Getenv("UPSTREAM_URL"),
		OpencodeEnv:        map[string]string{},
	}
	var err error
	if c.SpritesToken, err = secretEnv("SPRITES_TOKEN"); err != nil {
		return nil, err
	}
	if c.OpencodePassword, err = secretEnv("OPENCODE_PASSWORD"); err != nil {
		return nil, err
	}
	if c.OpencodePort, err = strconv.Atoi(env("OPENCODE_PORT", "8080")); err != nil {
		return nil, fmt.Errorf("OPENCODE_PORT: %w", err)
	}
	if c.IdleTimeout, err = durationEnv("IDLE_TIMEOUT", 10*time.Minute); err != nil {
		return nil, err
	}
	if c.WakeTimeout, err = durationEnv("WAKE_TIMEOUT", 2*time.Minute); err != nil {
		return nil, err
	}
	if c.BusyPollInterval, err = durationEnv("BUSY_POLL_INTERVAL", 20*time.Second); err != nil {
		return nil, err
	}
	for o := range strings.SplitSeq(os.Getenv("CORS_ORIGINS"), ",") {
		if o = strings.TrimSpace(o); o != "" {
			c.CORSOrigins = append(c.CORSOrigins, o)
		}
	}
	// Extra environment for the opencode service in the sprite:
	// OPENCODE_SERVICE_ENV_FOO=bar → FOO=bar.
	for _, kv := range os.Environ() {
		k, v, _ := strings.Cut(kv, "=")
		if name, ok := strings.CutPrefix(k, "OPENCODE_SERVICE_ENV_"); ok && name != "" {
			c.OpencodeEnv[name] = v
		}
	}

	if c.OpencodePassword == "" {
		return nil, fmt.Errorf("OPENCODE_PASSWORD is required")
	}
	if c.UpstreamURL == "" && c.SpritesToken == "" {
		return nil, fmt.Errorf("SPRITES_TOKEN is required (or UPSTREAM_URL for local testing)")
	}
	if c.PublicURL == "" {
		return nil, fmt.Errorf("PUBLIC_URL is required (e.g. https://opencode.example.com)")
	}
	if _, err := url.Parse(c.PublicURL); err != nil {
		return nil, fmt.Errorf("PUBLIC_URL: %w", err)
	}
	return c, nil
}
