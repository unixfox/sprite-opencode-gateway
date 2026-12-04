// sprite-opencode-gateway exposes an opencode server running in a Fly.io
// Sprite at a stable public URL, waking the sprite on demand for legitimate
// opencode clients (CLI, web UI, desktop and Android apps) and letting it
// sleep when idle.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

func main() {
	level := slog.LevelInfo
	if strings.EqualFold(os.Getenv("LOG_LEVEL"), "debug") {
		level = slog.LevelDebug
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))

	cmd := "serve"
	if len(os.Args) > 1 {
		cmd = os.Args[1]
	}
	if cmd == "-h" || cmd == "--help" || cmd == "help" {
		fmt.Println(usage)
		return
	}

	cfg, err := LoadConfig()
	if err != nil {
		log.Error("config", "err", err)
		os.Exit(2)
	}
	g := NewGateway(cfg, log)

	switch cmd {
	case "setup":
		if g.sprites == nil {
			log.Error("setup needs SPRITES_TOKEN (UPSTREAM_URL mode has nothing to set up)")
			os.Exit(2)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
		defer cancel()
		if err := g.Setup(ctx); err != nil {
			log.Error("setup failed", "err", err)
			os.Exit(1)
		}
		log.Info("setup complete")
	case "serve":
		os.Exit(serve(g, log))
	default:
		fmt.Fprintln(os.Stderr, usage)
		os.Exit(2)
	}
}

func serve(g *Gateway, log *slog.Logger) int {
	cfg := g.cfg
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if cfg.SetupOnStart && g.sprites != nil {
		go func() {
			sctx, cancel := context.WithTimeout(ctx, 15*time.Minute)
			defer cancel()
			if err := g.Setup(sctx); err != nil {
				log.Error("initial setup failed (will retry on wake)", "err", err)
				return
			}
			log.Info("sprite setup verified")
		}()
	}
	go func() {
		t := time.NewTicker(10 * time.Minute)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				g.auth.Prune()
			}
		}
	}()

	srv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           g.Handler(),
		ReadHeaderTimeout: 30 * time.Second,
	}
	errCh := make(chan error, 1)
	go func() { errCh <- srv.ListenAndServe() }()
	log.Info("listening", "addr", cfg.ListenAddr, "public_url", cfg.PublicURL, "sprite", cfg.SpriteName,
		"idle_timeout", cfg.IdleTimeout, "direct_upstream", cfg.UpstreamURL)

	select {
	case err := <-errCh:
		log.Error("server", "err", err)
		return 1
	case <-ctx.Done():
	}
	log.Info("shutting down")
	sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	g.Sleep("shutdown")
	if err := srv.Shutdown(sctx); err != nil && !errors.Is(err, context.DeadlineExceeded) {
		log.Warn("shutdown", "err", err)
	}
	return 0
}

const usage = `sprite-opencode-gateway [serve|setup]

  serve   (default) run the gateway
  setup   create the sprite, install opencode and its service, then exit

Environment:
  PUBLIC_URL             public https URL of the gateway (required)
  OPENCODE_PASSWORD      opencode server password (or OPENCODE_PASSWORD_FILE)
  SPRITES_TOKEN          Sprites API token (or SPRITES_TOKEN_FILE)
  SPRITE_NAME            sprite name (default opencode)
  SPRITE_SERVICE         sprite service name (default opencode)
  OPENCODE_VERSION       opencode version installed in the sprite (default 2.4.1)
  OPENCODE_PORT          opencode port inside the sprite (default 8080)
  OPENCODE_DIR           working directory of opencode serve (default /home/sprite)
  OPENCODE_SERVICE_ENV_* extra env for the opencode service (prefix stripped)
  CORS_ORIGINS           extra allowed origins, comma separated
  IDLE_TIMEOUT           sleep after this long without activity (default 10m)
  WAKE_TIMEOUT           max time to wait for opencode to answer (default 2m)
  BUSY_POLL_INTERVAL     busy-session poll interval while awake (default 20s)
  SETUP_ON_START         verify sprite setup at startup (default true)
  STOP_SERVICE_ON_SLEEP  also stop the opencode service on sleep (default false)
  LISTEN_ADDR            listen address (default :8080)
  UPSTREAM_URL           proxy to a plain opencode server instead (testing)
  LOG_LEVEL              debug for verbose logs`
