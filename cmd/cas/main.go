// CAS — Coordinated Allocation Server for NationStates API quota management.
// See cas_implementation_plan.md for full design documentation.
package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/rotenaple/ns-cas/internal/dashboard"
	"github.com/rotenaple/ns-cas/internal/db"
	"github.com/rotenaple/ns-cas/internal/handlers"
	"github.com/rotenaple/ns-cas/internal/nation"
	"github.com/rotenaple/ns-cas/internal/queue"
	"github.com/rotenaple/ns-cas/internal/state"
)

func main() {
	// ---- Configuration from environment ----
	port := envStr("CAS_PORT", "8080")
	dbPath := envStr("CAS_DB_PATH", "/data/cas.db")
	nationDBPath := envStr("CAS_NATION_DB_PATH", "/data/nation.db")
	intentMode := envStr("CAS_INTENT_MODE", "enforce")
	agingW := envFloat("CAS_AGING_WEIGHT", 1.0)
	maxQueue := envInt("CAS_MAX_QUEUE", 100)
	certFile := os.Getenv("CAS_CERT_FILE")
	keyFile := os.Getenv("CAS_KEY_FILE")
	tlsPort := os.Getenv("CAS_TLS_PORT")

	// Burst and sustained limits. NationStates publishes both as headers —
	// ratelimit-limit, ratelimit-policy ("50;w=30"), ratelimit-remaining,
	// ratelimit-reset, and Retry-After on a 429 — and CAS runs on those. The
	// values here are only cold-start and fallback: PolicyWindowSec applies until
	// a policy header arrives, and SustainedWindowSec until the first 429 reports
	// a real penalty duration.
	defaults := state.DefaultConfig()
	cfg := state.Config{
		BucketLimit:               envInt("CAS_BUCKET_LIMIT", defaults.BucketLimit),
		PolicyWindowSec:           envInt("CAS_POLICY_WINDOW_SEC", defaults.PolicyWindowSec),
		SustainedLimit:            envInt("CAS_SUSTAINED_LIMIT", defaults.SustainedLimit),
		SustainedWindowSec:        envInt("CAS_SUSTAINED_WINDOW_SEC", defaults.SustainedWindowSec),
		SustainedMinLimit:         envInt("CAS_SUSTAINED_MIN_LIMIT", defaults.SustainedMinLimit),
		SustainedMaxLimit:         envInt("CAS_SUSTAINED_MAX_LIMIT", defaults.SustainedMaxLimit),
		TicketTTLSec:              envInt("CAS_TICKET_TTL_SEC", defaults.TicketTTLSec),
		ApplianceMaxFraction:      envFloat("CAS_APPLIANCE_MAX_FRACTION", defaults.ApplianceMaxFraction),
		ApplianceMaxPerWindow:     envInt("CAS_APPLIANCE_MAX_PER_WINDOW", defaults.ApplianceMaxPerWindow),
		ApplianceActiveWindowMult: envInt("CAS_APPLIANCE_ACTIVE_WINDOW_MULT", defaults.ApplianceActiveWindowMult),
	}

	log.Printf("[cas] starting — port=%s db=%s aging_weight=%.2f max_queue=%d",
		port, dbPath, agingW, maxQueue)
	log.Printf("[cas] fallback limits — burst=%d policy_window=%ds sustained=%d/%ds sustained_bounds=[%d,%d] (headers override)",
		cfg.BucketLimit, cfg.PolicyWindowSec, cfg.SustainedLimit, cfg.SustainedWindowSec,
		cfg.SustainedMinLimit, cfg.SustainedMaxLimit)
	log.Printf("[cas] fairness — appliance_max_fraction=%.2f appliance_max_per_window=%d (0=disabled) appliance_active_window_mult=%d ticket_ttl=%ds",
		cfg.ApplianceMaxFraction, cfg.ApplianceMaxPerWindow, cfg.ApplianceActiveWindowMult, cfg.TicketTTLSec)
	log.Printf("[cas] intents — mode=%s nation_db=%s", intentMode, nationDBPath)

	// ---- Database ----
	database, err := db.Open(dbPath)
	if err != nil {
		log.Fatalf("[cas] database init failed: %v", err)
	}
	defer database.Close()

	nationDB, err := nation.Open(nationDBPath)
	if err != nil {
		log.Fatalf("[cas] nation ledger init failed: %v", err)
	}
	defer nationDB.Close()

	// ---- State + Queue ----
	st := state.New(cfg)
	q := queue.New(agingW)

	// ---- Engine (launches background goroutines) ----
	eng := handlers.NewEngine(st, q, database, maxQueue)
	eng.Nations = nationDB
	eng.IntentMode = intentMode
	go func() {
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for range ticker.C {
			nationDB.ReapLeases(time.Now().UTC())
		}
	}()

	// ---- HTTP router ----
	mux := http.NewServeMux()
	handlers.RegisterRoutes(mux, eng)
	dashboard.RegisterRoutes(mux, database, eng, st)

	// Redirect / → /dashboard, preserving the query string. External consumers
	// (e.g. the wallpaper-engine dashboard) request /?appliance=<id> and expect
	// to reach the filtered dashboard rather than the unfiltered one.
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/" {
			http.Redirect(w, r, dashboardRedirectTarget(r), http.StatusFound)
			return
		}
		http.NotFound(w, r)
	})

	handler := corsMiddleware(loggingMiddleware(mux))
	srv := &http.Server{
		Addr:         fmt.Sprintf(":%s", port),
		Handler:      handler,
		ReadTimeout:  40 * time.Second, // > 30s long-poll + overhead
		WriteTimeout: 40 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	// Optional second listener for HTTPS clients (e.g. Hare served over a
	// Tailnet HTTPS URL). The existing CAS_PORT listener stays plain HTTP so
	// current appliances keep working unchanged.
	var tlsSrv *http.Server
	if certFile != "" && keyFile != "" && tlsPort != "" {
		tlsSrv = &http.Server{
			Addr:         fmt.Sprintf(":%s", tlsPort),
			Handler:      handler,
			ReadTimeout:  srv.ReadTimeout,
			WriteTimeout: srv.WriteTimeout,
			IdleTimeout:  srv.IdleTimeout,
		}
	}

	// ---- Graceful shutdown ----
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGTERM, syscall.SIGINT)

	if tlsSrv != nil {
		log.Printf("[cas] listening on :%s (plain HTTP)", port)
		go func() {
			if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				log.Fatalf("[cas] server error: %v", err)
			}
		}()
		log.Printf("[cas] listening on :%s (TLS, cert=%s)", tlsPort, certFile)
		go func() {
			if err := tlsSrv.ListenAndServeTLS(certFile, keyFile); err != nil && err != http.ErrServerClosed {
				log.Fatalf("[cas] tls server error: %v", err)
			}
		}()
	} else if certFile != "" && keyFile != "" {
		log.Printf("[cas] listening on :%s (TLS, cert=%s)", port, certFile)
		go func() {
			if err := srv.ListenAndServeTLS(certFile, keyFile); err != nil && err != http.ErrServerClosed {
				log.Fatalf("[cas] tls server error: %v", err)
			}
		}()
	} else {
		log.Printf("[cas] listening on :%s (plain HTTP)", port)
		go func() {
			if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				log.Fatalf("[cas] server error: %v", err)
			}
		}()
	}

	<-stop
	log.Println("[cas] shutdown signal received")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		log.Printf("[cas] shutdown error: %v", err)
	}
	if tlsSrv != nil {
		if err := tlsSrv.Shutdown(ctx); err != nil {
			log.Printf("[cas] tls shutdown error: %v", err)
		}
	}

	// Drain waiting long-polls.
	st.Lock()
	q.DrainAll()
	st.Unlock()

	log.Println("[cas] shutdown complete")
}

// ---- Helpers ----

// dashboardRedirectTarget preserves the query string when / redirects to
// /dashboard, so legacy consumers that pass ?appliance=<id> keep their filter.
func dashboardRedirectTarget(r *http.Request) string {
	target := "/dashboard"
	if r.URL.RawQuery != "" {
		target += "?" + r.URL.RawQuery
	}
	return target
}

func envStr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
		log.Printf("[cas] invalid %s=%q, using default %d", key, v, def)
	}
	return def
}

func envFloat(key string, def float64) float64 {
	if v := os.Getenv(key); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			return f
		}
		log.Printf("[cas] invalid %s=%q, using default %.2f", key, v, def)
	}
	return def
}

func corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "POST, GET, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, User-Agent")
		w.Header().Set("Access-Control-Max-Age", "86400")

		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}

		next.ServeHTTP(w, r)
	})
}

func loggingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		// Skip logging for dashboard auto-refresh noise
		if r.URL.Path != "/dashboard" && r.URL.Path != "/dashboard/" && r.URL.Path != "/healthz" {
			defer func() {
				log.Printf("[http] %s %s %s", r.Method, r.URL.Path, time.Since(start))
			}()
		}
		next.ServeHTTP(w, r)
	})
}
