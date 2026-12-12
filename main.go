package main

import (
	"context"
	"embed"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"time"
)

//go:embed index.html theme.css
var webFS embed.FS

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func contextWithTimeout(d time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), d)
}

func parseInt64(s string) int64 {
	n, _ := strconv.ParseInt(s, 10, 64)
	return n
}

func main() {
	port := env("PORT", "10010")
	dbPath := env("DB_PATH", "piecesync.db")
	if dir := filepath.Dir(dbPath); dir != "" && dir != "." {
		os.MkdirAll(dir, 0o755)
	}
	db, err := openDB(dbPath)
	if err != nil {
		panic(err)
	}
	st := newStore(db)
	eng := newEngine(db, st)
	eng.Start()
	app := &App{db: db, st: st, eng: eng}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		b, err := webFS.ReadFile("index.html")
		if err != nil {
			http.Error(w, "index missing", 500)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache")
		w.Write(b)
	})
	mux.HandleFunc("GET /theme.css", func(w http.ResponseWriter, r *http.Request) {
		b, err := webFS.ReadFile("theme.css")
		if err != nil {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/css; charset=utf-8")
		w.Header().Set("Cache-Control", "public, max-age=300")
		w.Write(b)
	})

	mux.HandleFunc("GET /api/auth/status", app.handleAuthStatus)
	mux.HandleFunc("POST /api/auth/register", app.handleRegister)
	mux.HandleFunc("POST /api/auth/login", app.handleLogin)
	mux.HandleFunc("POST /api/auth/logout", app.handleLogout)
	mux.HandleFunc("GET /api/auth/me", app.handleAuthMe)

	mux.HandleFunc("GET /api/state", app.requireAuth()(app.handleState))
	mux.HandleFunc("POST /api/scan", app.requireAuth("admin", "operator")(app.handleScan))
	mux.HandleFunc("POST /api/engine", app.requireAuth("admin", "operator")(app.handleEngineToggle))

	mux.HandleFunc("GET /api/sites", app.requireAuth()(func(w http.ResponseWriter, r *http.Request) {
		mask := boolv(app.st.snapshotStrategy()["maskKeys"], true)
		writeJSON(w, 200, maskSites(st.snapshotSites(), mask))
	}))
	mux.HandleFunc("POST /api/sites", app.requireAuth("admin", "operator")(app.handleSiteCreate))
	mux.HandleFunc("PUT /api/sites/order", app.requireAuth("admin", "operator")(app.handleSiteOrder))
	mux.HandleFunc("PUT /api/sites/{id}/limits", app.requireAuth("admin", "operator")(app.handleSiteLimits))
	mux.HandleFunc("PUT /api/sites/{id}", app.requireAuth("admin", "operator")(app.handleSiteUpdate))
	mux.HandleFunc("DELETE /api/sites/{id}", app.requireAuth("admin", "operator")(app.handleSiteDelete))

	mux.HandleFunc("GET /api/clients", app.requireAuth()(func(w http.ResponseWriter, r *http.Request) {
		mask := boolv(app.st.snapshotStrategy()["maskKeys"], true)
		writeJSON(w, 200, maskClients(st.snapshotClients(), mask))
	}))
	mux.HandleFunc("POST /api/clients", app.requireAuth("admin", "operator")(app.handleClientCreate))
	mux.HandleFunc("POST /api/clients/test", app.requireAuth("admin", "operator")(app.handleClientTest))
	mux.HandleFunc("PUT /api/clients/{id}", app.requireAuth("admin", "operator")(app.handleClientUpdate))
	mux.HandleFunc("DELETE /api/clients/{id}", app.requireAuth("admin", "operator")(app.handleClientDelete))

	mux.HandleFunc("GET /api/strategy", app.requireAuth()(app.handleStrategyGet))
	mux.HandleFunc("PUT /api/strategy", app.requireAuth("admin", "operator")(app.handleStrategyPut))
	mux.HandleFunc("POST /api/notify/test", app.requireAuth("admin", "operator")(app.handleNotifyTest))
	mux.HandleFunc("PUT /api/queues", app.requireAuth("admin", "operator")(app.handleQueuesPut))
	mux.HandleFunc("POST /api/queues/reset", app.requireAuth("admin", "operator")(app.handleQueueReset))

	mux.HandleFunc("POST /api/tasks/clear", app.requireAuth("admin", "operator")(app.handleTasksClear))
	mux.HandleFunc("POST /api/tasks/{id}/retry", app.requireAuth("admin", "operator")(app.handleTaskRetry))
	mux.HandleFunc("POST /api/tasks/{id}/resume", app.requireAuth("admin", "operator")(app.handleTaskResume))
	mux.HandleFunc("GET /api/tasks/{id}/errors", app.requireAuth()(app.handleTaskErrors))
	mux.HandleFunc("DELETE /api/tasks/{id}", app.requireAuth("admin", "operator")(app.handleTaskDelete))

	mux.HandleFunc("GET /api/users", app.requireAuth("admin")(app.handleUsersList))
	mux.HandleFunc("POST /api/users", app.requireAuth("admin")(app.handleUserCreate))
	mux.HandleFunc("PUT /api/users/{id}", app.requireAuth("admin")(app.handleUserUpdate))
	mux.HandleFunc("DELETE /api/users/{id}", app.requireAuth("admin")(app.handleUserDelete))

	mux.HandleFunc("GET /api/config/export", app.requireAuth("admin")(app.handleExport))

	go func() {
		for range time.Tick(time.Hour) {
			db.sql.Exec(`DELETE FROM sessions WHERE expires < ?`, nowUnix())
		}
	}()

	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	println("piecesync listening on :" + port)
	if err := srv.ListenAndServe(); err != nil {
		panic(err)
	}
}
