package api

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/alireza0/s-ui/database"
	"github.com/alireza0/s-ui/middleware"
	"github.com/alireza0/s-ui/service"

	"github.com/gin-contrib/sessions"
	"github.com/gin-gonic/gin"
)

func setupBenchAPIEngine(b *testing.B) (*gin.Engine, *http.Cookie) {
	b.Helper()
	gin.SetMode(gin.ReleaseMode)
	if err := database.InitDB(filepath.Join(b.TempDir(), "api-bench.db")); err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		if db := database.GetDB(); db != nil {
			if sqlDB, err := db.DB(); err == nil {
				_ = sqlDB.Close()
			}
		}
	})

	engine := gin.New()
	engine.Use(sessions.Sessions("s-ui", NewSessionStore([]byte(testSecret), 0)))
	apiv2 := NewAPIv2Handler(engine.Group("/apiv2"))
	NewAPIHandler(engine.Group("/api", middleware.SameOrigin()), apiv2)

	form := url.Values{"user": {"admin"}, "pass": {"admin"}}
	req := httptest.NewRequest(http.MethodPost, "/api/login", strings.NewReader(form.Encode()))
	req.Host = "panel.bench"
	req.Header.Set("Origin", "http://panel.bench")
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	w := httptest.NewRecorder()
	engine.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		b.Fatalf("login failed: %d", w.Code)
	}
	var cookie *http.Cookie
	for _, c := range w.Result().Cookies() {
		if c.Name == "s-ui" {
			cookie = c
		}
	}
	if cookie == nil {
		b.Fatal("missing session cookie")
	}
	return engine, cookie
}

func BenchmarkAPIAuthenticatedPost(b *testing.B) {
	engine, cookie := setupBenchAPIEngine(b)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		req := httptest.NewRequest(http.MethodPost, "/api/delChanges", nil)
		req.Host = "panel.bench"
		req.Header.Set("Origin", "http://panel.bench")
		req.Header.Set("X-Requested-With", "XMLHttpRequest")
		req.AddCookie(cookie)
		w := httptest.NewRecorder()
		engine.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			b.Fatalf("status = %d", w.Code)
		}
	}
}

func BenchmarkAPILoadIdlePoll(b *testing.B) {
	engine, cookie := setupBenchAPIEngine(b)
	_, cur, err := (&service.ConfigService{}).CheckChanges("")
	if err != nil {
		b.Fatal(err)
	}
	path := "/api/load?lu=" + strconv.FormatInt(cur, 10)
	// Warm maintenance cache once.
	req := httptest.NewRequest(http.MethodGet, path, nil)
	req.Host = "panel.bench"
	req.Header.Set("X-Requested-With", "XMLHttpRequest")
	req.AddCookie(cookie)
	w := httptest.NewRecorder()
	engine.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		b.Fatalf("warmup status = %d", w.Code)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Host = "panel.bench"
		req.Header.Set("X-Requested-With", "XMLHttpRequest")
		req.AddCookie(cookie)
		w := httptest.NewRecorder()
		engine.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			b.Fatalf("status = %d", w.Code)
		}
	}
}
