package web

import (
	"bytes"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/alireza0/s-ui/database"
	"github.com/alireza0/s-ui/database/model"
	"github.com/alireza0/s-ui/logger"

	"github.com/op/go-logging"
)

// The s-ui logger is a nil pointer until it is initialised. The binary does
// that at startup, so the test binary has to do it as well.
func TestMain(m *testing.M) {
	logger.InitLogger(logging.ERROR)
	os.Exit(m.Run())
}

// Once a panel domain is set, a request for any other host must get the same
// 403 on every path. gin sends its trailing-slash redirect without running
// any middleware, so "<webPath>api/x/" used to answer 301 while every other
// path answered 403, and a scanner that did not know the domain could still
// tell that it had guessed the panel path.
func TestDomainTrailingSlash(t *testing.T) {
	// web/html is git-ignored and only holds the frontend once it has been
	// built. Without it initRouter has no template to parse.
	if _, err := fs.Stat(content, "html/index.html"); err != nil {
		t.Skip("web/html/index.html is not embedded: the frontend is not built")
	}
	if err := database.InitDB(filepath.Join(t.TempDir(), "test.db")); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if db := database.GetDB(); db != nil {
			if sqlDB, err := db.DB(); err == nil {
				sqlDB.Close()
			}
		}
	})
	domain := model.Setting{Key: "webDomain", Value: "panel.example"}
	if err := database.GetDB().Create(&domain).Error; err != nil {
		t.Fatal(err)
	}

	engine, err := NewServer().initRouter()
	if err != nil {
		t.Fatal(err)
	}
	get := func(method, path, host string) int {
		req := httptest.NewRequest(method, path, nil)
		req.Host = host
		w := httptest.NewRecorder()
		engine.ServeHTTP(w, req)
		return w.Code
	}

	for _, tc := range []struct{ method, path string }{
		{http.MethodGet, "/app/api/x"},
		{http.MethodGet, "/app/api/x/"},
		{http.MethodPost, "/app/api/x/"},
		{http.MethodGet, "/app/api/"},
		{http.MethodGet, "/app/apiv2/x/"},
		{http.MethodGet, "/app/assets"},
		{http.MethodGet, "/nope/api/x/"},
	} {
		if code := get(tc.method, tc.path, "203.0.113.7"); code != http.StatusForbidden {
			t.Errorf("%s %s for another host: status %d, want 403", tc.method, tc.path, code)
		}
	}

	// Control: the panel still answers on its own domain, so the 403s above
	// come from the domain check and not from a router with no routes.
	if code := get(http.MethodGet, "/app/login", "panel.example"); code != http.StatusOK {
		t.Errorf("GET /app/login for the panel domain: status %d, want 200", code)
	}
	// The panel's own domain keeps the redirect.
	if code := get(http.MethodGet, "/app/api/x/", "panel.example"); code != http.StatusMovedPermanently {
		t.Errorf("GET /app/api/x/ for the panel domain: status %d, want 301", code)
	}
}

func setupWebTestRouter(t *testing.T) (http.Handler, string) {
	t.Helper()
	prevFS := contentFS
	contentFS = fstest.MapFS{
		"html/index.html":                  {Data: []byte("<!doctype html><html><body>{{.BASE_URL}}</body></html>")},
		"html/assets/index-abc123.js":      {Data: bytes.Repeat([]byte("console.log('chunk');\n"), 80)},
		"html/assets/index-abc123.css":     {Data: bytes.Repeat([]byte("body{color:red;}\n"), 80)},
		"html/assets/font.woff2":           {Data: bytes.Repeat([]byte{0x77, 0x4f, 0x46, 0x32}, 600)},
		"html/assets/manifest.webmanifest": {Data: []byte(`{"name":"S-UI"}`)},
	}
	t.Cleanup(func() { contentFS = prevFS })

	if err := database.InitDB(filepath.Join(t.TempDir(), "web.db")); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if db := database.GetDB(); db != nil {
			if sqlDB, err := db.DB(); err == nil {
				_ = sqlDB.Close()
			}
		}
	})

	var admin model.User
	if err := database.GetDB().Where("username = ?", "admin").First(&admin).Error; err != nil {
		t.Fatal(err)
	}
	tok := "web-test-token-1234567890"
	if err := database.GetDB().Create(&model.Tokens{UserId: admin.Id, Token: tok, Desc: "web"}).Error; err != nil {
		t.Fatal(err)
	}

	engine, err := NewServer().initRouter()
	if err != nil {
		t.Fatal(err)
	}
	return engine, tok
}

func TestAssetsNoDirListingMissingChunk404AndCacheHeaders(t *testing.T) {
	engine, _ := setupWebTestRouter(t)

	// Log in so we can verify missing chunks return 404 both logged out and logged in.
	loginReq := httptest.NewRequest(http.MethodPost, "/app/api/login", strings.NewReader("user=admin&pass=admin"))
	loginReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	loginReq.Header.Set("Origin", "http://example.com")
	loginReq.Host = "example.com"
	loginRec := httptest.NewRecorder()
	engine.ServeHTTP(loginRec, loginReq)
	if loginRec.Code != http.StatusOK {
		t.Fatalf("login status = %d, want 200", loginRec.Code)
	}
	var sessionCookie *http.Cookie
	for _, c := range loginRec.Result().Cookies() {
		if c.Name == "s-ui" {
			sessionCookie = c
		}
	}
	if sessionCookie == nil {
		t.Fatal("missing session cookie")
	}

	// 1. GET /app/assets/ must NOT list directory: 404 + no-store.
	rec := httptest.NewRecorder()
	engine.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/app/assets/", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("GET /app/assets/ status = %d, want 404", rec.Code)
	}
	if cc := rec.Header().Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("GET /app/assets/ Cache-Control = %q, want no-store", cc)
	}
	if strings.Contains(rec.Body.String(), "index-abc123.js") {
		t.Fatal("GET /app/assets/ leaked embedded asset filenames")
	}

	// 2. Missing chunk returns 404 + no-store both logged out and logged in.
	for name, withCookie := range map[string]bool{"logged-out": false, "logged-in": true} {
		req := httptest.NewRequest(http.MethodGet, "/app/assets/missing-chunk.js", nil)
		req.Header.Set("Accept-Encoding", "gzip")
		if withCookie {
			req.AddCookie(sessionCookie)
		}
		rec := httptest.NewRecorder()
		engine.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("%s missing chunk status = %d, want 404", name, rec.Code)
		}
		if cc := rec.Header().Get("Cache-Control"); cc != "no-store" {
			t.Fatalf("%s missing chunk Cache-Control = %q, want no-store", name, cc)
		}
	}

	// 3. Hashed .js and .css get immutable 1-year caching.
	for _, assetPath := range []string{"/app/assets/index-abc123.js", "/app/assets/index-abc123.css"} {
		req := httptest.NewRequest(http.MethodGet, assetPath, nil)
		req.Header.Set("Accept-Encoding", "gzip")
		rec := httptest.NewRecorder()
		engine.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s status = %d, want 200", assetPath, rec.Code)
		}
		if cc := rec.Header().Get("Cache-Control"); !strings.Contains(cc, "immutable") || !strings.Contains(cc, "max-age=31536000") {
			t.Fatalf("GET %s Cache-Control = %q, want public, max-age=31536000, immutable", assetPath, cc)
		}
		if ce := rec.Header().Get("Content-Encoding"); ce != "gzip" {
			t.Fatalf("GET %s Content-Encoding = %q, want gzip", assetPath, ce)
		}
	}

	// 4. Unhashed manifest.webmanifest and .woff2 get max-age=86400 (not immutable).
	for _, assetPath := range []string{"/app/assets/manifest.webmanifest", "/app/assets/font.woff2"} {
		rec := httptest.NewRecorder()
		engine.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, assetPath, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s status = %d, want 200", assetPath, rec.Code)
		}
		if cc := rec.Header().Get("Cache-Control"); cc != "public, max-age=86400" {
			t.Fatalf("GET %s Cache-Control = %q, want public, max-age=86400", assetPath, cc)
		}
	}
}

func TestWebGetDbAndWoff2SkipGzipAndBuffer(t *testing.T) {
	engine, tok := setupWebTestRouter(t)

	// .woff2 must NOT be gzipped even with Accept-Encoding: gzip and >1KB size.
	req := httptest.NewRequest(http.MethodGet, "/app/assets/font.woff2", nil)
	req.Header.Set("Accept-Encoding", "gzip")
	rec := httptest.NewRecorder()
	engine.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET font.woff2 status = %d, want 200", rec.Code)
	}
	if ce := rec.Header().Get("Content-Encoding"); ce != "" {
		t.Fatalf("font.woff2 Content-Encoding = %q, want empty (uncompressed)", ce)
	}

	// /app/apiv2/getdb must stream raw SQLite without gzip compression.
	req = httptest.NewRequest(http.MethodGet, "/app/apiv2/getdb", nil)
	req.Header.Set("Accept-Encoding", "gzip")
	req.Header.Set("Token", tok)
	rec = httptest.NewRecorder()
	engine.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /app/apiv2/getdb status = %d, want 200", rec.Code)
	}
	if ce := rec.Header().Get("Content-Encoding"); ce != "" {
		t.Fatalf("/app/apiv2/getdb Content-Encoding = %q, want empty", ce)
	}
	if !bytes.HasPrefix(rec.Body.Bytes(), []byte("SQLite format 3\x00")) {
		t.Fatalf("/app/apiv2/getdb body does not start with SQLite header (len=%d)", rec.Body.Len())
	}
}

func TestAssetsServeUnderscorePrefixedChunkAndEmbedDirectiveUsesAll(t *testing.T) {
	// Guard against regressing back to `//go:embed *`, which silently drops
	// '_' and '.' prefixed files inside web/html/assets (e.g. Vite virtual
	// helper chunks) and leaves authenticated routes on a blank screen.
	src, err := os.ReadFile("web.go")
	if err != nil {
		t.Fatalf("read web.go: %v", err)
	}
	if !strings.Contains(string(src), "//go:embed all:*") {
		t.Fatal("web.go must use //go:embed all:* so underscore/dot-prefixed frontend assets are never omitted")
	}

	prevFS := contentFS
	contentFS = fstest.MapFS{
		"html/index.html": {Data: []byte("<!doctype html><html><body>{{.BASE_URL}}</body></html>")},
		"html/assets/_plugin-vue_export-helper-abc12.js": {Data: []byte("export default (s,p)=>{return s};")},
	}
	t.Cleanup(func() { contentFS = prevFS })

	if err := database.InitDB(filepath.Join(t.TempDir(), "underscore.db")); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if db := database.GetDB(); db != nil {
			if sqlDB, err := db.DB(); err == nil {
				_ = sqlDB.Close()
			}
		}
	})

	engine, err := NewServer().initRouter()
	if err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	engine.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/app/assets/_plugin-vue_export-helper-abc12.js", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET underscore-prefixed chunk status = %d, want 200", rec.Code)
	}
	if cc := rec.Header().Get("Cache-Control"); !strings.Contains(cc, "immutable") {
		t.Fatalf("GET underscore-prefixed chunk Cache-Control = %q, want immutable", cc)
	}
}

func TestEmbeddedFrontendMatchesBuiltHTMLOnDisk(t *testing.T) {
	if _, err := os.Stat("html/index.html"); err != nil {
		t.Skip("web/html/index.html not present on disk: frontend not copied into web/html")
	}

	var checked int
	err := filepath.WalkDir("html", func(diskPath string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		embedPath := filepath.ToSlash(diskPath)
		info, err := fs.Stat(content, embedPath)
		if err != nil {
			t.Errorf("built frontend file %q is missing from embedded FS: %v", embedPath, err)
			return nil
		}
		diskInfo, err := d.Info()
		if err != nil {
			return err
		}
		if info.Size() != diskInfo.Size() {
			t.Errorf("embedded file %q size = %d, disk size = %d", embedPath, info.Size(), diskInfo.Size())
		}
		checked++
		return nil
	})
	if err != nil {
		t.Fatalf("walk html/: %v", err)
	}
	if checked == 0 {
		t.Fatal("expected at least one built frontend file under web/html")
	}
}
