package api

import (
	cryptotls "crypto/tls"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alireza0/s-ui/core"
	"github.com/alireza0/s-ui/database"
	"github.com/alireza0/s-ui/service"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

func ctxFor(t *testing.T, tls bool, remoteAddr string, headers map[string]string) *gin.Context {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.RemoteAddr = remoteAddr
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	if tls {
		req.TLS = &cryptotls.ConnectionState{}
	} else {
		req.TLS = nil
	}
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = req
	return c
}

// Secure has to follow the connection. A hardcoded true stops a browser sending
// the cookie at all on an HTTP-only install, which breaks login outright; a
// hardcoded false gives the protection away on an HTTPS one.
func TestRequestIsHTTPS(t *testing.T) {
	gin.SetMode(gin.TestMode)
	trustProxies(t, gin.New(), "127.0.0.0/8, ::1, 10.20.0.0/16")

	testCases := []struct {
		name       string
		tls        bool
		remoteAddr string
		headers    map[string]string
		want       bool
	}{
		{"plain http", false, "203.0.113.9:5000", nil, false},
		{"direct tls", true, "203.0.113.9:5000", nil, true},

		// A reverse proxy the operator trusts is the only place the forwarded
		// scheme is worth anything.
		{"proxy on loopback", false, "127.0.0.1:5000",
			map[string]string{"X-Forwarded-Proto": "https"}, true},
		{"named proxy on a private address", false, "10.20.3.4:5000",
			map[string]string{"X-Forwarded-Proto": "https"}, true},
		{"other private address", false, "10.1.2.3:5000",
			map[string]string{"X-Forwarded-Proto": "https"}, false},
		{"proxy header casing", false, "127.0.0.1:5000",
			map[string]string{"X-Forwarded-Proto": "HTTPS"}, true},

		// From anywhere else the header is the client's own claim. Believing it
		// would let anyone who can reach an HTTP-only panel make the browser
		// stop sending the session cookie back.
		{"forged from the internet", false, "203.0.113.9:5000",
			map[string]string{"X-Forwarded-Proto": "https"}, false},
		{"proxy reporting http", false, "127.0.0.1:5000",
			map[string]string{"X-Forwarded-Proto": "http"}, false},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			c := ctxFor(t, tc.tls, tc.remoteAddr, tc.headers)
			if got := requestIsHTTPS(c); got != tc.want {
				t.Errorf("requestIsHTTPS = %v, want %v", got, tc.want)
			}
		})
	}
}

// The attributes that do not depend on the connection must be set whatever the
// mode, and the session lifetime has to reach the cookie.
func TestBaseSessionOptions(t *testing.T) {
	o := BaseSessionOptions(0)
	if !o.HttpOnly {
		t.Error("HttpOnly is not set: an XSS anywhere in the panel would hand over the session")
	}
	if o.SameSite != http.SameSiteStrictMode {
		t.Errorf("SameSite = %v, want Strict", o.SameSite)
	}
	if o.Path != "/" {
		t.Errorf("Path = %q, want /", o.Path)
	}
	if o.MaxAge != 0 {
		t.Errorf("MaxAge = %d, want 0 for an unset session age", o.MaxAge)
	}
	if got := BaseSessionOptions(90).MaxAge; got != 90*60 {
		t.Errorf("MaxAge = %d, want %d seconds", got, 90*60)
	}
}

// Secure is never baked into the base options; it is the per-request half.
func TestSessionOptionsDerivesSecure(t *testing.T) {
	gin.SetMode(gin.TestMode)

	if BaseSessionOptions(0).Secure {
		t.Error("the base options set Secure, which would break HTTP mode")
	}
	if sessionOptions(ctxFor(t, false, "203.0.113.9:5000", nil), 0).Secure {
		t.Error("Secure was set on a plain HTTP request")
	}
	if !sessionOptions(ctxFor(t, true, "203.0.113.9:5000", nil), 0).Secure {
		t.Error("Secure was not set on a TLS request")
	}
}

func TestGetHostname(t *testing.T) {
	cases := []struct {
		host string
		want string
	}{
		{"example.com", "example.com"},
		{"example.com:2095", "example.com"},
		{"192.0.2.1:2095", "192.0.2.1"},
		{"[2001:db8::1]:2095", "[2001:db8::1]"},
		{"[2001:db8::1]", "[2001:db8::1]"},
		{"2001:db8::1", "[2001:db8::1]"},
	}
	for _, tc := range cases {
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.Host = tc.host
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = req
		if got := getHostname(c); got != tc.want {
			t.Errorf("getHostname(%q) = %q, want %q", tc.host, got, tc.want)
		}
	}
}

func TestAuthenticatedPostQueriesSessionOnce(t *testing.T) {
	engine := loginEngine(t)
	db := database.GetDB()
	c := core.NewCore()
	service.NewConfigService(c)
	if err := (&service.SettingService{}).SetMaintenance(true); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		service.WaitDetached(2 * time.Second)
		_ = c.Stop()
	})

	var sessionQueries atomic.Int64
	countSession := func(tx *gorm.DB) {
		if tx.Statement != nil && tx.Statement.Table == "sessions" {
			sessionQueries.Add(1)
		}
	}
	if err := db.Callback().Query().After("gorm:query").Register("test:count_session_queries", countSession); err != nil {
		t.Fatal(err)
	}
	if err := db.Callback().Row().After("gorm:row").Register("test:count_session_rows", countSession); err != nil {
		t.Fatal(err)
	}

	doReq := func(method, path string, form url.Values, cookie *http.Cookie) *httptest.ResponseRecorder {
		t.Helper()
		var body *strings.Reader
		if form != nil {
			body = strings.NewReader(form.Encode())
		} else {
			body = strings.NewReader("")
		}
		req := httptest.NewRequest(method, path, body)
		req.Host = "panel.test"
		req.Header.Set("Origin", "http://panel.test")
		req.Header.Set("X-Requested-With", "XMLHttpRequest")
		if form != nil {
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		}
		if cookie != nil {
			req.AddCookie(cookie)
		}
		w := httptest.NewRecorder()
		engine.ServeHTTP(w, req)
		return w
	}

	// POST /api/login must perform 0 session SELECT queries.
	sessionQueries.Store(0)
	loginW := doReq(http.MethodPost, "/api/login", url.Values{"user": {"admin"}, "pass": {"admin"}}, nil)
	if loginW.Code != http.StatusOK {
		t.Fatalf("login status = %d", loginW.Code)
	}
	if got := sessionQueries.Load(); got != 0 {
		t.Fatalf("POST /api/login ran %d session SELECTs, want 0", got)
	}
	cookie := findSessionCookie(t, loginW.Result())

	// POST /api/addToken -> exactly 1 session SELECT.
	sessionQueries.Store(0)
	addTokW := doReq(http.MethodPost, "/api/addToken", url.Values{"expiry": {"0"}, "desc": {"t1"}}, cookie)
	if addTokW.Code != http.StatusOK {
		t.Fatalf("addToken status = %d", addTokW.Code)
	}
	if got := sessionQueries.Load(); got != 1 {
		t.Fatalf("POST /api/addToken ran %d session SELECTs, want 1", got)
	}

	// GET /api/tokens -> exactly 1 session SELECT.
	sessionQueries.Store(0)
	getTokW := doReq(http.MethodGet, "/api/tokens", nil, cookie)
	if getTokW.Code != http.StatusOK {
		t.Fatalf("tokens status = %d", getTokW.Code)
	}
	if got := sessionQueries.Load(); got != 1 {
		t.Fatalf("GET /api/tokens ran %d session SELECTs, want 1", got)
	}
	var tokResp struct {
		Obj []struct {
			Id uint `json:"id"`
		} `json:"obj"`
	}
	if err := json.Unmarshal(getTokW.Body.Bytes(), &tokResp); err != nil || len(tokResp.Obj) == 0 {
		t.Fatalf("unexpected tokens response: %s (%v)", getTokW.Body.String(), err)
	}

	// POST /api/deleteToken -> exactly 1 session SELECT.
	sessionQueries.Store(0)
	delTokW := doReq(http.MethodPost, "/api/deleteToken", url.Values{"id": {strconv.FormatUint(uint64(tokResp.Obj[0].Id), 10)}}, cookie)
	if delTokW.Code != http.StatusOK {
		t.Fatalf("deleteToken status = %d", delTokW.Code)
	}
	if got := sessionQueries.Load(); got != 1 {
		t.Fatalf("POST /api/deleteToken ran %d session SELECTs, want 1", got)
	}

	// POST /api/save -> exactly 1 session SELECT.
	sessionQueries.Store(0)
	saveW := doReq(http.MethodPost, "/api/save", url.Values{
		"object": {"outbounds"},
		"action": {"new"},
		"data":   {`{"type":"direct","tag":"direct-sess-test"}`},
	}, cookie)
	if saveW.Code != http.StatusOK {
		t.Fatalf("save status = %d", saveW.Code)
	}
	if got := sessionQueries.Load(); got != 1 {
		t.Fatalf("POST /api/save ran %d session SELECTs, want 1", got)
	}

	// POST /api/changePass -> exactly 1 session SELECT.
	sessionQueries.Store(0)
	passW := doReq(http.MethodPost, "/api/changePass", url.Values{
		"oldPass":     {"admin"},
		"newUsername": {"admin"},
		"newPass":     {"admin-new-123"},
	}, cookie)
	if passW.Code != http.StatusOK {
		t.Fatalf("changePass status = %d", passW.Code)
	}
	if got := sessionQueries.Load(); got != 1 {
		t.Fatalf("POST /api/changePass ran %d session SELECTs, want 1", got)
	}
}
