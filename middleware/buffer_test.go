package middleware

import (
	"bytes"
	"compress/gzip"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	gingzip "github.com/gin-contrib/gzip"
	"github.com/gin-gonic/gin"
)

type writeCounterRecorder struct {
	*httptest.ResponseRecorder
	writes int
}

func (w *writeCounterRecorder) Write(b []byte) (int, error) {
	w.writes++
	return w.ResponseRecorder.Write(b)
}

func TestBufferResponsePooledSkipsNonGzipAndPreservesContentLength(t *testing.T) {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(
		BufferResponseWithSkip(func(c *gin.Context) bool {
			return c.Request.URL.Path == "/skip"
		}),
		gingzip.Gzip(
			gingzip.DefaultCompression,
			gingzip.WithExcludedPaths([]string{"/skip"}),
			gingzip.WithMinLength(1024),
		),
	)

	bigBody := strings.Repeat("hello-buffered-gzip-payload-", 120)
	r.GET("/big", func(c *gin.Context) {
		c.String(http.StatusOK, bigBody)
	})
	r.GET("/small", func(c *gin.Context) {
		c.String(http.StatusOK, "tiny")
	})
	r.GET("/skip", func(c *gin.Context) {
		_, _ = c.Writer.Write([]byte("chunk1-"))
		_, _ = c.Writer.Write([]byte("chunk2"))
	})

	// 1. Gzip request >= 1024 bytes: compressed in a single underlying write AND preserves Content-Length.
	rec := &writeCounterRecorder{ResponseRecorder: httptest.NewRecorder()}
	req := httptest.NewRequest(http.MethodGet, "/big", nil)
	req.Header.Set("Accept-Encoding", "gzip")
	r.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("/big status = %d, want 200", rec.Code)
	}
	if rec.writes != 1 {
		t.Fatalf("/big writes = %d, want 1", rec.writes)
	}
	if rec.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("/big Content-Encoding = %q, want gzip", rec.Header().Get("Content-Encoding"))
	}
	cl := rec.Header().Get("Content-Length")
	if cl != strconv.Itoa(rec.Body.Len()) {
		t.Fatalf("/big Content-Length = %q, want %d", cl, rec.Body.Len())
	}
	zr, err := gzip.NewReader(bytes.NewReader(rec.Body.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	plain, err := io.ReadAll(zr)
	if err != nil {
		t.Fatal(err)
	}
	if string(plain) != bigBody {
		t.Fatalf("decompressed mismatch: got %d bytes, want %d", len(plain), len(bigBody))
	}

	// 2. Gzip request < 1024 bytes: uncompressed, exact body and Content-Length.
	rec = &writeCounterRecorder{ResponseRecorder: httptest.NewRecorder()}
	req = httptest.NewRequest(http.MethodGet, "/small", nil)
	req.Header.Set("Accept-Encoding", "gzip")
	r.ServeHTTP(rec, req)
	if rec.Header().Get("Content-Encoding") != "" {
		t.Fatalf("/small Content-Encoding = %q, want empty", rec.Header().Get("Content-Encoding"))
	}
	if rec.Body.String() != "tiny" {
		t.Fatalf("/small body = %q, want tiny", rec.Body.String())
	}

	// 3. Non-gzip request bypasses buffering completely (zero buffering, direct writes).
	rec = &writeCounterRecorder{ResponseRecorder: httptest.NewRecorder()}
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/big", nil))
	if rec.Header().Get("Content-Encoding") != "" || rec.Body.String() != bigBody {
		t.Fatalf("non-gzip /big mismatch: ce=%q len=%d", rec.Header().Get("Content-Encoding"), rec.Body.Len())
	}

	// 4. Skipped path bypasses both buffering and gzip (2 streaming writes preserved).
	rec = &writeCounterRecorder{ResponseRecorder: httptest.NewRecorder()}
	req = httptest.NewRequest(http.MethodGet, "/skip", nil)
	req.Header.Set("Accept-Encoding", "gzip")
	r.ServeHTTP(rec, req)
	if rec.writes != 2 {
		t.Fatalf("/skip writes = %d, want 2 (unbuffered streaming)", rec.writes)
	}
	if rec.Header().Get("Content-Encoding") != "" || rec.Body.String() != "chunk1-chunk2" {
		t.Fatalf("/skip mismatch: ce=%q body=%q", rec.Header().Get("Content-Encoding"), rec.Body.String())
	}

	// 5. Unrouted path with Accept-Encoding: gzip + MinLength still returns Gin's 404.
	rec = &writeCounterRecorder{ResponseRecorder: httptest.NewRecorder()}
	req = httptest.NewRequest(http.MethodGet, "/missing", nil)
	req.Header.Set("Accept-Encoding", "gzip")
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound || rec.Body.String() != "404 page not found" {
		t.Fatalf("unrouted gzip 404: code=%d body=%q", rec.Code, rec.Body.String())
	}
}
