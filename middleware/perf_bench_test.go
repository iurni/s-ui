package middleware

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-contrib/gzip"
	"github.com/gin-gonic/gin"
)

func BenchmarkBufferResponseGzip(b *testing.B) {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(BufferResponse)
	r.Use(gzip.Gzip(gzip.DefaultCompression))
	payload := bytes.Repeat([]byte(`{"user":"alice","up":1024,"down":4096},`), 200)
	r.GET("/data", func(c *gin.Context) {
		c.Data(http.StatusOK, "application/json", payload)
	})
	req := httptest.NewRequest(http.MethodGet, "/data", nil)
	req.Header.Set("Accept-Encoding", "gzip")

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
	}
}

func BenchmarkBufferResponseNoGzip(b *testing.B) {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(BufferResponse)
	r.Use(gzip.Gzip(gzip.DefaultCompression))
	payload := bytes.Repeat([]byte(`{"ok":true}`), 40)
	r.GET("/data", func(c *gin.Context) {
		c.Data(http.StatusOK, "application/json", payload)
	})
	req := httptest.NewRequest(http.MethodGet, "/data", nil)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
	}
}
