package middleware

import (
	"bytes"
	"net/http"
	"strings"
	"sync"

	"github.com/gin-gonic/gin"
)

const (
	initialBufCap   = 4 << 10
	maxPooledBufCap = 64 << 10
)

var writerPool = sync.Pool{
	New: func() any {
		return &bufferedWriter{
			buf: bytes.NewBuffer(make([]byte, 0, initialBufCap)),
		}
	},
}

// bufferedWriter holds back status and body while downstream handlers (and the
// gzip middleware) run so the compressor finishes and sets Content-Length
// before anything is flushed to the underlying connection.
type bufferedWriter struct {
	gin.ResponseWriter
	buf         *bytes.Buffer
	status      int
	wroteHeader bool
}

func (w *bufferedWriter) WriteHeader(code int) {
	if code > 0 && w.status != code {
		if w.wroteHeader {
			return
		}
		w.status = code
	}
}

func (w *bufferedWriter) WriteHeaderNow() {
	if !w.wroteHeader {
		if w.status == 0 {
			w.status = http.StatusOK
		}
		w.wroteHeader = true
	}
}

func (w *bufferedWriter) Written() bool {
	return w.wroteHeader
}

func (w *bufferedWriter) Status() int {
	if w.status != 0 {
		return w.status
	}
	return w.ResponseWriter.Status()
}

func (w *bufferedWriter) Write(b []byte) (int, error) {
	if len(b) == 0 && !w.wroteHeader && w.status == 0 {
		return 0, nil
	}
	w.WriteHeaderNow()
	return w.buf.Write(b)
}

func (w *bufferedWriter) WriteString(s string) (int, error) {
	if len(s) == 0 && !w.wroteHeader && w.status == 0 {
		return 0, nil
	}
	w.WriteHeaderNow()
	return w.buf.WriteString(s)
}

func (w *bufferedWriter) Size() int {
	if !w.wroteHeader {
		return -1
	}
	return w.buf.Len()
}

func (w *bufferedWriter) Flush() {}

// BufferResponse has to run before the gzip middleware, so that the compressor
// has returned to its pool by the time the first byte is sent. Left alone, the
// gzip middleware compresses directly into the connection and holds on to its
// compressor, close to a megabyte, until its last write has returned. A write
// to the connection waits for the client: until the request body it announced
// has arrived, or until it reads the response. With requests of about a
// hundred bytes a subscriber could pin as many compressors as connections.
// What a stalled connection holds now is its own response, a few kilobytes.
func BufferResponse(c *gin.Context) {
	bufferResponse(c, nil)
}

// BufferResponseWithSkip behaves like BufferResponse while bypassing buffering
// whenever skip returns true (for example on binary/streaming endpoints or
// already-compressed assets excluded from gzip).
func BufferResponseWithSkip(skip func(*gin.Context) bool) gin.HandlerFunc {
	return func(c *gin.Context) {
		bufferResponse(c, skip)
	}
}

func bufferResponse(c *gin.Context, skip func(*gin.Context) bool) {
	if !strings.Contains(c.GetHeader("Accept-Encoding"), "gzip") ||
		strings.Contains(c.GetHeader("Connection"), "Upgrade") ||
		(skip != nil && skip(c)) {
		c.Next()
		return
	}

	orig := c.Writer
	w := writerPool.Get().(*bufferedWriter)
	w.ResponseWriter = orig
	w.buf.Reset()
	w.status = 0
	w.wroteHeader = false
	c.Writer = w
	defer func() {
		c.Writer = orig
		w.ResponseWriter = nil
		if w.buf.Cap() <= maxPooledBufCap {
			w.buf.Reset()
			writerPool.Put(w)
		}
	}()

	c.Next()

	// Put back first: gin sends its own 404 once the handlers have returned.
	c.Writer = orig
	if w.status != 0 {
		orig.WriteHeader(w.status)
	}
	if w.buf.Len() > 0 {
		_, _ = orig.Write(w.buf.Bytes())
	} else if w.wroteHeader {
		orig.WriteHeaderNow()
	}
}
