package jsonrpc

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
)

const gzipMinResponseBytes = 1024

var gzipWriterPool = sync.Pool{
	New: func() any {
		w, _ := gzip.NewWriterLevel(io.Discard, gzip.BestSpeed)
		return w
	},
}

func trimOWS(s string) string {
	return strings.Trim(s, " \t")
}

// parseQValue parses an RFC 9110 §12.4.2 quality value:
//
//	qvalue = ( "0" [ "." 0*3DIGIT ] )
//	       / ( "1" [ "." 0*3("0") ] )
//
// It returns the parsed weight scaled to [0, 1000] and whether s is valid.
func parseQValue(s string) (int, bool) {
	if len(s) == 0 || len(s) > 5 {
		return 0, false
	}
	switch s[0] {
	case '0':
		if len(s) == 1 {
			return 0, true
		}
		if s[1] != '.' {
			return 0, false
		}
		frac := s[2:]
		if len(frac) > 3 {
			return 0, false
		}
		val := 0
		mult := 100
		for i := 0; i < len(frac); i++ {
			c := frac[i]
			if c < '0' || c > '9' {
				return 0, false
			}
			val += int(c-'0') * mult
			mult /= 10
		}
		return val, true
	case '1':
		if len(s) == 1 {
			return 1000, true
		}
		if s[1] != '.' {
			return 0, false
		}
		frac := s[2:]
		if len(frac) > 3 {
			return 0, false
		}
		for i := 0; i < len(frac); i++ {
			if frac[i] != '0' {
				return 0, false
			}
		}
		return 1000, true
	default:
		return 0, false
	}
}

// acceptsGzip checks whether the HTTP request advertises gzip support in
// Accept-Encoding per RFC 9110 §12.4.2 / §12.5.3 with a positive q-value and
// without an explicit q=0 rejection.
func acceptsGzip(r *http.Request) bool {
	accepted := false
	for _, hdr := range r.Header.Values("Accept-Encoding") {
		for _, part := range strings.Split(hdr, ",") {
			part = trimOWS(part)
			if part == "" {
				continue
			}
			name, params, hasParams := strings.Cut(part, ";")
			if !strings.EqualFold(trimOWS(name), "gzip") {
				continue
			}
			weight := 1000
			valid := true
			if hasParams {
				sawQ := false
				for _, rawParam := range strings.Split(params, ";") {
					param := trimOWS(rawParam)
					if param == "" {
						continue
					}
					k, v, hasEq := strings.Cut(param, "=")
					if !hasEq {
						continue
					}
					if strings.EqualFold(trimOWS(k), "q") {
						if sawQ || k != trimOWS(k) {
							valid = false
							break
						}
						q, ok := parseQValue(v)
						if !ok {
							valid = false
							break
						}
						sawQ = true
						weight = q
					}
				}
			}
			if !valid {
				continue
			}
			if weight == 0 {
				return false
			}
			accepted = true
		}
	}
	return accepted
}

type gzipResponseWriter struct {
	http.ResponseWriter
	buf         bytes.Buffer
	gz          *gzip.Writer
	status      int
	wroteHeader bool
	decided     bool
	compressing bool
}

func (w *gzipResponseWriter) WriteHeader(code int) {
	if w.wroteHeader {
		return
	}
	w.status = code
	w.wroteHeader = true
	if w.decided {
		w.ResponseWriter.WriteHeader(code)
	}
}

func (w *gzipResponseWriter) Write(p []byte) (int, error) {
	if !w.wroteHeader {
		w.status = http.StatusOK
		w.wroteHeader = true
	}
	if w.decided {
		if w.compressing {
			return w.gz.Write(p)
		}
		return w.ResponseWriter.Write(p)
	}
	// Buffer up to gzipMinResponseBytes so small RPC responses skip gzip overhead.
	if w.buf.Len()+len(p) < gzipMinResponseBytes {
		return w.buf.Write(p)
	}
	w.startCompression()
	if !w.compressing {
		if w.buf.Len() > 0 {
			if _, err := w.ResponseWriter.Write(w.buf.Bytes()); err != nil {
				return 0, err
			}
			w.buf.Reset()
		}
		return w.ResponseWriter.Write(p)
	}
	if w.buf.Len() > 0 {
		if _, err := w.gz.Write(w.buf.Bytes()); err != nil {
			return 0, err
		}
		w.buf.Reset()
	}
	return w.gz.Write(p)
}

func (w *gzipResponseWriter) startCompression() {
	w.decided = true
	// Respect already-encoded responses or non-body statuses.
	if w.Header().Get("Content-Encoding") != "" || w.status == http.StatusNoContent || w.status == http.StatusNotModified {
		w.compressing = false
		w.ResponseWriter.WriteHeader(w.status)
		return
	}
	w.Header().Del("Content-Length")
	w.Header().Del("Transfer-Encoding")
	w.Header().Set("Content-Encoding", "gzip")
	w.Header().Add("Vary", "Accept-Encoding")
	w.compressing = true
	w.ResponseWriter.WriteHeader(w.status)
	gz := gzipWriterPool.Get().(*gzip.Writer)
	gz.Reset(w.ResponseWriter)
	w.gz = gz
}

func (w *gzipResponseWriter) finish() {
	if w.decided {
		if w.compressing && w.gz != nil {
			_ = w.gz.Close()
			w.gz.Reset(io.Discard)
			gzipWriterPool.Put(w.gz)
			w.gz = nil
		}
		return
	}
	w.decided = true
	if w.wroteHeader {
		w.ResponseWriter.WriteHeader(w.status)
	}
	if w.buf.Len() > 0 {
		_, _ = w.ResponseWriter.Write(w.buf.Bytes())
		w.buf.Reset()
	}
}

func (w *gzipResponseWriter) Flush() {
	if !w.decided {
		w.decided = true
		if w.wroteHeader {
			w.ResponseWriter.WriteHeader(w.status)
		}
		if w.buf.Len() > 0 {
			_, _ = w.ResponseWriter.Write(w.buf.Bytes())
			w.buf.Reset()
		}
	} else if w.compressing && w.gz != nil {
		_ = w.gz.Flush()
	}
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (w *gzipResponseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	if hj, ok := w.ResponseWriter.(http.Hijacker); ok {
		return hj.Hijack()
	}
	return nil, nil, http.ErrNotSupported
}

// gzipHTTPMiddleware transparently compresses JSON-RPC HTTP responses >= 1 KiB
// when the client sends Accept-Encoding: gzip.
func gzipHTTPMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !acceptsGzip(r) {
			next.ServeHTTP(w, r)
			return
		}
		gw := &gzipResponseWriter{ResponseWriter: w}
		defer gw.finish()
		next.ServeHTTP(gw, r)
	})
}
