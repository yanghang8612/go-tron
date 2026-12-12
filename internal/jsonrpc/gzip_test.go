package jsonrpc

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestAcceptsGzipRFC9110(t *testing.T) {
	tests := []struct {
		name    string
		headers []string
		want    bool
	}{
		{name: "empty", headers: nil, want: false},
		{name: "plain_gzip", headers: []string{"gzip"}, want: true},
		{name: "uppercase_gzip", headers: []string{"GZIP"}, want: true},
		{name: "q_0", headers: []string{"gzip;q=0"}, want: false},
		{name: "q_0_dot", headers: []string{"gzip;q=0."}, want: false},
		{name: "q_0_0", headers: []string{"gzip;q=0.0"}, want: false},
		{name: "q_0_00", headers: []string{"gzip;q=0.00"}, want: false},
		{name: "q_0_000", headers: []string{"gzip;q=0.000"}, want: false},
		{name: "q_0_001", headers: []string{"gzip;q=0.001"}, want: true},
		{name: "q_0_01", headers: []string{"gzip;q=0.01"}, want: true},
		{name: "q_1", headers: []string{"gzip;q=1"}, want: true},
		{name: "q_1_dot", headers: []string{"gzip;q=1."}, want: true},
		{name: "q_1_000", headers: []string{"gzip;q=1.000"}, want: true},
		{name: "uppercase_Q_0", headers: []string{"gzip;Q=0"}, want: false},
		{name: "uppercase_Q_0_5", headers: []string{"gzip;Q=0.5"}, want: true},
		{name: "q_0_0_with_trailing_param", headers: []string{"gzip;q=0.0;foo=bar"}, want: false},
		{name: "q_1_with_deceptive_param", headers: []string{"gzip;q=1;x=q=0"}, want: true},
		{name: "htab_before_q_0", headers: []string{"gzip;\tq=0"}, want: false},
		{name: "htab_around_coding_and_q", headers: []string{"\tgzip\t;\tq=0.5\t"}, want: true},
		{name: "multiple_encodings_br_and_gzip", headers: []string{"br, gzip;q=0.5"}, want: true},
		{name: "multiple_encodings_gzip_rejected", headers: []string{"br, gzip;q=0.00, deflate"}, want: false},
		{name: "multiple_header_lines_accept", headers: []string{"br", "gzip;q=0.5"}, want: true},
		{name: "multiple_header_lines_explicit_reject_after", headers: []string{"gzip", "gzip;q=0"}, want: false},
		{name: "multiple_header_lines_explicit_reject_before", headers: []string{"gzip;q=0", "gzip"}, want: false},
		{name: "invalid_q_alpha", headers: []string{"gzip;q=abc"}, want: false},
		{name: "invalid_q_negative", headers: []string{"gzip;q=-0.1"}, want: false},
		{name: "invalid_q_over_1", headers: []string{"gzip;q=1.5"}, want: false},
		{name: "invalid_q_1_001", headers: []string{"gzip;q=1.001"}, want: false},
		{name: "invalid_q_4_digits_zero", headers: []string{"gzip;q=0.0000"}, want: false},
		{name: "invalid_q_4_digits_nonzero", headers: []string{"gzip;q=0.0001"}, want: false},
		{name: "invalid_q_space_around_eq", headers: []string{"gzip; q = 1"}, want: false},
		{name: "invalid_q_space_before_val", headers: []string{"gzip;q= 1"}, want: false},
		{name: "invalid_duplicate_q", headers: []string{"gzip;q=1;q=0"}, want: false},
		{name: "gzip_q_0_with_wildcard", headers: []string{"gzip;q=0, *"}, want: false},
		{name: "wildcard_only", headers: []string{"*"}, want: false},
		{name: "deflate_only", headers: []string{"deflate, br"}, want: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/", nil)
			for _, h := range tc.headers {
				req.Header.Add("Accept-Encoding", h)
			}
			if got := acceptsGzip(req); got != tc.want {
				t.Fatalf("acceptsGzip(%q) = %v, want %v", tc.headers, got, tc.want)
			}
		})
	}
}

func TestGzipHTTPMiddlewareWeightsAndMultiHeader(t *testing.T) {
	h := gzipHTTPMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(strings.Repeat("x", 1500)))
	}))

	cases := []struct {
		headers  []string
		wantGzip bool
	}{
		{[]string{"gzip;q=0"}, false},
		{[]string{"gzip;q=0."}, false},
		{[]string{"gzip;q=0.0"}, false},
		{[]string{"gzip;q=0.00"}, false},
		{[]string{"gzip;q=0.000"}, false},
		{[]string{"gzip;q=0.001"}, true},
		{[]string{"gzip;q=0.01"}, true},
		{[]string{"gzip;q=1;x=q=0"}, true},
		{[]string{"gzip;q=0.0;foo=bar"}, false},
		{[]string{"br", "gzip;q=0.5"}, true},
		{[]string{"gzip;q=0, *"}, false},
	}

	for _, tc := range cases {
		req := httptest.NewRequest(http.MethodPost, "/", nil)
		for _, hdr := range tc.headers {
			req.Header.Add("Accept-Encoding", hdr)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		gotGzip := rec.Header().Get("Content-Encoding") == "gzip"
		if gotGzip != tc.wantGzip {
			t.Errorf("headers=%q: Content-Encoding=%q, wantGzip=%v", tc.headers, rec.Header().Get("Content-Encoding"), tc.wantGzip)
		}
	}
}
