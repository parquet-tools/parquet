package http

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestHttpReader_ReadContextCancellation(t *testing.T) {
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		if requests == 1 {
			w.Header().Set("Content-Range", "bytes 0-0/2")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write([]byte("x"))
			return
		}
		<-r.Context().Done()
	}))
	defer server.Close()

	reader, err := NewReader(context.Background(), server.URL)
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()

	var _ io.ReaderAt = reader
	require.Equal(t, int64(2), reader.Size())

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err = reader.ReadAtContext(ctx, make([]byte, 1), 0)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	var nilCtx context.Context
	_, err = NewReader(nilCtx, server.URL)
	require.ErrorContains(t, err, "context is nil")
	_, err = reader.ReadAtContext(nilCtx, make([]byte, 1), 0)
	require.ErrorContains(t, err, "context is nil")
	_, err = reader.ReadAtContext(context.Background(), make([]byte, 1), -1)
	require.ErrorContains(t, err, "negative offset")
}

// Mock data for testing
var testData = []byte("Hello, this is test data for HTTP reader testing with parquet file content simulation")

// testSize is len(testData) as it appears in a Content-Range header.
var testSize = strconv.Itoa(len(testData))

// Helper function to create a test HTTP server that supports range requests
func createTestServer() *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(serveRange))
}

// serveRange answers a single-range request for testData.
func serveRange(w http.ResponseWriter, r *http.Request) {
	rangeHeader := r.Header.Get("Range")

	if rangeHeader == "" {
		// No range header - return full content
		w.Header().Set("Content-Length", strconv.Itoa(len(testData)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(testData)
		return
	}

	// Parse range header: "bytes=start-end"
	rangeStr := strings.TrimPrefix(rangeHeader, "bytes=")
	parts := strings.Split(rangeStr, "-")
	if len(parts) != 2 {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	start, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	end, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	// Validate range
	if start < 0 || end >= int64(len(testData)) || start > end {
		w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
		return
	}

	// Set range response headers
	w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(testData)))
	w.Header().Set("Content-Length", strconv.FormatInt(end-start+1, 10))
	w.WriteHeader(http.StatusPartialContent)

	// Write the requested range
	_, _ = w.Write(testData[start : end+1])
}

// createProbedServer answers the first request, the constructor's size probe, and hands every later request to respond.
func createProbedServer(respond http.HandlerFunc) *httptest.Server {
	// Counting rather than matching the probe's range keeps a one-byte read at offset 0 on respond.
	var probed atomic.Bool
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if probed.CompareAndSwap(false, true) {
			serveRange(w, r)
			return
		}
		respond(w, r)
	}))
}

// rangeResponse answers 206 with contentRange and body, declaring contentLength, or chunked when it is negative.
func rangeResponse(contentRange string, body []byte, contentLength int) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		if contentRange != "" {
			w.Header().Set("Content-Range", contentRange)
		}
		if contentLength >= 0 {
			w.Header().Set("Content-Length", strconv.Itoa(contentLength))
		}
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(body)
		if contentLength < 0 {
			// Flushing before the handler returns stops the server from adding a Content-Length.
			w.(http.Flusher).Flush()
		}
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// Helper function to create a test HTTP server that does NOT support range requests
func createNonRangeServer() *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Ignore range header and return full content
		w.Header().Set("Content-Length", strconv.Itoa(len(testData)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(testData)
	}))
}

// Helper function to create a server that returns malformed Content-Range headers
func createMalformedRangeServer() *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Range", "malformed-range-header")
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write([]byte("test"))
	}))
}

// Helper function to create a server with unparseable size in Content-Range
func createUnparseableSizeServer() *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Range", "bytes 0-0/notanumber")
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write([]byte("x"))
	}))
}

func TestHttpReader_Close(t *testing.T) {
	server := createTestServer()
	defer server.Close()

	reader, err := NewReader(context.Background(), server.URL)
	require.NoError(t, err)
	require.NoError(t, reader.Close())
	require.NoError(t, reader.Close())
}

// closeRecordingTransport records whether http.Client.CloseIdleConnections reached it.
type closeRecordingTransport struct {
	http.RoundTripper
	closed atomic.Bool
}

func (c *closeRecordingTransport) CloseIdleConnections() { c.closed.Store(true) }

// connCounts counts the connections a server has opened and seen closed.
type connCounts struct {
	opened, closed atomic.Int64
}

// allClosed reports whether every connection the server opened has closed.
func (c *connCounts) allClosed() bool {
	opened := c.opened.Load()
	return opened > 0 && c.closed.Load() == opened
}

// connCloseServer serves handler and counts its connections.
func connCloseServer(handler http.HandlerFunc) (*httptest.Server, *connCounts) {
	var counts connCounts
	server := httptest.NewUnstartedServer(handler)
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		switch state {
		case http.StateNew:
			counts.opened.Add(1)
		case http.StateClosed:
			counts.closed.Add(1)
		}
	}
	server.Start()
	return server, &counts
}

func TestNewReaderReusesProbeConnection(t *testing.T) {
	// The probe's one body byte arrives after its headers, so closing the body unread would drop the connection.
	server, conns := connCloseServer(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Range") != "bytes=0-0" {
			serveRange(w, r)
			return
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-0/%d", len(testData)))
		w.Header().Set("Content-Length", "1")
		w.WriteHeader(http.StatusPartialContent)
		w.(http.Flusher).Flush()
		time.Sleep(50 * time.Millisecond)
		_, _ = w.Write(testData[:1])
	})
	defer server.Close()

	reader, err := NewReader(context.Background(), server.URL)
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()
	_, err = reader.ReadAt(make([]byte, 4), 0)
	require.NoError(t, err)
	// NewReader reads the probe's body to the end, so its connection serves the first read.
	require.Equal(t, int64(1), conns.opened.Load())
}

func TestNewReaderRejectsProbeWithoutDraining(t *testing.T) {
	testCases := map[string]struct {
		status int
		errMsg string
	}{
		"ignores-range": {status: http.StatusOK, errMsg: "does not support range"},
		"forbidden":     {status: http.StatusForbidden, errMsg: "HTTP status 403"},
		"server-error":  {status: http.StatusInternalServerError, errMsg: "HTTP status 500"},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			release := make(chan struct{})
			// The server sends its headers and one body byte, then stalls until the test ends.
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Length", "1024")
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte("x"))
				w.(http.Flusher).Flush()
				<-release
			}))
			defer server.Close()
			defer close(release)

			done := make(chan error, 1)
			go func() {
				_, err := NewReader(context.Background(), server.URL)
				done <- err
			}()
			select {
			case err := <-done:
				require.ErrorContains(t, err, tc.errMsg)
			case <-time.After(2 * time.Second):
				t.Fatal("NewReader waited for the rejected probe's body")
			}
		})
	}
}

func TestHttpReader_CloseReleasesOwnedConnections(t *testing.T) {
	testCases := map[string]struct {
		handler http.HandlerFunc
		opts    []Option
		errMsg  string
	}{
		"shared-default-clone": {handler: serveRange},
		"dedicated-transport":  {handler: serveRange, opts: []Option{WithDedicatedTransport(true)}},
		"failed-probe": {
			handler: func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) },
			errMsg:  "does not support range",
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			server, conns := connCloseServer(tc.handler)
			defer server.Close()

			reader, err := NewReader(context.Background(), server.URL, tc.opts...)
			if tc.errMsg != "" {
				require.ErrorContains(t, err, tc.errMsg)
			} else {
				require.NoError(t, err)
				// The read leaves its connection idle in the reader's transport until Close.
				_, err = reader.ReadAt(make([]byte, 4), 0)
				require.NoError(t, err)
				require.NoError(t, reader.Close())
			}
			require.Eventually(t, conns.allClosed, 5*time.Second, 10*time.Millisecond)
		})
	}

	t.Run("caller-client-left-open", func(t *testing.T) {
		server := createTestServer()
		defer server.Close()
		transport := &closeRecordingTransport{RoundTripper: http.DefaultTransport}
		reader, err := NewReader(context.Background(), server.URL, WithClient(&http.Client{Transport: transport}))
		require.NoError(t, err)
		require.NoError(t, reader.Close())
		require.False(t, transport.closed.Load())
	})
}

func TestHttpReader_ReadAt(t *testing.T) {
	server := createTestServer()
	defer server.Close()

	reader, err := NewReader(context.Background(), server.URL)
	require.NoError(t, err)
	require.Equal(t, int64(len(testData)), reader.Size())

	buf := make([]byte, 10)
	n, err := reader.ReadAt(buf, 0)
	require.NoError(t, err)
	require.Equal(t, 10, n)
	require.Equal(t, testData[:10], buf)

	buf2 := make([]byte, 10)
	n, err = reader.ReadAt(buf2, 20)
	require.NoError(t, err)
	require.Equal(t, 10, n)
	require.Equal(t, testData[20:30], buf2)

	single := make([]byte, 1)
	n, err = reader.ReadAt(single, 0)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Equal(t, testData[0], single[0])
}

func TestNewHttpReader(t *testing.T) {
	tests := []struct {
		name               string
		setupServer        func() (string, func()) // returns URL and cleanup function
		dedicatedTransport bool
		ignoreTLS          bool
		extraHeaders       map[string]string
		errMsg             string // empty string means no error expected
	}{
		{
			name: "success",
			setupServer: func() (string, func()) {
				server := createTestServer()
				return server.URL, server.Close
			},
			dedicatedTransport: false,
			ignoreTLS:          false,
			extraHeaders:       nil,
			errMsg:             "",
		},
		{
			name: "dedicated_transport",
			setupServer: func() (string, func()) {
				server := createTestServer()
				return server.URL, server.Close
			},
			dedicatedTransport: true,
			ignoreTLS:          false,
			extraHeaders:       nil,
			errMsg:             "",
		},
		{
			name: "ignore_tls_error",
			setupServer: func() (string, func()) {
				server := createTestServer()
				return server.URL, server.Close
			},
			dedicatedTransport: false,
			ignoreTLS:          true,
			extraHeaders:       nil,
			errMsg:             "",
		},
		{
			name: "with_extra_headers",
			setupServer: func() (string, func()) {
				server := createTestServer()
				return server.URL, server.Close
			},
			dedicatedTransport: false,
			ignoreTLS:          false,
			extraHeaders: map[string]string{
				"Authorization": "Bearer token",
				"User-Agent":    "test-agent",
			},
			errMsg: "",
		},
		{
			name: "invalid_url",
			setupServer: func() (string, func()) {
				return "not-a-valid-url", func() {}
			},
			dedicatedTransport: false,
			ignoreTLS:          false,
			extraHeaders:       nil,
			errMsg:             "", // Any error is acceptable for invalid URL
		},
		{
			name: "malformed_content_range",
			setupServer: func() (string, func()) {
				server := createMalformedRangeServer()
				return server.URL, server.Close
			},
			dedicatedTransport: false,
			ignoreTLS:          false,
			extraHeaders:       nil,
			errMsg:             "invalid Content-Range",
		},
		{
			name: "no_range_support",
			setupServer: func() (string, func()) {
				server := createNonRangeServer()
				return server.URL, server.Close
			},
			dedicatedTransport: false,
			ignoreTLS:          false,
			extraHeaders:       nil,
			errMsg:             "does not support range",
		},
		{
			name: "unparseable_content_range_size",
			setupServer: func() (string, func()) {
				server := createUnparseableSizeServer()
				return server.URL, server.Close
			},
			dedicatedTransport: false,
			ignoreTLS:          false,
			extraHeaders:       nil,
			errMsg:             "invalid Content-Range",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			url, cleanup := tt.setupServer()
			defer cleanup()

			reader, err := NewReader(
				context.Background(),
				url,
				WithDedicatedTransport(tt.dedicatedTransport),
				WithInsecureSkipVerify(tt.ignoreTLS),
				WithHeaders(tt.extraHeaders),
			)

			if tt.errMsg != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.errMsg)
			} else if tt.name == "invalid_url" {
				// For invalid URL, just expect an error
				require.Error(t, err)
				require.Contains(t, err.Error(), "unsupported protocol scheme")
			} else {
				require.NoError(t, err)
				require.NotNil(t, reader)
			}
		})
	}
}

func TestNewHttpReader_ProbeResponse(t *testing.T) {
	tests := []struct {
		name         string
		status       int
		contentRange string
		extraRange   string // a second Content-Range value, when set
		body         string
		wantSize     int64
		errMsg       string
	}{
		{name: "exact_range", status: http.StatusPartialContent, contentRange: "bytes 0-0/85", body: "x", wantSize: 85},
		{name: "longer_range", status: http.StatusPartialContent, contentRange: "bytes 0-84/85", body: strings.Repeat("x", 85), wantSize: 85},
		{name: "mixed_case_unit", status: http.StatusPartialContent, contentRange: "Bytes 0-0/85", body: "x", wantSize: 85},
		{name: "body_shorter_than_range", status: http.StatusPartialContent, contentRange: "bytes 0-84/85", body: "x", errMsg: "Content-Length 1 does not match"},
		{name: "error_status", status: http.StatusForbidden, contentRange: "bytes 0-0/85", body: "<Error>AccessDenied</Error>", errMsg: "HTTP status 403"},
		{name: "range_ignored", status: http.StatusOK, contentRange: "bytes 0-0/85", body: "x", errMsg: "does not support range"},
		{name: "empty_object", status: http.StatusRequestedRangeNotSatisfiable, contentRange: "bytes */0", errMsg: "HTTP status 416"},
		{name: "no_unit", status: http.StatusPartialContent, contentRange: "garbage/85", errMsg: "invalid Content-Range"},
		{name: "negative_size", status: http.StatusPartialContent, contentRange: "bytes 0-0/-1", errMsg: "invalid Content-Range"},
		{name: "zero_size", status: http.StatusPartialContent, contentRange: "bytes 0-0/0", errMsg: "invalid Content-Range"},
		{name: "unknown_size", status: http.StatusPartialContent, contentRange: "bytes 0-0/*", errMsg: "has no object size"},
		{name: "wrong_start", status: http.StatusPartialContent, contentRange: "bytes 5-5/85", errMsg: "starts at 5"},
		{name: "two_content_ranges", status: http.StatusPartialContent, contentRange: "bytes 0-0/85", extraRange: "bytes 0-0/120", body: "x", errMsg: "2 Content-Range headers"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Range", tt.contentRange)
				if tt.extraRange != "" {
					w.Header().Add("Content-Range", tt.extraRange)
				}
				w.WriteHeader(tt.status)
				_, _ = w.Write([]byte(tt.body))
			}))
			defer server.Close()

			// A presigned URL carries credentials in its path and query, which errors must not repeat.
			reader, err := NewReader(context.Background(), server.URL+"/key.parquet?X-Amz-Signature=secret")
			if tt.errMsg != "" {
				require.ErrorContains(t, err, tt.errMsg)
				require.Contains(t, err.Error(), server.URL+"/key.parquet")
				require.NotContains(t, err.Error(), "secret")
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.wantSize, reader.Size())
		})
	}
}

func TestNewHttpReaderWithClient(t *testing.T) {
	server := createTestServer()
	defer server.Close()

	customClient := &http.Client{}
	reader, err := NewReader(context.Background(), server.URL, WithClient(customClient))
	require.NoError(t, err)
	require.NotNil(t, reader)
	require.Equal(t, customClient, reader.httpClient)

	// Verify reading works
	buf := make([]byte, 10)
	n, err := reader.ReadAt(buf, 0)
	require.NoError(t, err)
	require.Equal(t, 10, n)
	require.Equal(t, testData[:10], buf)
}

func TestNewHttpReaderWithClient_NilClient(t *testing.T) {
	_, err := NewReader(context.Background(), "http://example.com", WithClient(nil))
	require.Error(t, err)
	require.Contains(t, err.Error(), "client must not be nil")
}

func TestNewHttpReaderWithClient_ExtraHeaders(t *testing.T) {
	var receivedHeaders http.Header
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		receivedHeaders = r.Header.Clone()
		w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-0/%d", len(testData)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(testData[:1])
	}))
	defer server.Close()

	headers := map[string]string{
		"X-Custom-Header": "custom-value",
		"Authorization":   "Bearer test-token",
	}
	reader, err := NewReader(context.Background(), server.URL, WithClient(&http.Client{}), WithHeaders(headers))
	require.NoError(t, err)
	require.NotNil(t, reader)

	// Verify extra headers were sent during creation
	require.Equal(t, "custom-value", receivedHeaders.Get("X-Custom-Header"))
	require.Equal(t, "Bearer test-token", receivedHeaders.Get("Authorization"))
}

// A file server with net/http's own range handling reads, and a page that ignores Range is rejected.
func TestHttpReader_StandardServers(t *testing.T) {
	fileServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.ServeContent(w, r, "file.parquet", time.Time{}, bytes.NewReader(testData))
	}))
	defer fileServer.Close()
	reader, err := NewReader(context.Background(), fileServer.URL)
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()
	buf := make([]byte, 4)
	_, err = reader.ReadAt(buf, 7)
	require.NoError(t, err)
	require.Equal(t, testData[7:11], buf)

	page := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("<html>a page that ignores Range</html>"))
	}))
	defer page.Close()
	_, err = NewReader(context.Background(), page.URL)
	require.ErrorContains(t, err, "does not support range")
}

func TestHttpReader_ReadWithExtraHeaders(t *testing.T) {
	var receivedHeaders http.Header
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		receivedHeaders = r.Header
		w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-0/%d", len(testData)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(testData[:1])
	}))
	defer server.Close()

	headers := map[string]string{
		"X-Custom-Header": "custom-value",
		"Authorization":   "Bearer test-token",
	}
	reader, err := NewReader(context.Background(), server.URL, WithHeaders(headers))
	require.NoError(t, err)

	buf := make([]byte, 1)
	_, err = reader.ReadAt(buf, 0)
	require.NoError(t, err)

	// Verify extra headers were sent with the ReadAt request
	require.Equal(t, "custom-value", receivedHeaders.Get("X-Custom-Header"))
	require.Equal(t, "Bearer test-token", receivedHeaders.Get("Authorization"))
}

func TestHttpReader_ReadRejectsBadResponses(t *testing.T) {
	partial := func(contentRange string, body []byte) http.HandlerFunc {
		return rangeResponse(contentRange, body, len(body))
	}
	chunked := func(contentRange string, body []byte) http.HandlerFunc {
		return rangeResponse(contentRange, body, -1)
	}
	tests := []struct {
		name    string
		respond http.HandlerFunc
		err     error
		errMsg  string
	}{
		{
			name: "error_status",
			respond: func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte("<Error>AccessDenied</Error>"))
			},
			errMsg: "unexpected HTTP status 403",
		},
		{
			name: "range_ignored",
			respond: func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(testData)
			},
			errMsg: "unexpected HTTP status 200",
		},
		{name: "missing_content_range", respond: partial("", testData[10:15]), errMsg: `invalid Content-Range ""`},
		{name: "wrong_unit", respond: partial("items 10-14/"+testSize, testData[10:15]), errMsg: "invalid Content-Range"},
		{name: "missing_size", respond: partial("bytes 10-14", testData[10:15]), errMsg: "invalid Content-Range"},
		{name: "unparseable_end", respond: partial("bytes 10-x/"+testSize, testData[10:15]), errMsg: "invalid Content-Range"},
		{name: "end_before_start", respond: partial("bytes 10-9/"+testSize, testData[10:15]), errMsg: "invalid Content-Range"},
		{name: "signed_position", respond: partial("bytes +10-14/"+testSize, testData[10:15]), errMsg: "invalid Content-Range"},
		{name: "end_beyond_total", respond: partial("bytes 10-14/12", testData[10:15]), errMsg: "invalid Content-Range"},
		{name: "end_at_total", respond: partial("bytes 10-14/14", testData[10:15]), errMsg: "invalid Content-Range"},
		{name: "unparseable_total", respond: partial("bytes 10-14/x", testData[10:15]), errMsg: "invalid Content-Range"},
		{name: "total_changed", respond: partial("bytes 10-14/120", testData[10:15]), errMsg: "reports size 120, want " + testSize},
		{name: "unknown_total_past_size", respond: partial("bytes 10-"+testSize+"/*", testData[10:]), errMsg: "past size " + testSize},
		{name: "unknown_total_max_last_byte", respond: partial("bytes 10-9223372036854775807/*", testData[10:]), errMsg: "past size " + testSize},
		{name: "wrong_start", respond: partial("bytes 0-4/"+testSize, testData[0:5]), errMsg: "starts at 0"},
		{
			name: "two_content_ranges",
			respond: func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Add("Content-Range", "bytes 10-14/"+testSize)
				w.Header().Add("Content-Range", "bytes 20-24/"+testSize)
				w.Header().Set("Content-Length", "5")
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(testData[20:25])
			},
			errMsg: "2 Content-Range headers",
		},
		{name: "body_longer_than_range", respond: partial("bytes 10-14/"+testSize, testData[10:20]), errMsg: "Content-Length 10 does not match"},
		{name: "body_shorter_than_range", respond: partial("bytes 10-20/"+testSize, testData[10:15]), errMsg: "Content-Length 5 does not match"},
		{name: "empty_body", respond: partial("bytes 10-14/"+testSize, nil), errMsg: "Content-Length 0 does not match"},
		// The server declares the whole range but disconnects after the bytes the read needs.
		{name: "truncated_longer_range", respond: rangeResponse("bytes 10-20/"+testSize, testData[10:15], 11), err: io.ErrUnexpectedEOF},
		{name: "chunked_body_longer_than_range", respond: chunked("bytes 10-14/"+testSize, testData[10:20]), errMsg: "body is longer than the 5 bytes"},
		{name: "chunked_body_shorter_than_range", respond: chunked("bytes 10-20/"+testSize, testData[10:15]), err: io.ErrUnexpectedEOF},
		{name: "chunked_body_shorter_than_read", respond: chunked("bytes 10-14/"+testSize, testData[10:13]), err: io.ErrUnexpectedEOF},
		{name: "chunked_empty_body", respond: chunked("bytes 10-14/"+testSize, nil), err: io.ErrUnexpectedEOF},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := createProbedServer(tt.respond)
			defer server.Close()

			reader, err := NewReader(context.Background(), server.URL)
			require.NoError(t, err)

			n, err := reader.ReadAt(make([]byte, 5), 10)
			if tt.err != nil {
				require.ErrorIs(t, err, tt.err)
			} else {
				require.ErrorContains(t, err, tt.errMsg)
			}
			require.ErrorContains(t, err, "remote ["+server.URL+"]")
			require.Zero(t, n)
		})
	}
}

func TestHttpReader_ReadServedRangeLength(t *testing.T) {
	tests := []struct {
		name         string
		offset       int64
		contentRange string
		body         []byte
		chunked      bool
		want         []byte
	}{
		{name: "longer_than_requested", offset: 10, contentRange: "bytes 10-20/" + testSize, body: testData[10:21], want: testData[10:15]},
		{name: "unknown_total", offset: 10, contentRange: "bytes 10-14/*", body: testData[10:15], want: testData[10:15]},
		{name: "unknown_total_at_last_byte", offset: 80, contentRange: "bytes 80-84/*", body: testData[80:], want: testData[80:]},
		{name: "mixed_case_unit", offset: 10, contentRange: "Bytes 10-14/" + testSize, body: testData[10:15], want: testData[10:15]},
		{name: "upper_case_unit", offset: 10, contentRange: "BYTES 10-14/" + testSize, body: testData[10:15], want: testData[10:15]},
		{name: "chunked_exact", offset: 10, contentRange: "bytes 10-14/" + testSize, body: testData[10:15], chunked: true, want: testData[10:15]},
		{name: "chunked_longer_than_requested", offset: 10, contentRange: "bytes 10-20/" + testSize, body: testData[10:21], chunked: true, want: testData[10:15]},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			contentLength := len(tt.body)
			if tt.chunked {
				contentLength = -1
			}
			server := createProbedServer(rangeResponse(tt.contentRange, tt.body, contentLength))
			defer server.Close()

			reader, err := NewReader(context.Background(), server.URL)
			require.NoError(t, err)

			buf := make([]byte, 5)
			n, err := reader.ReadAt(buf, tt.offset)
			require.NoError(t, err)
			require.Equal(t, tt.want, buf[:n])
		})
	}

	// Shorter-than-requested server range triggers a follow-up request to fulfill ReadAt.
	t.Run("shorter_than_requested_loops", func(t *testing.T) {
		var reqs atomic.Int32
		server := createProbedServer(func(w http.ResponseWriter, _ *http.Request) {
			if reqs.Add(1) == 1 {
				rangeResponse("bytes 10-12/"+testSize, testData[10:13], 3)(w, nil)
				return
			}
			rangeResponse("bytes 13-14/"+testSize, testData[13:15], 2)(w, nil)
		})
		defer server.Close()

		reader, err := NewReader(context.Background(), server.URL)
		require.NoError(t, err)
		buf := make([]byte, 5)
		n, err := reader.ReadAt(buf, 10)
		require.NoError(t, err)
		require.Equal(t, 5, n)
		require.Equal(t, testData[10:15], buf)
		require.Equal(t, int32(2), reqs.Load())
	})
}

func TestHttpReader_ReadOneByteAtStart(t *testing.T) {
	// This read sends the same Range as the constructor's probe, so its bad response must still reach the reader.
	server := createProbedServer(rangeResponse("bytes 1-1/"+testSize, testData[1:2], 1))
	defer server.Close()

	reader, err := NewReader(context.Background(), server.URL)
	require.NoError(t, err)

	n, err := reader.ReadAt(make([]byte, 1), 0)
	require.ErrorContains(t, err, "starts at 1")
	require.Zero(t, n)
}

func TestHttpReader_ReadPastDeclaredLength(t *testing.T) {
	// A fake transport sends DATA past Content-Length, as HTTP/2 can; Go reports it
	// only on a later read, and an HTTP/1 test server cannot send it.
	tests := []struct {
		name   string
		body   io.Reader
		errMsg string
	}{
		{name: "extra_bytes", body: bytes.NewReader(testData[10:16]), errMsg: "body is longer than the 5 bytes"},
		{
			name:   "transport_error",
			body:   io.MultiReader(bytes.NewReader(testData[10:15]), iotest.ErrReader(errors.New("server replied with more than declared Content-Length"))),
			errMsg: "more than declared Content-Length",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			probed := false
			client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				resp := &http.Response{StatusCode: http.StatusPartialContent, Header: http.Header{}, Request: r}
				if !probed {
					probed = true
					resp.Header.Set("Content-Range", "bytes 0-0/"+testSize)
					resp.ContentLength, resp.Body = 1, io.NopCloser(bytes.NewReader(testData[:1]))
					return resp, nil
				}
				resp.Header.Set("Content-Range", "bytes 10-14/"+testSize)
				resp.ContentLength, resp.Body = 5, io.NopCloser(tt.body)
				return resp, nil
			})}

			reader, err := NewReader(context.Background(), "http://example.test/key.parquet", WithClient(client))
			require.NoError(t, err)

			n, err := reader.ReadAt(make([]byte, 5), 10)
			require.ErrorContains(t, err, tt.errMsg)
			require.Zero(t, n)
		})
	}
}

func TestHttpReader_ReadWithoutRequest(t *testing.T) {
	size := int64(len(testData))
	tests := []struct {
		name   string
		offset int64
		buf    []byte
		err    error
	}{
		{name: "at_end", offset: size, buf: make([]byte, 10), err: io.EOF},
		{name: "empty_buffer_at_end", offset: size, buf: nil, err: nil},
		{name: "empty_buffer", offset: 10, buf: nil, err: nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var requests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				serveRange(w, r)
			}))
			defer server.Close()

			reader, err := NewReader(context.Background(), server.URL)
			require.NoError(t, err)

			n, err := reader.ReadAt(tt.buf, tt.offset)
			require.Equal(t, tt.err, err) // io.EOF must not be wrapped
			require.Zero(t, n)
			require.Equal(t, int32(1), requests.Load(), "only the constructor's probe should reach the server")
		})
	}
}

func TestHttpReader_ReadPastEnd(t *testing.T) {
	server := createTestServer()
	defer server.Close()

	reader, err := NewReader(context.Background(), server.URL)
	require.NoError(t, err)

	// The request is capped at the remaining bytes, so the server sees a satisfiable range and returns io.EOF.
	buf := make([]byte, 10)
	n, err := reader.ReadAt(buf, int64(len(testData))-3)
	require.Equal(t, io.EOF, err)
	require.Equal(t, testData[len(testData)-3:], buf[:n])

	n, err = reader.ReadAt(buf, int64(len(testData)))
	require.Equal(t, io.EOF, err)
	require.Zero(t, n)

	data, err := io.ReadAll(io.NewSectionReader(reader, 0, reader.Size()))
	require.NoError(t, err)
	require.Equal(t, testData, data)
}

func TestHttpReader_ReadServerDown(t *testing.T) {
	server := createTestServer()

	reader, err := NewReader(context.Background(), server.URL)
	require.NoError(t, err)

	// Shut down the server so ReadAt's client.Do fails
	server.Close()

	buf := make([]byte, 10)
	_, err = reader.ReadAt(buf, 0)
	require.Error(t, err)
	require.Contains(t, err.Error(), "connection refused")
}

func TestNewHttpReader_ConcurrentSafety(t *testing.T) {
	server := createTestServer()
	defer server.Close()

	const numGoroutines = 32
	results := make(chan error, numGoroutines)

	for i := 0; i < numGoroutines; i++ {
		go func(idx int) {
			dedicatedTransport := idx%2 == 0
			ignoreTLS := idx%3 == 0

			reader, err := NewReader(
				context.Background(),
				server.URL,
				WithDedicatedTransport(dedicatedTransport),
				WithInsecureSkipVerify(ignoreTLS),
			)
			if err != nil {
				results <- err
				return
			}
			defer func() {
				_ = reader.Close()
			}()

			buf := make([]byte, 5)
			off := int64(idx % (len(testData) - 5))
			if _, err := reader.ReadAt(buf, off); err != nil {
				results <- err
				return
			}
			results <- nil
		}(i)
	}

	for i := 0; i < numGoroutines; i++ {
		require.NoError(t, <-results)
	}
}

func TestHttpReader_ReadUsesReadFull(t *testing.T) {
	server := createTestServer()
	defer server.Close()

	reader, err := NewReader(context.Background(), server.URL)
	require.NoError(t, err)

	buf := make([]byte, 10)
	n, err := reader.ReadAt(buf, 0)
	require.NoError(t, err)
	require.Equal(t, 10, n)
	require.Equal(t, testData[:10], buf)
}

func TestHttpReader_RequestErrors(t *testing.T) {
	client := &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, context.DeadlineExceeded
	})}
	for _, phase := range []struct {
		name string
		run  func(string) error
	}{
		{"probe", func(uri string) error {
			_, err := NewReader(context.Background(), uri, WithClient(client))
			return err
		}},
		{"read", func(uri string) error {
			r := &Reader{url: uri, httpClient: client, size: 1}
			_, err := r.ReadAt(make([]byte, 1), 0)
			return err
		}},
	} {
		t.Run(phase.name, func(t *testing.T) {
			const uri = "https://user:password@store.example:8443/private%2Fkey?X-Amz-Signature=secret#fragment"
			err := phase.run(uri)
			require.ErrorIs(t, err, context.DeadlineExceeded)
			var urlErr *url.Error
			require.ErrorAs(t, err, &urlErr)
			require.True(t, urlErr.Timeout())
			require.EqualError(t, err, `Get "https://store.example:8443/private%2Fkey": context deadline exceeded`)
			for _, malformed := range []string{"https://store.example/%zz?X-Amz-Signature=secret", strings.TrimSuffix(uri, "#fragment") + "\n"} {
				err := phase.run(malformed)
				require.ErrorAs(t, err, &urlErr)
				require.NotContains(t, err.Error(), "secret")
				require.EqualError(t, err, `parse "<redacted>": invalid request URL`)
			}
		})
	}
}

func TestHttpReader_RedirectErrors(t *testing.T) {
	t.Run("malformed location", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Location", "https://cdn.example/%zz?X-Amz-Signature=secret")
			w.WriteHeader(http.StatusFound)
		}))
		defer server.Close()
		_, err := NewReader(context.Background(), server.URL+"/start", WithClient(server.Client()))
		require.EqualError(t, err, fmt.Sprintf("Get %q: invalid redirect URL", server.URL+"/start"))
		require.NotContains(t, err.Error(), "secret")
	})

	t.Run("relative location after host change", func(t *testing.T) {
		next := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Location", "/second?X-Amz-Signature=secret")
			w.WriteHeader(http.StatusFound)
		}))
		defer next.Close()
		first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, next.URL+"/first", http.StatusFound)
		}))
		defer first.Close()
		client := first.Client()
		rejected := errors.New("policy rejected URL with X-Amz-Signature=secret")
		client.CheckRedirect = func(_ *http.Request, via []*http.Request) error {
			if len(via) == 2 {
				return rejected
			}
			return nil
		}
		_, err := NewReader(context.Background(), first.URL, WithClient(client))
		var urlErr *url.Error
		require.ErrorAs(t, err, &urlErr)
		require.Equal(t, next.URL+"/second", urlErr.URL)
		require.ErrorIs(t, err, rejected)
		require.ErrorContains(t, err, "redirect rejected")
		require.NotContains(t, err.Error(), "secret")
	})
}

func TestHttpReader_TransportDiagnostics(t *testing.T) {
	t.Run("untrusted certificate", func(t *testing.T) {
		server := httptest.NewTLSServer(http.NotFoundHandler())
		defer server.Close()
		_, err := NewReader(context.Background(), server.URL+"/key?sig=secret", WithClient(&http.Client{}))
		require.ErrorContains(t, err, "x509:")
		require.NotContains(t, err.Error(), "secret")
	})
	t.Run("redirect limit", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "/loop?sig=secret", http.StatusFound)
		}))
		defer server.Close()
		_, err := NewReader(context.Background(), server.URL, WithClient(server.Client()))
		require.ErrorContains(t, err, "stopped after 10 redirects")
		require.NotContains(t, err.Error(), "secret")
	})
	t.Run("client timeout with inner client", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			<-r.Context().Done()
		}))
		defer server.Close()
		client := &http.Client{
			Transport: roundTripFunc(server.Client().Do),
			Timeout:   50 * time.Millisecond,
		}
		_, err := NewReader(context.Background(), server.URL+"/key?X-Amz-Signature=secret", WithClient(client))
		require.EqualError(t, err, fmt.Sprintf("Get %q: HTTP request failed", server.URL+"/key"))
		require.ErrorIs(t, err, context.DeadlineExceeded)
		var urlErr *url.Error
		require.ErrorAs(t, err, &urlErr)
		require.True(t, urlErr.Timeout())
	})
	t.Run("client timeout", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			<-r.Context().Done()
		}))
		defer server.Close()
		client := server.Client()
		client.Timeout = 50 * time.Millisecond
		_, err := NewReader(context.Background(), server.URL+"/key?sig=secret", WithClient(client))
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorContains(t, err, "Client.Timeout exceeded while awaiting headers")
		require.NotContains(t, err.Error(), "secret")
	})
}

func TestReaderCloseContext(t *testing.T) {
	r := new(Reader)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, r.CloseContext(ctx), context.Canceled)
	require.NoError(t, r.CloseContext(t.Context()))
	var missing context.Context
	require.Error(t, r.CloseContext(missing))
}

// useDefaultTransport replaces http.DefaultTransport for one test, as a host application can.
func useDefaultTransport(t *testing.T, rt http.RoundTripper) {
	t.Helper()
	saved := http.DefaultTransport
	http.DefaultTransport = rt
	t.Cleanup(func() { http.DefaultTransport = saved })
}

func TestNewReaderWithReplacedDefaultTransport(t *testing.T) {
	plain := createTestServer()
	defer plain.Close()
	secure := httptest.NewTLSServer(http.HandlerFunc(serveRange))
	defer secure.Close()
	// This server accepts any client certificate, and a client certificate is used even without verification.
	mutual := httptest.NewUnstartedServer(http.HandlerFunc(serveRange))
	mutual.TLS = &tls.Config{ClientAuth: tls.RequireAnyClientCert}
	mutual.StartTLS()
	defer mutual.Close()
	withClientCert := &http.Transport{TLSClientConfig: &tls.Config{Certificates: mutual.TLS.Certificates}}
	// Instrumentation such as OpenTelemetry wraps the default transport in its own type.
	wrapped := roundTripFunc(http.DefaultTransport.RoundTrip)

	tests := []struct {
		name      string
		transport http.RoundTripper
		url       string
		opts      []Option
	}{
		{"wrapped transport", wrapped, plain.URL, nil},
		{"wrapped transport, skip verify", wrapped, secure.URL, []Option{WithInsecureSkipVerify(true)}},
		{"typed nil transport", (*http.Transport)(nil), plain.URL, nil},
		// The test server's client transport trusts only that server's certificate.
		{"transport trusting a custom CA", secure.Client().Transport, secure.URL, nil},
		{"transport with a client certificate, skip verify", withClientCert, mutual.URL, []Option{WithInsecureSkipVerify(true)}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			useDefaultTransport(t, tt.transport)
			var reader *Reader
			var err error
			require.NotPanics(t, func() { reader, err = NewReader(context.Background(), tt.url, tt.opts...) })
			require.NoError(t, err)
			defer func() { require.NoError(t, reader.Close()) }()

			buf := make([]byte, 5)
			_, err = reader.ReadAt(buf, 3)
			require.NoError(t, err)
			require.Equal(t, testData[3:8], buf)
		})
	}
	// Skipping verification for a reader must leave the host's transport verifying.
	require.False(t, withClientCert.TLSClientConfig.InsecureSkipVerify)
}

func TestNewTransport(t *testing.T) {
	host := &http.Transport{IdleConnTimeout: time.Minute, TLSClientConfig: &tls.Config{ServerName: "host"}}
	tests := []struct {
		name           string
		defaultRT      http.RoundTripper
		dedicated      bool
		wantIdle       time.Duration
		wantProxy      bool
		wantServerName string // empty when no TLS config is set
	}{
		{"copies the default transport", host, false, time.Minute, false, "host"},
		{"dedicated uses net/http defaults", host, true, 90 * time.Second, true, ""},
		{"wrapped default transport", roundTripFunc(host.RoundTrip), false, 90 * time.Second, true, ""},
		{"typed nil default transport", (*http.Transport)(nil), false, 90 * time.Second, true, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			useDefaultTransport(t, tt.defaultRT)
			got := newTransport(tt.dedicated)
			require.NotSame(t, host, got)
			require.Equal(t, tt.wantIdle, got.IdleConnTimeout)
			require.Equal(t, tt.wantProxy, got.Proxy != nil)
			if tt.wantServerName == "" {
				require.Nil(t, got.TLSClientConfig)
				return
			}
			require.NotSame(t, host.TLSClientConfig, got.TLSClientConfig)
			require.Equal(t, tt.wantServerName, got.TLSClientConfig.ServerName)
		})
	}
}

func TestReaderSendsOneRangeHeader(t *testing.T) {
	var mu sync.Mutex
	var ranges [][]string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		ranges = append(ranges, r.Header.Values("Range"))
		mu.Unlock()
		serveRange(w, r)
	}))
	defer server.Close()

	// A Range in WithHeaders, in any letter case, would otherwise go out next to the reader's own.
	reader, err := NewReader(context.Background(), server.URL, WithHeaders(map[string]string{"range": "bytes=10-19"}))
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()
	buf := make([]byte, 5)
	_, err = reader.ReadAt(buf, 3)
	require.NoError(t, err)
	require.Equal(t, testData[3:8], buf)

	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, [][]string{{"bytes=0-0"}, {"bytes=3-7"}}, ranges)
}
