package http

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"time"

	"github.com/parquet-tools/parquet"
)

var (
	_ io.ReaderAt             = (*Reader)(nil)
	_ parquet.ReaderAtContext = (*Reader)(nil)
	_ io.Closer               = (*Reader)(nil)
	_ parquet.CloserContext   = (*Reader)(nil)
)

// Option configures an HTTP Reader.
type Option func(*readerOptions)

type readerOptions struct {
	client             *http.Client
	clientSet          bool
	extraHeaders       map[string]string
	dedicatedTransport bool
	insecureSkipVerify bool
}

// WithClient supplies the HTTP client used for requests; the caller retains ownership of client.
func WithClient(client *http.Client) Option {
	return func(o *readerOptions) {
		o.client = client
		o.clientSet = true
	}
}

// WithHeaders adds extra HTTP headers to every range request; the reader sets Range itself.
func WithHeaders(headers map[string]string) Option {
	return func(o *readerOptions) {
		if len(headers) > 0 {
			o.extraHeaders = maps.Clone(headers)
		}
	}
}

// WithDedicatedTransport uses net/http's default settings instead of copying http.DefaultTransport.
func WithDedicatedTransport(enabled bool) Option {
	return func(o *readerOptions) {
		o.dedicatedTransport = enabled
	}
}

// WithInsecureSkipVerify disables TLS certificate verification when no custom client is supplied.
func WithInsecureSkipVerify(enabled bool) Option {
	return func(o *readerOptions) {
		o.insecureSkipVerify = enabled
	}
}

// Reader performs stateless HTTP range reads against a remote object.
// It is safe for concurrent calls from multiple goroutines.
type Reader struct {
	url          string
	size         int64
	httpClient   *http.Client
	ownedClient  *http.Client // created by NewReader, so Close releases its connections
	extraHeaders map[string]string
}

const (
	rangeHeader        = "Range"
	rangeFormat        = "bytes=%d-%d"
	contentRangeHeader = "Content-Range"
	// probeDrainLimit caps how much of a validated probe's body is read so its connection can be reused.
	probeDrainLimit = 4 << 10
)

// NewReader probes uri with a single-byte range request using ctx and returns an HTTP Reader.
func NewReader(ctx context.Context, uri string, opts ...Option) (*Reader, error) {
	if ctx == nil {
		return nil, fmt.Errorf("context is nil")
	}
	var cfg readerOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	var client, ownedClient *http.Client
	if cfg.clientSet {
		if cfg.client == nil {
			return nil, fmt.Errorf("client must not be nil")
		}
		client = cfg.client
	} else {
		transport := newTransport(cfg.dedicatedTransport)
		if cfg.insecureSkipVerify {
			// Keep the other TLS settings, such as a host's custom root CAs.
			if transport.TLSClientConfig == nil {
				transport.TLSClientConfig = &tls.Config{}
			}
			transport.TLSClientConfig.InsecureSkipVerify = true
		}
		client = &http.Client{Transport: transport}
		ownedClient = client
	}
	opened := false
	defer func() {
		// A failed probe leaves its connection idle in a transport nobody else holds.
		if !opened && ownedClient != nil {
			ownedClient.CloseIdleConnections()
		}
	}()

	req, err := newRangeRequest(ctx, uri, cfg.extraHeaders, 0, 0)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, redactRequestError(resp, err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	endpoint := responseURL(resp, req)
	switch resp.StatusCode {
	case http.StatusPartialContent:
	case http.StatusOK:
		return nil, fmt.Errorf("remote [%s] does not support range", displayURL(endpoint))
	default:
		return nil, fmt.Errorf("remote [%s] answered the size probe with HTTP status %d", displayURL(endpoint), resp.StatusCode)
	}

	// Every later read is checked against this size, so it must be known and start at byte 0.
	value, err := contentRangeValue(resp)
	if err != nil {
		return nil, fmt.Errorf("remote [%s]: %w", displayURL(endpoint), err)
	}
	first, last, size, err := parseContentRange(value)
	switch {
	case err != nil:
	case first != 0:
		err = fmt.Errorf("%s %q starts at %d", contentRangeHeader, value, first)
	case size == unknownSize:
		err = fmt.Errorf("%s %q has no object size", contentRangeHeader, value)
	default:
		err = checkContentLength(resp, first, last)
	}
	if err != nil {
		return nil, fmt.Errorf("remote [%s]: %w", displayURL(endpoint), err)
	}

	// Only a validated probe is drained, so a rejected one is never held up by a slow body; reading its
	// one byte to the end lets the transport reuse the connection.
	_, _ = io.CopyN(io.Discard, resp.Body, probeDrainLimit)
	opened = true
	return &Reader{
		url:          uri,
		size:         size,
		httpClient:   client,
		ownedClient:  ownedClient,
		extraHeaders: cfg.extraHeaders,
	}, nil
}

// newTransport returns a transport for the reader to own, copied from http.DefaultTransport when possible.
func newTransport(dedicated bool) *http.Transport {
	if transport, ok := http.DefaultTransport.(*http.Transport); ok && transport != nil && !dedicated {
		return transport.Clone()
	}
	// The settings of net/http's own DefaultTransport.
	dialer := &net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}
	return &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           dialer.DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: time.Second,
	}
}

// newRangeRequest builds a GET for bytes first through last with the caller's extra headers.
func newRangeRequest(ctx context.Context, uri string, headers map[string]string, first, last int64) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, uri, nil)
	if err != nil {
		return nil, redactRequestError(nil, err)
	}
	for k, v := range headers {
		req.Header.Add(k, v)
	}
	// Set replaces a Range among the extra headers, which would otherwise be sent twice.
	req.Header.Set(rangeHeader, fmt.Sprintf(rangeFormat, first, last))
	return req, nil
}

// Size returns the remote object's byte length from the initial probe.
func (r *Reader) Size() int64 {
	return r.size
}

// ReadAt implements io.ReaderAt using context.Background().
func (r *Reader) ReadAt(p []byte, off int64) (int, error) {
	return r.ReadAtContext(context.Background(), p, off)
}

// ReadAtContext reads len(p) bytes starting at off via HTTP Range requests using ctx.
func (r *Reader) ReadAtContext(ctx context.Context, p []byte, off int64) (int, error) {
	if ctx == nil {
		return 0, fmt.Errorf("context is nil")
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if off < 0 {
		return 0, fmt.Errorf("negative offset %d", off)
	}
	if len(p) == 0 {
		return 0, nil
	}
	if off >= r.size {
		return 0, io.EOF
	}

	want := p
	pastEnd := false
	if remaining := r.size - off; int64(len(want)) > remaining {
		want = want[:remaining]
		pastEnd = true
	}

	var total int
	for total < len(want) {
		curOff := off + int64(total)
		n, err := r.readRangeAt(ctx, want[total:], curOff)
		total += n
		if err != nil {
			return total, err
		}
		if n == 0 {
			return total, io.ErrUnexpectedEOF
		}
	}
	if pastEnd {
		return total, io.EOF
	}
	return total, nil
}

func (r *Reader) readRangeAt(ctx context.Context, b []byte, off int64) (int, error) {
	req, err := newRangeRequest(ctx, r.url, r.extraHeaders, off, off+int64(len(b))-1)
	if err != nil {
		return 0, err
	}
	resp, err := r.httpClient.Do(req)
	if err != nil {
		return 0, redactRequestError(resp, err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	last, err := r.checkRangeResponse(resp, off)
	if err != nil {
		return 0, fmt.Errorf("remote [%s]: %w", displayURL(responseURL(resp, req)), err)
	}
	served := last - off + 1
	if served < int64(len(b)) {
		b = b[:served]
	}

	if err := readRange(resp.Body, b, served); err != nil {
		return 0, fmt.Errorf("remote [%s]: range read at offset %d: %w", displayURL(responseURL(resp, req)), off, err)
	}
	return len(b), nil
}

// readRange fills b from body and checks the body's length against the served range.
func readRange(body io.Reader, b []byte, served int64) error {
	if _, err := io.ReadFull(body, b); err != nil {
		if errors.Is(err, io.EOF) {
			// The server promised these bytes, so an empty body is not the end of the file.
			return io.ErrUnexpectedEOF
		}
		return err
	}

	// Read one more byte to see whether the body ends with the range, as the transport
	// reports short bodies and excess HTTP/2 data only on a later read.
	var next [1]byte
	_, err := io.ReadFull(body, next[:])
	switch {
	case err == nil && served == int64(len(b)):
		return fmt.Errorf("body is longer than the %d bytes in %s", served, contentRangeHeader)
	case errors.Is(err, io.EOF) && served > int64(len(b)):
		return io.ErrUnexpectedEOF
	case errors.Is(err, io.EOF):
		return nil
	}
	return err
}

// checkRangeResponse returns the last byte offset of a 206 response that starts at off.
func (r *Reader) checkRangeResponse(resp *http.Response, off int64) (int64, error) {
	// An error page, or the whole object from a server that ignored Range, is not file data.
	if resp.StatusCode != http.StatusPartialContent {
		return 0, fmt.Errorf("range read at offset %d: unexpected HTTP status %d", off, resp.StatusCode)
	}
	value, err := contentRangeValue(resp)
	if err != nil {
		return 0, fmt.Errorf("range read at offset %d: %w", off, err)
	}
	first, last, size, err := parseContentRange(value)
	if err != nil {
		return 0, fmt.Errorf("range read at offset %d: %w", off, err)
	}
	if first != off {
		return 0, fmt.Errorf("range read at offset %d: %s %q starts at %d", off, contentRangeHeader, value, first)
	}
	// A different size means the object changed since the probe, so its bytes cannot be mixed with earlier reads.
	if size != unknownSize && size != r.size {
		return 0, fmt.Errorf("range read at offset %d: %s %q reports size %d, want %d", off, contentRangeHeader, value, size, r.size)
	}
	// With a "*" length, a last byte past the probed size is the only sign the object grew.
	if last >= r.size {
		return 0, fmt.Errorf("range read at offset %d: %s %q ends past size %d", off, contentRangeHeader, value, r.size)
	}
	if err := checkContentLength(resp, first, last); err != nil {
		return 0, fmt.Errorf("range read at offset %d: %w", off, err)
	}
	return last, nil
}

// Close releases the idle connections of the client NewReader created; a client supplied via WithClient stays with the caller.
func (r *Reader) Close() error {
	if r.ownedClient != nil {
		r.ownedClient.CloseIdleConnections()
	}
	return nil
}

// CloseContext releases owned resources even when ctx has been canceled.
func (r *Reader) CloseContext(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("context is nil")
	}
	return errors.Join(ctx.Err(), r.Close())
}
