// Package hdfs provides Hadoop Distributed File System Reader and Writer adapters.
package hdfs

import (
	"fmt"
	"io"
	"os"

	"github.com/colinmarc/hdfs/v2"
)

const defaultStreamLimit = 256

// Option configures an HDFS Reader or Writer.
type Option func(*options)

type options struct {
	user           string
	client         hdfsClientIface
	clientSet      bool
	streamLimit    int
	streamLimitSet bool
}

// WithUser sets the HDFS user name when constructing a default HDFS client.
func WithUser(user string) Option {
	return func(o *options) {
		o.user = user
	}
}

// WithClient supplies a caller-owned *hdfs.Client; Close will not close it.
func WithClient(client *hdfs.Client) Option {
	return func(o *options) {
		o.clientSet = true
		if client != nil {
			o.client = &realHdfsClient{client}
		} else {
			o.client = nil
		}
	}
}

// WithStreamLimit bounds concurrent and pooled HDFS data streams opened by Reader. Default is 256.
func WithStreamLimit(limit int32) Option {
	return func(o *options) {
		o.streamLimit = int(limit)
		o.streamLimitSet = true
	}
}

func withClientIface(client hdfsClientIface) Option {
	return func(o *options) {
		o.client = client
		o.clientSet = true
	}
}

func resolveClient(hosts []string, opts []Option) (hdfsClientIface, bool, options, error) {
	cfg := options{streamLimit: defaultStreamLimit}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.streamLimitSet && cfg.streamLimit < 1 {
		return nil, false, cfg, fmt.Errorf("HDFS stream limit must be positive: %d", cfg.streamLimit)
	}
	if cfg.clientSet {
		if cfg.client == nil {
			return nil, false, cfg, fmt.Errorf("client is nil")
		}
		return cfg.client, false, cfg, nil
	}
	raw, err := hdfs.NewClient(hdfs.ClientOptions{Addresses: hosts, User: cfg.user})
	if err != nil {
		return nil, false, cfg, fmt.Errorf("new hdfs client: %w", err)
	}
	return &realHdfsClient{raw}, true, cfg, nil
}

// hdfsFileReaderIface abstracts *hdfs.FileReader to allow testing.
type hdfsFileReaderIface interface {
	io.ReadSeeker
	Close() error
}

// hdfsFileWriterIface abstracts *hdfs.FileWriter to allow testing.
type hdfsFileWriterIface interface {
	Write(b []byte) (n int, err error)
	Close() error
}

// hdfsClientIface abstracts the HDFS client to allow testing.
type hdfsClientIface interface {
	Stat(name string) (os.FileInfo, error)
	Open(name string) (hdfsFileReaderIface, error)
	Create(name string) (hdfsFileWriterIface, error)
	Close() error
}

// realHdfsClient wraps *hdfs.Client, adapting its concrete return types to satisfy hdfsClientIface.
type realHdfsClient struct {
	*hdfs.Client
}

func (c *realHdfsClient) Open(name string) (hdfsFileReaderIface, error) {
	return c.Client.Open(name)
}

func (c *realHdfsClient) Create(name string) (hdfsFileWriterIface, error) {
	return c.Client.Create(name)
}
