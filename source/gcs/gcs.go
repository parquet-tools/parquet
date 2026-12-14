// Package gcs provides Google Cloud Storage Reader and Writer adapters.
package gcs

import "cloud.google.com/go/storage"

// Option configures a GCS Reader or Writer.
type Option func(*options)

type options struct {
	client        *storage.Client
	clientSet     bool
	generation    int64
	generationSet bool
}

// WithClient supplies a caller-owned storage.Client; Close will not close it.
func WithClient(client *storage.Client) Option {
	return func(o *options) {
		o.client = client
		o.clientSet = true
	}
}

// WithGeneration selects a specific object generation for NewReader.
func WithGeneration(generation int64) Option {
	return func(o *options) {
		o.generation = generation
		o.generationSet = true
	}
}

func applyOptions(opts []Option) options {
	var cfg options
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return cfg
}
