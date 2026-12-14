// Package azblob provides Azure Block Blob Storage Reader and Writer adapters.
package azblob

import (
	"fmt"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blockblob"
)

// Option configures an Azure Blob Reader or Writer.
type Option func(*options)

type options struct {
	client        *blockblob.Client
	clientSet     bool
	credential    any
	clientOptions blockblob.ClientOptions
}

// WithClient supplies a caller-owned *blockblob.Client.
func WithClient(client *blockblob.Client) Option {
	return func(o *options) {
		o.client = client
		o.clientSet = true
	}
}

// WithCredential supplies an azcore.TokenCredential or *blob.SharedKeyCredential when WithClient is not set.
func WithCredential(cred any) Option {
	return func(o *options) {
		o.credential = cred
	}
}

// WithClientOptions configures the Azure SDK client when WithClient is not set.
func WithClientOptions(opts blockblob.ClientOptions) Option {
	return func(o *options) {
		o.clientOptions = opts
	}
}

func resolveClient(blobURL string, opts []Option) (*blockblob.Client, error) {
	var cfg options
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.clientSet {
		if cfg.client == nil {
			return nil, fmt.Errorf("client is nil")
		}
		return cfg.client, nil
	}
	if blobURL == "" {
		return nil, fmt.Errorf("blob URL is empty")
	}
	if cfg.credential == nil {
		client, err := blockblob.NewClientWithNoCredential(blobURL, &cfg.clientOptions)
		if err != nil {
			return nil, fmt.Errorf("init azblob client: %w", err)
		}
		return client, nil
	}
	switch v := cfg.credential.(type) {
	case azcore.TokenCredential:
		client, err := blockblob.NewClient(blobURL, v, &cfg.clientOptions)
		if err != nil {
			return nil, fmt.Errorf("init azblob client: %w", err)
		}
		return client, nil
	case *blob.SharedKeyCredential:
		client, err := blockblob.NewClientWithSharedKeyCredential(blobURL, v, &cfg.clientOptions)
		if err != nil {
			return nil, fmt.Errorf("init azblob client: %w", err)
		}
		return client, nil
	default:
		return nil, fmt.Errorf("invalid credential type %T", cfg.credential)
	}
}
