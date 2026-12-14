package parquet

import (
	ireader "github.com/parquet-tools/parquet/internal/reader"
	iwriter "github.com/parquet-tools/parquet/internal/writer"
	"github.com/parquet-tools/parquet/schema"
	"github.com/parquet-tools/parquet/types"
)

// JSONConvertOption configures ConvertToJSONFriendly.
type JSONConvertOption interface {
	applyJSONConvert(*[]ireader.JSONConvertOption)
}

// UTF8Option configures UTF-8 validation on both JSON/CSV writers and ConvertToJSONFriendly.
type UTF8Option interface {
	WriterOption
	JSONConvertOption
}

type jsonConvertOptionFunc func(*[]ireader.JSONConvertOption)

func (fn jsonConvertOptionFunc) applyJSONConvert(dst *[]ireader.JSONConvertOption) {
	fn(dst)
}

type utf8Option struct {
	enabled bool
}

func (o utf8Option) applyJSONConvert(dst *[]ireader.JSONConvertOption) {
	*dst = append(*dst, ireader.WithEnforceUTF8(o.enabled))
}

func (o utf8Option) applyWriter(cfg *writerConfig) {
	cfg.internalOpts = append(cfg.internalOpts, iwriter.WithEnforceUTF8(o.enabled))
}

// WithGeospatialConfig sets a custom GeospatialConfig for geospatial type rendering.
func WithGeospatialConfig(cfg *types.GeospatialConfig) JSONConvertOption {
	return jsonConvertOptionFunc(func(dst *[]ireader.JSONConvertOption) {
		*dst = append(*dst, ireader.WithGeospatialConfig(cfg))
	})
}

// WithEnforceUTF8 enables UTF-8 validation for STRING, UTF8, JSON, and ENUM values in JSON/CSV writers and ConvertToJSONFriendly.
func WithEnforceUTF8(enabled bool) UTF8Option {
	return utf8Option{enabled: enabled}
}

// ConvertToJSONFriendly converts Parquet rows or values to a JSON-friendly representation by applying logical type conversions.
func ConvertToJSONFriendly(data any, schemaHandler *schema.SchemaHandler, opts ...JSONConvertOption) (any, error) {
	var internalOpts []ireader.JSONConvertOption
	for _, opt := range opts {
		if opt != nil {
			opt.applyJSONConvert(&internalOpts)
		}
	}
	return ireader.ConvertToJSONFriendly(data, schemaHandler, internalOpts...)
}
