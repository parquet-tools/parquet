package compress

import (
	"github.com/parquet-tools/parquet/format"
)

func init() {
	defaultCodecs[format.CompressionCodec_UNCOMPRESSED] = &codec{
		compress: func(buf []byte) ([]byte, error) {
			return buf, nil
		},
		uncompress: func(buf []byte, maxSize int64) ([]byte, error) {
			if maxSize >= 0 && int64(len(buf)) > maxSize {
				return nil, &outputSizeError{"uncompressed data", maxSize}
			}
			return buf, nil
		},
	}
}
