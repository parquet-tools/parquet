package parquet_test

import (
	"bytes"
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet"
	"github.com/parquet-tools/parquet/writer"
)

func TestSentinelErrors(t *testing.T) {
	ctx := context.Background()

	// ErrInvalidOption
	_, err := parquet.NewReader[any](ctx, nil, 0)
	require.ErrorIs(t, err, parquet.ErrInvalidOption)
	_, err = parquet.NewReader[any](ctx, bytes.NewReader(nil), -1)
	require.ErrorIs(t, err, parquet.ErrInvalidOption)
	_, err = parquet.NewReader[any](ctx, bytes.NewReader(make([]byte, 16)), 16, parquet.WithNP(0))
	require.ErrorIs(t, err, parquet.ErrInvalidOption)
	_, err = parquet.NewReader[any](ctx, bytes.NewReader(make([]byte, 16)), 16, parquet.WithBatchSize(0))
	require.ErrorIs(t, err, parquet.ErrInvalidOption)

	// ErrInvalidFile
	_, err = parquet.NewReader[any](ctx, bytes.NewReader([]byte("not-parquet-data")), 16)
	require.ErrorIs(t, err, parquet.ErrInvalidFile)

	// Valid file for schema mismatch & encryption sentinels.
	type srcRow struct {
		ID int64 `parquet:"name=id, type=INT64"`
	}
	var buf bytes.Buffer
	pw, err := writer.NewParquetWriter(ctx, &buf, new(srcRow), writer.WithNP(1))
	require.NoError(t, err)
	require.NoError(t, pw.Write(ctx, srcRow{ID: 1}))
	require.NoError(t, pw.WriteStop(ctx))
	data := buf.Bytes()

	// ErrSchemaMismatch
	type wrongRow struct {
		ID string `parquet:"name=id, type=BYTE_ARRAY, convertedtype=UTF8"`
	}
	_, err = parquet.NewReader[wrongRow](ctx, bytes.NewReader(data), int64(len(data)))
	require.ErrorIs(t, err, parquet.ErrSchemaMismatch)
	_, err = parquet.NewReader[int](ctx, bytes.NewReader(data), int64(len(data)))
	require.ErrorIs(t, err, parquet.ErrSchemaMismatch)
	_, err = parquet.NewReader[*int](ctx, bytes.NewReader(data), int64(len(data)))
	require.ErrorIs(t, err, parquet.ErrSchemaMismatch)

	// ErrDecryption (unencrypted file with RequireEncryption)
	_, err = parquet.NewReader[srcRow](ctx, bytes.NewReader(data), int64(len(data)), parquet.WithRequireEncryption(true))
	require.ErrorIs(t, err, parquet.ErrDecryption)

	// ErrMissingKey (encrypted file without key)
	var encBuf bytes.Buffer
	epw, err := writer.NewParquetWriter(
		ctx, &encBuf, new(srcRow),
		writer.WithNP(1),
		writer.WithFooterKey([]byte("0123456789012345"), []byte("kf")),
		writer.WithColumnEncrypted("id", writer.ColumnFooterKey()),
	)
	require.NoError(t, err)
	require.NoError(t, epw.Write(ctx, srcRow{ID: 1}))
	require.NoError(t, epw.WriteStop(ctx))
	encData := encBuf.Bytes()

	_, err = parquet.NewReader[srcRow](ctx, bytes.NewReader(encData), int64(len(encData)))
	require.ErrorIs(t, err, parquet.ErrMissingKey)

	// ErrDecryption (wrong footer key)
	_, err = parquet.NewReader[srcRow](ctx, bytes.NewReader(encData), int64(len(encData)), parquet.WithFooterKey([]byte("9999999999999999")))
	require.ErrorIs(t, err, parquet.ErrDecryption)
}
