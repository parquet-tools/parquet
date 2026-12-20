package bloomfilter

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"

	"github.com/apache/thrift/lib/go/thrift"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/encryption"
)

// maxHeaderModuleBytes caps an encrypted header module at the Thrift message limit plus GCM's
// nonce and tag, so no decodable header is refused; file bounds only tighten it.
const maxHeaderModuleBytes = thrift.DEFAULT_MAX_MESSAGE_SIZE + encryption.GCMOverhead

// headerReadBuffer covers a plaintext header in one read; a header is a few bytes unless it carries
// unknown fields.
const headerReadBuffer = 1024

// ReadOptions configures encrypted bloom filter reads.
type ReadOptions struct {
	Context         context.Context
	Key             []byte
	AADPrefix       []byte
	AADFileUnique   []byte
	RowGroupOrdinal int16
	ColumnOrdinal   int16

	// MaxHeaderModuleSize bounds the encrypted header module, normally by the filter's stored length;
	// zero means maxHeaderModuleBytes, which file metadata can only tighten.
	MaxHeaderModuleSize int64
}

// ReadBloomFilter reads a bloom filter from the given ReadSeeker at the specified offset using ctx.
func ReadBloomFilter(ctx context.Context, r io.ReadSeeker, offset int64) (*Filter, error) {
	header, br, err := readHeaderAt(ctx, r, offset)
	if err != nil {
		return nil, err
	}
	// The header check capped the size at MaxBytes; a file of known length must also hold it,
	// counting what the buffer already holds past the header.
	if available, ok := remaining(r); ok && int64(header.NumBytes) > available+int64(br.Buffered()) {
		return nil, fmt.Errorf("read bloom filter bitset: header declares %d bytes but %d remain", header.NumBytes, available+int64(br.Buffered()))
	}

	bitset := make([]byte, header.NumBytes)
	if _, err := io.ReadFull(br, bitset); err != nil {
		return nil, fmt.Errorf("read bloom filter bitset: %w", err)
	}

	return FromBitset(bitset)
}

// ReadBloomFilterSize returns a bloom filter's bitset size without reading the bitset.
func ReadBloomFilterSize(ctx context.Context, r io.ReadSeeker, offset int64) (int32, error) {
	header, _, err := readHeaderAt(ctx, r, offset)
	if err != nil {
		return 0, err
	}
	return header.NumBytes, nil
}

// ReadEncryptedBloomFilterSize returns an encrypted bloom filter's bitset size without reading the bitset.
func ReadEncryptedBloomFilterSize(r io.ReadSeeker, offset int64, opt ReadOptions) (int32, error) {
	header, err := readEncryptedHeaderAt(r, offset, opt)
	if err != nil {
		return 0, err
	}
	return header.NumBytes, nil
}

// ReadEncryptedBloomFilter reads an encrypted bloom filter header and bitset
// from the given ReadSeeker at the specified offset.
func ReadEncryptedBloomFilter(r io.ReadSeeker, offset int64, opt ReadOptions) (*Filter, error) {
	header, err := readEncryptedHeaderAt(r, offset, opt)
	if err != nil {
		return nil, err
	}

	// The decrypted header states the bitset size, so the module cannot exceed it plus GCM overhead.
	bitsetLimit := limitToAvailable(r, int64(header.NumBytes)+encryption.GCMOverhead)
	bitsetModule, err := encryption.ReadModule(r, bitsetLimit)
	if err != nil {
		return nil, fmt.Errorf("read encrypted bloom filter bitset: %w", err)
	}
	bitset, err := encryption.DecryptGCM(opt.Key, bloomAAD(opt, encryption.ModuleBloomFilterBitset), bitsetModule)
	if err != nil {
		return nil, fmt.Errorf("decrypt bloom filter bitset: %w", err)
	}
	if int32(len(bitset)) != header.NumBytes {
		return nil, fmt.Errorf("bloom filter bitset length %d does not match header numBytes %d", len(bitset), header.NumBytes)
	}
	return FromBitset(bitset)
}

// readHeaderAt reads and validates the plaintext header stored at offset, returning the buffer
// it read through, which continues at the bitset.
func readHeaderAt(ctx context.Context, r io.ReadSeeker, offset int64) (*format.BloomFilterHeader, *bufio.Reader, error) {
	if _, err := r.Seek(offset, io.SeekStart); err != nil {
		return nil, nil, fmt.Errorf("seek to bloom filter offset %d: %w", offset, err)
	}
	// The transport adds no buffer of its own, unlike NewStreamTransportR, so it takes only the
	// header's bytes and br resumes where the header ends, unknown fields included.
	br := bufio.NewReaderSize(r, headerReadBuffer)
	header := format.NewBloomFilterHeader()
	if err := header.Read(ctx, thrift.NewTCompactProtocolConf(&thrift.StreamTransport{Reader: br}, nil)); err != nil {
		return nil, nil, fmt.Errorf("read bloom filter header: %w", err)
	}
	if err := validateHeader(header); err != nil {
		return nil, nil, err
	}
	return header, br, nil
}

// validateHeader rejects a header this reader cannot use, before its bitset is allocated.
func validateHeader(header *format.BloomFilterHeader) error {
	if header.NumBytes <= 0 {
		return fmt.Errorf("invalid bloom filter header: numBytes=%d", header.NumBytes)
	}
	if err := validateBitsetSize(int(header.NumBytes)); err != nil {
		return err
	}
	// The format defines only these; a later variant would decode as an empty union.
	if header.Algorithm == nil || !header.Algorithm.IsSetBLOCK() {
		return fmt.Errorf("unsupported bloom filter algorithm %v", header.Algorithm)
	}
	if header.Hash == nil || !header.Hash.IsSetXXHASH() {
		return fmt.Errorf("unsupported bloom filter hash %v", header.Hash)
	}
	if header.Compression == nil || !header.Compression.IsSetUNCOMPRESSED() {
		return fmt.Errorf("unsupported bloom filter compression %v", header.Compression)
	}
	return nil
}

// readEncryptedHeaderAt decrypts and validates the header module stored at offset,
// leaving the reader positioned at the bitset module.
func readEncryptedHeaderAt(r io.ReadSeeker, offset int64, opt ReadOptions) (*format.BloomFilterHeader, error) {
	ctx := opt.Context
	if ctx == nil {
		ctx = context.Background()
	}
	if _, err := r.Seek(offset, io.SeekStart); err != nil {
		return nil, fmt.Errorf("seek to bloom filter offset %d: %w", offset, err)
	}

	limit := int64(maxHeaderModuleBytes)
	if opt.MaxHeaderModuleSize > 0 && opt.MaxHeaderModuleSize < limit {
		limit = opt.MaxHeaderModuleSize
	}
	headerModule, err := encryption.ReadModule(r, limitToAvailable(r, limit))
	if err != nil {
		return nil, fmt.Errorf("read encrypted bloom filter header: %w", err)
	}
	headerBytes, err := encryption.DecryptGCM(opt.Key, bloomAAD(opt, encryption.ModuleBloomFilterHeader), headerModule)
	if err != nil {
		return nil, fmt.Errorf("decrypt bloom filter header: %w", err)
	}
	header, err := readBloomFilterHeader(ctx, bytes.NewReader(headerBytes))
	if err != nil {
		return nil, fmt.Errorf("decode decrypted bloom filter header: %w", err)
	}
	if err := validateHeader(header); err != nil {
		return nil, err
	}
	return header, nil
}

// limitToAvailable caps a module size at the bytes left in the file, so a length prefix cannot
// force a larger allocation; readers of unknown length keep the limit.
func limitToAvailable(r io.ReadSeeker, limit int64) int64 {
	// ReadModule reads a limit of 0 as none, so a reader at its end keeps the caller's limit.
	if available, ok := remaining(r); ok && available > 0 && available < limit {
		return available
	}
	return limit
}

// remaining reports the bytes after the reader's position, and false when it cannot tell.
func remaining(r io.ReadSeeker) (int64, bool) {
	cur, err := r.Seek(0, io.SeekCurrent)
	if err != nil {
		return 0, false
	}
	end, err := r.Seek(0, io.SeekEnd)
	if err != nil {
		return 0, false
	}
	if _, err := r.Seek(cur, io.SeekStart); err != nil {
		return 0, false
	}
	return max(end-cur, 0), true
}

func readBloomFilterHeader(ctx context.Context, r io.Reader) (*format.BloomFilterHeader, error) {
	header := format.NewBloomFilterHeader()
	tpf := thrift.NewTCompactProtocolFactoryConf(nil)
	thriftReader := thrift.NewStreamTransportR(r)
	bufferReader := thrift.NewTBufferedTransport(thriftReader, 1024)
	protocol := tpf.GetProtocol(bufferReader)
	if err := header.Read(ctx, protocol); err != nil {
		return nil, fmt.Errorf("read bloom filter header: %w", err)
	}
	return header, nil
}

func bloomAAD(opt ReadOptions, moduleType encryption.ModuleType) []byte {
	return encryption.AAD(opt.AADPrefix, opt.AADFileUnique, moduleType, opt.RowGroupOrdinal, opt.ColumnOrdinal, 0)
}
