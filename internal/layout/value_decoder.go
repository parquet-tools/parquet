package layout

import (
	"bytes"
	"fmt"
	"io"
	"slices"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/encoding"
)

// DefaultMaxDecodedBatchBytes bounds byte-array output returned per batch, not peak memory; DELTA_BYTE_ARRAY prefixes can outgrow the page.
const DefaultMaxDecodedBatchBytes = DefaultMaxPageSize

type valueDecoder struct {
	reader    *bytes.Reader
	method    format.Encoding
	dataType  format.Type
	width     uint64
	count     uint64
	index     uint64
	ints      *encoding.IntDecoder
	delta     *encoding.DeltaDecoder
	prefixes  *encoding.DeltaDecoder
	previous  []byte
	last      string
	lastAlloc int
	shared    bool
	limit     int64
	budget    int64
	split     []byte
}

func newValueDecoder(reader *bytes.Reader, method format.Encoding, dataType format.Type, count, width uint64) (*valueDecoder, error) {
	// An all-null page opens no stream, but its encoding must still fit the column.
	if err := checkValueEncoding(method, dataType); err != nil {
		return nil, err
	}
	d := &valueDecoder{reader: reader, method: method, dataType: dataType, count: count, width: width, limit: DefaultMaxDecodedBatchBytes, budget: DefaultMaxDecodedBatchBytes}
	if count == 0 {
		return d, nil
	}
	var err error
	switch method {
	case format.Encoding_RLE_DICTIONARY, format.Encoding_PLAIN_DICTIONARY:
		var b byte
		b, err = reader.ReadByte()
		if err == nil {
			d.ints, err = encoding.NewIntDecoder(reader, uint64(b), count, true, false)
		}
	case format.Encoding_RLE, format.Encoding_BIT_PACKED:
		d.ints, err = encoding.NewIntDecoder(reader, defaultBitWidth(dataType), count, method == format.Encoding_RLE, method == format.Encoding_RLE)
	case format.Encoding_PLAIN:
		if dataType == format.Type_BOOLEAN {
			d.ints, err = encoding.NewIntDecoder(reader, 1, count, false, false)
		}
	case format.Encoding_DELTA_BINARY_PACKED:
		d.delta, err = encoding.NewDeltaDecoder(reader, count, dataType == format.Type_INT32)
	case format.Encoding_DELTA_BYTE_ARRAY:
		d.prefixes, err = openDeltaSection(reader, count)
		if err == nil {
			d.delta, err = openDeltaSection(reader, count)
		}
	case format.Encoding_DELTA_LENGTH_BYTE_ARRAY:
		d.delta, err = openDeltaSection(reader, count)
	case format.Encoding_BYTE_STREAM_SPLIT:
		switch dataType {
		case format.Type_FLOAT, format.Type_INT32:
			d.width = 4
		case format.Type_DOUBLE, format.Type_INT64:
			d.width = 8
		}
		if d.width == 0 || count > uint64(reader.Len())/d.width {
			return nil, io.ErrUnexpectedEOF
		}
		d.split = make([]byte, count*d.width)
		_, err = io.ReadFull(reader, d.split)
	}
	if err != nil {
		return nil, err
	}
	return d, nil
}

// checkValueEncoding rejects an encoding that cannot carry values of the column's physical type.
func checkValueEncoding(method format.Encoding, dataType format.Type) error {
	var want string
	switch method {
	case format.Encoding_PLAIN, format.Encoding_PLAIN_DICTIONARY, format.Encoding_RLE_DICTIONARY:
		return nil
	case format.Encoding_RLE, format.Encoding_BIT_PACKED:
		// Any other type would decode as zero-width integers, such as a FLOAT page of zeros.
		if defaultBitWidth(dataType) != 0 {
			return nil
		}
		want = "BOOLEAN, INT32 or INT64"
	case format.Encoding_DELTA_BINARY_PACKED:
		if dataType == format.Type_INT32 || dataType == format.Type_INT64 {
			return nil
		}
		want = "INT32 or INT64"
	case format.Encoding_DELTA_BYTE_ARRAY:
		if dataType == format.Type_BYTE_ARRAY || dataType == format.Type_FIXED_LEN_BYTE_ARRAY {
			return nil
		}
		want = "BYTE_ARRAY or FIXED_LEN_BYTE_ARRAY"
	case format.Encoding_DELTA_LENGTH_BYTE_ARRAY:
		if dataType == format.Type_BYTE_ARRAY {
			return nil
		}
		want = "BYTE_ARRAY"
	case format.Encoding_BYTE_STREAM_SPLIT:
		switch dataType {
		case format.Type_FLOAT, format.Type_DOUBLE, format.Type_INT32, format.Type_INT64, format.Type_FIXED_LEN_BYTE_ARRAY:
			return nil
		}
		want = "FLOAT, DOUBLE, INT32, INT64 or FIXED_LEN_BYTE_ARRAY"
	default:
		return fmt.Errorf("unknown Encoding method: %v", method)
	}
	return fmt.Errorf("%v requires %s, not %v", method, want, dataType)
}

func openDeltaSection(reader *bytes.Reader, count uint64) (*encoding.DeltaDecoder, error) {
	copyReader := *reader
	d, err := encoding.NewDeltaDecoder(&copyReader, count, false)
	if err != nil {
		return nil, err
	}
	end, err := d.End()
	if err != nil {
		return nil, err
	}
	_, _ = reader.Seek(end, io.SeekStart)
	return d, nil
}

func (d *valueDecoder) next() (any, error) {
	if d.index >= d.count {
		return nil, io.EOF
	}
	d.index++
	if d.ints != nil {
		v, err := d.ints.Next()
		if err != nil {
			return nil, err
		}
		if d.method == format.Encoding_RLE_DICTIONARY || d.method == format.Encoding_PLAIN_DICTIONARY {
			return v, nil
		}
		switch d.dataType {
		case format.Type_BOOLEAN:
			return v != 0, nil
		case format.Type_INT32:
			return int32(v), nil
		default:
			return v, nil
		}
	}
	switch d.method {
	case format.Encoding_DELTA_BINARY_PACKED:
		v, err := d.delta.Next()
		if d.dataType == format.Type_INT32 {
			return int32(v), err
		}
		return v, err
	case format.Encoding_DELTA_LENGTH_BYTE_ARRAY, format.Encoding_DELTA_BYTE_ARRAY:
		return d.nextString()
	case format.Encoding_BYTE_STREAM_SPLIT:
		return d.nextSplit(), nil
	default:
		return d.nextPlain()
	}
}

func (d *valueDecoder) nextString() (any, error) {
	suffix, err := d.advanceString()
	if err != nil {
		return nil, err
	}
	// A value adding nothing to the last reuses its immutable string, costing no budget;
	// a short prefix is copied so it never pins more than twice its size.
	if d.shared && suffix == 0 && 2*len(d.previous) >= d.lastAlloc {
		d.last = d.last[:len(d.previous)]
		return d.last, nil
	}
	size := int64(len(d.previous))
	if size > d.budget {
		return nil, fmt.Errorf("byte array of %d bytes exceeds remaining batch budget of %d bytes under the %d-byte limit (see reader.WithMaxDecodedBatchBytes)", size, d.budget, d.limit)
	}
	d.budget -= size
	d.last, d.lastAlloc, d.shared = string(d.previous), len(d.previous), true
	return d.last, nil
}

// advanceString decodes the next byte array into the reusable previous buffer without materializing it, returning the suffix length.
func (d *valueDecoder) advanceString() (int64, error) {
	prefix := int64(0)
	var err error
	if d.prefixes != nil {
		prefix, err = d.prefixes.Next()
		if err != nil {
			return 0, err
		}
		if prefix < 0 || prefix > int64(len(d.previous)) {
			return 0, fmt.Errorf("invalid prefix length %d", prefix)
		}
	}
	length, err := d.delta.Next()
	if err != nil {
		return 0, err
	}
	if length < 0 || length > int64(d.reader.Len()) {
		return 0, fmt.Errorf("invalid byte array length %d with %d bytes remaining", length, d.reader.Len())
	}
	if d.dataType == format.Type_FIXED_LEN_BYTE_ARRAY && uint64(prefix+length) != d.width {
		return 0, fmt.Errorf("byte array of length %d does not match column length %d", prefix+length, d.width)
	}
	// Earlier values were copied out, so the shared prefix is rewritten in place and only the suffix is read.
	d.previous = slices.Grow(d.previous[:prefix], int(length))[:prefix+length]
	// The byte length was checked against the remaining input above.
	_, _ = d.reader.Read(d.previous[prefix:])
	return length, nil
}

func (d *valueDecoder) skip(count uint64) error {
	if count > d.count-d.index {
		return io.ErrUnexpectedEOF
	}
	// A decoder for a page without values, such as an all-null one, opens no stream to advance.
	if count == 0 {
		return nil
	}
	if d.ints != nil {
		if err := d.ints.Skip(count); err != nil {
			return err
		}
		d.index += count
		return nil
	}
	if d.method == format.Encoding_DELTA_BINARY_PACKED {
		if err := d.delta.Skip(count); err != nil {
			return err
		}
		d.index += count
		return nil
	}
	if d.method == format.Encoding_BYTE_STREAM_SPLIT {
		d.index += count
		return nil
	}
	if d.method == format.Encoding_DELTA_LENGTH_BYTE_ARRAY || d.method == format.Encoding_DELTA_BYTE_ARRAY {
		if count > 0 {
			// Skipped values are never materialized, so the last returned string no longer matches previous.
			d.shared = false
		}
		for range count {
			if _, err := d.advanceString(); err != nil {
				return err
			}
			d.index++
		}
		return nil
	}
	if width := numericWidth(d.dataType); d.method == format.Encoding_PLAIN && width > 0 {
		if count > uint64(d.reader.Len())/width {
			return io.ErrUnexpectedEOF
		}
		_, err := d.reader.Seek(int64(count*width), io.SeekCurrent)
		if err != nil {
			return err
		}
		d.index += count
		return nil
	}
	for range count {
		if _, err := d.next(); err != nil {
			return err
		}
	}
	return nil
}

// defaultBitWidth returns the default bitWidth for a data type when not specified.
func defaultBitWidth(dataType format.Type) uint64 {
	switch dataType {
	case format.Type_BOOLEAN:
		return 1
	case format.Type_INT32:
		return 32
	case format.Type_INT64:
		return 64
	default:
		return 0
	}
}
