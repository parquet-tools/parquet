package encoding

import (
	"bytes"
	"encoding/binary"
	"fmt"
)

// maxAllowedCount caps slice allocations at the spec's i32 num_values, which also holds on 32-bit
// builds and defends against corrupt counts such as CVE-2021-41561.
const maxAllowedCount = uint64(2147483647) // 2^31 - 1 (max int32)

// validateCount checks if a count value is reasonable for slice allocation
func validateCount(cnt uint64) error {
	// Check if cnt is larger than maxAllowedCount (max int32 per Parquet spec)
	// This prevents panics from makeslice and defends against corrupted/malicious files
	if cnt > maxAllowedCount {
		return fmt.Errorf("invalid count: %d (exceeds maximum allowed: %d)", cnt, maxAllowedCount)
	}
	return nil
}

func ReadUnsignedVarInt(bytesReader *bytes.Reader) (uint64, error) {
	var res uint64 = 0
	var shift uint64 = 0
	for {
		b, err := bytesReader.ReadByte()
		if err != nil {
			return res, err
		}
		res |= ((uint64(b) & uint64(0x7F)) << uint64(shift))
		if (b & 0x80) == 0 {
			break
		}
		shift += 7
	}
	return res, nil
}

// RLE return res is []INT64
// ReadRLE decodes a single RLE run, clamped to maxCount values.
func ReadRLE(bytesReader *bytes.Reader, header, bitWidth, maxCount uint64) ([]any, error) {
	var err error
	var res []any
	// A run's length costs a few header bytes whatever it claims, so clamp it like other readers.
	cnt := min(header>>1, maxCount)
	if err := validateCount(cnt); err != nil {
		return res, fmt.Errorf("ReadRLE: %w", err)
	}
	width := (bitWidth + 7) / 8
	data := make([]byte, width)
	if width > 0 {
		if _, err = bytesReader.Read(data); err != nil {
			return res, err
		}
	}

	var val int64
	if bitWidth > 32 {
		// For INT64 or larger, use Uint64
		for len(data) < 8 {
			data = append(data, byte(0))
		}
		val = int64(binary.LittleEndian.Uint64(data))
	} else {
		// For INT32, BOOLEAN, or smaller, use Uint32
		for len(data) < 4 {
			data = append(data, byte(0))
		}
		val = int64(binary.LittleEndian.Uint32(data))
	}
	res = make([]any, cnt)

	for i := range int(cnt) {
		res[i] = val
	}
	return res, err
}

// ReadBitPacked reads LSB-first bit-packed int64 values, (header >> 1) * 8 of them.
func ReadBitPacked(bytesReader *bytes.Reader, header, bitWidth uint64) ([]any, error) {
	cnt := (header >> 1) * 8
	return ReadBitPackedCount(bytesReader, cnt, bitWidth)
}

// ReadBitPackedCount reads cnt LSB-first bit-packed int64 values, as for the deprecated BIT_PACKED.
func ReadBitPackedCount(bytesReader *bytes.Reader, cnt, bitWidth uint64) ([]any, error) {
	if err := validateCount(cnt); err != nil {
		return nil, fmt.Errorf("ReadBitPackedCount: %w", err)
	}
	if cnt == 0 {
		return []any{}, nil
	}
	if bitWidth == 0 {
		res := make([]any, cnt)
		for i := range res {
			res[i] = int64(0)
		}
		return res, nil
	}

	// Reject counts needing far more bytes than remain, allowing the up to 8x that
	// ReadPlainBOOLEAN over-reads, so corrupt input cannot force huge allocations.
	byteCnt := (cnt*bitWidth + 7) / 8
	if remaining := uint64(bytesReader.Len()); byteCnt > remaining*8+8 {
		return nil, fmt.Errorf("ReadBitPackedCount: byte count %d exceeds remaining data size %d", byteCnt, remaining)
	}
	res := make([]any, 0, cnt)

	bytesBuf := make([]byte, byteCnt)
	if _, err := bytesReader.Read(bytesBuf); err != nil {
		return res, err
	}

	// Unpack bits using LSB-first order
	i := 0
	var resCur uint64 = 0
	resCurNeedBits := bitWidth
	var used uint64 = 0
	left := 8 - used
	b := bytesBuf[i]

	for uint64(len(res)) < cnt {
		if left >= resCurNeedBits {
			resCur |= uint64(((uint64(b) >> uint64(used)) & ((1 << uint64(resCurNeedBits)) - 1)) << uint64(bitWidth-resCurNeedBits))
			res = append(res, int64(resCur))
			left -= resCurNeedBits
			used += resCurNeedBits

			resCurNeedBits = bitWidth
			resCur = 0

			if left <= 0 && i+1 < len(bytesBuf) {
				i++
				b = bytesBuf[i]
				left = 8
				used = 0
			}
		} else {
			resCur |= uint64((uint64(b) >> uint64(used)) << uint64(bitWidth-resCurNeedBits))
			i++
			if i < len(bytesBuf) {
				b = bytesBuf[i]
			}
			resCurNeedBits -= left
			left = 8
			used = 0
		}
	}

	return res, nil
}

// res is INT64
// ReadRLEBitPackedHybrid decodes an RLE/bit-packed hybrid buffer into at most maxCount values.
func ReadRLEBitPackedHybrid(bytesReader *bytes.Reader, bitWidth, length, maxCount uint64) ([]any, error) {
	res := make([]any, 0)
	// Run headers are untrusted, so the expected count is what bounds allocation.
	if maxCount == 0 {
		return res, fmt.Errorf("ReadRLEBitPackedHybrid: maxCount must be positive")
	}
	if length <= 0 {
		lb, err := ReadPlainINT32(bytesReader, 1)
		if err != nil {
			return res, err
		}
		length = uint64(lb[0].(int32))
	}

	// A declared length past the remaining bytes is corrupt, and would size a buffer
	// by an untrusted field.
	if remaining := uint64(bytesReader.Len()); length > remaining {
		return res, fmt.Errorf("ReadRLEBitPackedHybrid: declared length %d exceeds remaining data %d", length, remaining)
	}

	buf := make([]byte, length)
	if _, err := bytesReader.Read(buf); err != nil {
		return res, err
	}

	newReader := bytes.NewReader(buf)
	for newReader.Len() > 0 {
		header, err := ReadUnsignedVarInt(newReader)
		if err != nil {
			return res, err
		}
		if header&1 == 0 {
			buf, err := ReadRLE(newReader, header, bitWidth, maxCount-uint64(len(res)))
			if err != nil {
				return res, err
			}
			res = append(res, buf...)

		} else {
			// A zero-width run consumes no input, so clamp to maxCount (decoding ends there)
			// and compare groups first so groups*8 cannot overflow.
			cnt := maxCount - uint64(len(res))
			if groups := header >> 1; groups <= cnt/8 {
				cnt = min(groups*8, cnt)
			}
			buf, err := ReadBitPackedCount(newReader, cnt, bitWidth)
			if err != nil {
				return res, err
			}
			res = append(res, buf...)
		}
		if uint64(len(res)) >= maxCount {
			return res[:maxCount], nil
		}
	}
	return res, nil
}
