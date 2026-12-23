package encoding

import (
	"bytes"
	"testing"
)

func FuzzIntDecoder(f *testing.F) {
	f.Add([]byte{}, uint(1), uint(1), true, false)
	// RLE run: header=8 (4 repeats), value byte 0x00
	f.Add([]byte{0x08, 0x00}, uint(1), uint(4), true, false)
	// bit-packed run: header=3 (1 group of 8), 1 byte of data
	f.Add([]byte{0x03, 0xFF}, uint(1), uint(8), true, false)
	// The same RLE run behind a 4-byte length prefix.
	f.Add([]byte{0x02, 0x00, 0x00, 0x00, 0x08, 0x00}, uint(1), uint(4), true, true)
	// Two values at width 8 need two bytes but only one is present.
	f.Add([]byte{0xFF}, uint(8), uint(2), false, false)

	f.Fuzz(func(t *testing.T, data []byte, width, count uint, hybrid, prefixed bool) {
		// The count is independent of the input, so streams too short for it are explored, and
		// bounded, as a page bounds it, so a zero-width run cannot make decoding loop for long.
		n := uint64(count % 4096)
		for _, read := range []func(*IntDecoder) error{
			func(d *IntDecoder) error {
				for range n {
					if _, err := d.Next(); err != nil {
						return err
					}
				}
				return nil
			},
			func(d *IntDecoder) error { _, err := d.Count(0); return err },
			func(d *IntDecoder) error { return d.Skip(n) },
		} {
			if d, err := NewIntDecoder(bytes.NewReader(data), uint64(width%66), n, hybrid, prefixed); err == nil {
				_ = read(d)
			}
			if d, err := NewMSBPackedDecoder(bytes.NewReader(data), uint64(width%66), n); err == nil {
				_ = read(d)
			}
		}
	})
}
