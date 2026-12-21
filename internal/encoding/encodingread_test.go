package encoding

import (
	"bytes"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

//nolint:gocognit
func TestReadByteStreamSplit(t *testing.T) {
	t.Run("float32", func(t *testing.T) {
		testCases := []struct {
			name     string
			input    []byte
			count    uint64
			expected []any
		}{
			{
				name:     "single_value",
				input:    []byte{0x00, 0x00, 0x80, 0x3F}, // 1.0 in IEEE 754, byte-stream split format
				count:    1,
				expected: []any{math.Float32frombits(0x3F800000)}, // 1.0
			},
			{
				name:     "empty_count",
				input:    []byte{},
				count:    0,
				expected: []any{},
			},
		}

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				reader := bytes.NewReader(tc.input)
				result, err := ReadByteStreamSplitFloat32(reader, tc.count)
				if tc.count > 0 && len(tc.input) >= int(tc.count*4) {
					require.NoError(t, err)
				}

				require.Len(t, result, len(tc.expected))

				for i, expected := range tc.expected {
					if i < len(result) {
						require.Equal(t, expected, result[i], "Value mismatch at index %d", i)
					}
				}
			})
		}
	})

	t.Run("float32_error", func(t *testing.T) {
		// Test insufficient data
		reader := bytes.NewReader([]byte{0x00, 0x00}) // Only 2 bytes, need 4
		_, err := ReadByteStreamSplitFloat32(reader, 1)
		require.Error(t, err)
		require.Contains(t, err.Error(), "unexpected EOF")
	})

	t.Run("float64", func(t *testing.T) {
		testCases := []struct {
			name     string
			input    []byte
			count    uint64
			expected []any
		}{
			{
				name:     "single_value",
				input:    []byte{0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xF0, 0x3F}, // 1.0 in IEEE 754, byte-stream split format
				count:    1,
				expected: []any{math.Float64frombits(0x3FF0000000000000)}, // 1.0
			},
			{
				name:     "empty_count",
				input:    []byte{},
				count:    0,
				expected: []any{},
			},
		}

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				reader := bytes.NewReader(tc.input)
				result, err := ReadByteStreamSplitFloat64(reader, tc.count)
				if tc.count > 0 && len(tc.input) >= int(tc.count*8) {
					require.NoError(t, err)
				}

				require.Len(t, result, len(tc.expected))

				for i, expected := range tc.expected {
					if i < len(result) {
						require.Equal(t, expected, result[i], "Value mismatch at index %d", i)
					}
				}
			})
		}
	})

	t.Run("float64_error", func(t *testing.T) {
		// Test insufficient data
		reader := bytes.NewReader([]byte{0x00, 0x00, 0x00, 0x00}) // Only 4 bytes, need 8
		_, err := ReadByteStreamSplitFloat64(reader, 1)
		require.Error(t, err)
		require.Contains(t, err.Error(), "unexpected EOF")
	})

	t.Run("int32", func(t *testing.T) {
		testCases := []struct {
			name     string
			input    []any
			count    uint64
			expected []any
		}{
			{
				name:     "single_value",
				input:    []any{int32(12345)},
				count:    1,
				expected: []any{int32(12345)},
			},
			{
				name:     "multiple_values",
				input:    []any{int32(1), int32(2), int32(-3)},
				count:    3,
				expected: []any{int32(1), int32(2), int32(-3)},
			},
			{
				name:     "empty_count",
				input:    []any{},
				count:    0,
				expected: []any{},
			},
		}

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				// Write then read
				buf := WriteByteStreamSplitINT32(tc.input)
				reader := bytes.NewReader(buf)
				result, err := ReadByteStreamSplitINT32(reader, tc.count)
				require.NoError(t, err)
				require.Equal(t, len(tc.expected), len(result))
				for i := range tc.expected {
					require.Equal(t, tc.expected[i], result[i])
				}
			})
		}
	})

	t.Run("int32_error", func(t *testing.T) {
		// Test insufficient data
		reader := bytes.NewReader([]byte{0x00, 0x00}) // Only 2 bytes, need 4
		_, err := ReadByteStreamSplitINT32(reader, 1)
		require.Error(t, err)
		require.Contains(t, err.Error(), "unexpected EOF")
	})

	t.Run("int64", func(t *testing.T) {
		testCases := []struct {
			name     string
			input    []any
			count    uint64
			expected []any
		}{
			{
				name:     "single_value",
				input:    []any{int64(1234567890123)},
				count:    1,
				expected: []any{int64(1234567890123)},
			},
			{
				name:     "multiple_values",
				input:    []any{int64(1), int64(2), int64(-3)},
				count:    3,
				expected: []any{int64(1), int64(2), int64(-3)},
			},
			{
				name:     "empty_count",
				input:    []any{},
				count:    0,
				expected: []any{},
			},
		}

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				// Write then read
				buf := WriteByteStreamSplitINT64(tc.input)
				reader := bytes.NewReader(buf)
				result, err := ReadByteStreamSplitINT64(reader, tc.count)
				require.NoError(t, err)
				require.Equal(t, len(tc.expected), len(result))
				for i := range tc.expected {
					require.Equal(t, tc.expected[i], result[i])
				}
			})
		}
	})

	t.Run("int64_error", func(t *testing.T) {
		// Test insufficient data
		reader := bytes.NewReader([]byte{0x00, 0x00, 0x00, 0x00}) // Only 4 bytes, need 8
		_, err := ReadByteStreamSplitINT64(reader, 1)
		require.Error(t, err)
		require.Contains(t, err.Error(), "unexpected EOF")
	})

	t.Run("fixed_len_byte_array", func(t *testing.T) {
		testCases := []struct {
			name     string
			input    []any
			count    uint64
			elemSize uint64
			expected []any
		}{
			{
				name:     "single_value",
				input:    []any{"abcd"},
				count:    1,
				elemSize: 4,
				expected: []any{"abcd"},
			},
			{
				name:     "multiple_values",
				input:    []any{"ab", "cd", "ef"},
				count:    3,
				elemSize: 2,
				expected: []any{"ab", "cd", "ef"},
			},
			{
				name:     "empty_count",
				input:    []any{},
				count:    0,
				elemSize: 2,
				expected: []any{},
			},
		}

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				// Write then read
				buf := WriteByteStreamSplitFixedLenByteArray(tc.input)
				reader := bytes.NewReader(buf)
				result, err := ReadByteStreamSplitFixedLenByteArray(reader, tc.count, tc.elemSize)
				require.NoError(t, err)
				require.Equal(t, len(tc.expected), len(result))
				for i := range tc.expected {
					require.Equal(t, tc.expected[i], result[i])
				}
			})
		}
	})

	t.Run("fixed_len_byte_array_error", func(t *testing.T) {
		// Test insufficient data
		reader := bytes.NewReader([]byte{0x00, 0x00}) // Only 2 bytes, need 4
		_, err := ReadByteStreamSplitFixedLenByteArray(reader, 1, 4)
		require.Error(t, err)
		require.Contains(t, err.Error(), "unexpected EOF")

		// Test zero element size
		reader2 := bytes.NewReader([]byte{0x00, 0x00, 0x00, 0x00})
		_, err = ReadByteStreamSplitFixedLenByteArray(reader2, 1, 0)
		require.Error(t, err)
		require.Contains(t, err.Error(), "element size must be > 0")
	})

	t.Run("invalid_count", func(t *testing.T) {
		tests := []struct {
			name      string
			count     uint64
			expectErr bool
		}{
			{
				name:      "float32_invalid_count",
				count:     maxAllowedCount + 1,
				expectErr: true,
			},
			{
				name:      "float64_invalid_count",
				count:     maxAllowedCount + 1,
				expectErr: true,
			},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				reader := bytes.NewReader([]byte{})

				if tt.name == "float32_invalid_count" {
					_, err := ReadByteStreamSplitFloat32(reader, tt.count)
					if tt.expectErr {
						require.Error(t, err)
						require.Contains(t, err.Error(), "invalid count")
					}
				} else {
					_, err := ReadByteStreamSplitFloat64(reader, tt.count)
					if tt.expectErr {
						require.Error(t, err)
						require.Contains(t, err.Error(), "invalid count")
					}
				}
			})
		}
	})
}

func TestValidateCount(t *testing.T) {
	tests := []struct {
		name        string
		count       uint64
		expectError bool
		errorMsg    string
	}{
		{
			name:        "zero_count",
			count:       0,
			expectError: false,
		},
		{
			name:        "small_count",
			count:       100,
			expectError: false,
		},
		{
			name:        "medium_count",
			count:       1000000,
			expectError: false,
		},
		{
			name:        "large_valid_count",
			count:       maxAllowedCount, // max int
			expectError: false,
		},
		{
			name:        "count_exceeds_max_int",
			count:       maxAllowedCount + 1,
			expectError: true,
			errorMsg:    "invalid count",
		},
		{
			name:        "max_uint64",
			count:       ^uint64(0),
			expectError: true,
			errorMsg:    "invalid count",
		},
		{
			name:        "very_large_count",
			count:       uint64(1) << 63,
			expectError: true,
			errorMsg:    "invalid count",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateCount(tt.count)

			if tt.expectError {
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.errorMsg)
			} else {
				require.NoError(t, err)
			}
		})
	}
}
