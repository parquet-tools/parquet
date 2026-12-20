package reader

import (
	"bytes"
	"fmt"
	"io"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/compress"
	"github.com/parquet-tools/parquet/internal/encryption"
	"github.com/parquet-tools/parquet/internal/layout"
	"github.com/parquet-tools/parquet/internal/perr"
)

// decodeDictionaryPage decodes an uncompressed dictionary page; a positive expectedWidth fixes the FIXED_LEN_BYTE_ARRAY width.
func decodeDictionaryPage(data []byte, pageHeader *format.PageHeader, physicalType format.Type, expectedWidth int32) ([]any, error) {
	dictHeader := pageHeader.DictionaryPageHeader
	if dictHeader == nil {
		return nil, fmt.Errorf("missing dictionary page header")
	}

	// Dictionary pages typically use PLAIN or PLAIN_DICTIONARY encoding
	if dictHeader.Encoding != format.Encoding_PLAIN && dictHeader.Encoding != format.Encoding_PLAIN_DICTIONARY {
		return nil, fmt.Errorf("unsupported encoding for dictionary: %v", dictHeader.Encoding)
	}

	numValues := dictHeader.NumValues
	if physicalType == format.Type_FIXED_LEN_BYTE_ARRAY && numValues == 0 && len(data) != 0 {
		return nil, fmt.Errorf("invalid fixed-width dictionary: %d bytes for 0 entries", len(data))
	}
	var width int
	if physicalType == format.Type_FIXED_LEN_BYTE_ARRAY && numValues > 0 {
		// PLAIN dictionary entries have no length prefix or padding.
		width = len(data) / int(numValues)
		if width == 0 || len(data)%int(numValues) != 0 || expectedWidth > 0 && width != int(expectedWidth) {
			return nil, fmt.Errorf("invalid fixed-width dictionary: %d bytes for %d entries", len(data), numValues)
		}
	}
	// The layout decoder checks the count against the data before allocating, as page reads do.
	values, err := layout.ReadDictionaryValues(bytes.NewReader(data), physicalType, numValues, uint64(width))
	if err != nil {
		return nil, fmt.Errorf("decode dictionary values: %w", err)
	}

	return values, nil
}

// pageCompressor returns the compressor configured in opt, or the default one.
func pageCompressor(opt layout.PageReadOptions) *compress.Compressor {
	if opt.Compressor != nil {
		return opt.Compressor
	}
	return compress.DefaultCompressor()
}

// readPageBody seeks to dataOffset, reads the page body, decrypting it with any opt.Decryptor,
// checks its CRC and decompresses it.
func readPageBody(pFile io.ReadSeeker, dataOffset int64, pageHeader *format.PageHeader, codec format.CompressionCodec, opt layout.PageReadOptions) ([]byte, error) {
	decryptor := opt.Decryptor
	if _, err := pFile.Seek(dataOffset, io.SeekStart); err != nil {
		return nil, fmt.Errorf("seek to page data: %w", err)
	}

	maxPageSize := layout.ResolveSizeLimit(opt.MaxPageSize, layout.DefaultMaxPageSize)
	var compressedData []byte
	if decryptor == nil {
		if err := checkCompressedPageSize(pageHeader, maxPageSize); err != nil {
			return nil, err
		}
		compressedData = make([]byte, pageHeader.CompressedPageSize)
		if _, err := io.ReadFull(pFile, compressedData); err != nil {
			return nil, fmt.Errorf("read compressed page data: %w", err)
		}
	} else {
		module, err := layout.ReadPageModule(pFile, maxPageSize)
		if err != nil {
			return nil, fmt.Errorf("read encrypted page body: %w", err)
		}
		if decryptor.Algorithm == layout.PageEncryptionAESGCMCTR {
			compressedData, err = encryption.DecryptCTR(decryptor.Key, module)
		} else {
			compressedData, err = encryption.DecryptGCM(decryptor.Key, dictionaryOrDataPageAAD(decryptor, pageHeader), module)
		}
		if err != nil {
			return nil, fmt.Errorf("decrypt page body: %w", err)
		}
	}

	if err := common.ValidatePageCRC(pageHeader.IsSetCrc(), pageHeader.GetCrc(), opt.CRCMode, compressedData); err != nil {
		return nil, perr.Errorf(perr.ErrInvalidFile, "CRC validation failed: %w", err)
	}

	uncompressed, err := pageCompressor(opt).UncompressWithExpectedSize(compressedData, codec, int64(pageHeader.UncompressedPageSize))
	if err != nil {
		return nil, fmt.Errorf("decompress page data: %w", err)
	}
	return uncompressed, nil
}

func dictionaryOrDataPageAAD(decryptor *layout.PageDecryptor, pageHeader *format.PageHeader) []byte {
	moduleType := encryption.ModuleDataPage
	pageOrdinal := decryptor.PageOrdinal
	if pageHeader.GetType() == format.PageType_DICTIONARY_PAGE {
		moduleType = encryption.ModuleDictionaryPage
		pageOrdinal = 0
	}
	return encryption.AAD(decryptor.AADPrefix, decryptor.AADFileUnique, moduleType, decryptor.RowGroupOrdinal, decryptor.ColumnOrdinal, pageOrdinal)
}
