package layout

import (
	"bytes"
	"context"
	"fmt"
	"io"

	"github.com/apache/thrift/lib/go/thrift"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/columnpath"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/compress"
	"github.com/parquet-tools/parquet/internal/perr"
	"github.com/parquet-tools/parquet/internal/schema"
)

// PageReadOptions controls optional behavior when reading pages.
type PageReadOptions struct {
	Context    context.Context
	CRCMode    common.CRCMode
	Compressor *compress.Compressor
	// MaxPageSize limits a page's stored size; 0 means DefaultMaxPageSize and NoSizeLimit means none.
	MaxPageSize int64
	// MaxDecodedBatchBytes limits DELTA byte-array bytes per batch; 0 means the default and NoSizeLimit means none.
	MaxDecodedBatchBytes int64
	Decryptor            *PageDecryptor
}

// Decode replaces a dictionary-encoded page's indices with dictPage values, rejecting invalid indices.
func (page *Page) Decode(dictPage *Page) error {
	if page == nil || page.DataTable == nil ||
		(page.Header.DataPageHeader == nil && page.Header.DataPageHeaderV2 == nil) {
		return nil
	}

	if page.Header.DataPageHeader != nil &&
		(page.Header.DataPageHeader.Encoding != format.Encoding_RLE_DICTIONARY &&
			page.Header.DataPageHeader.Encoding != format.Encoding_PLAIN_DICTIONARY) {
		return nil
	}

	if page.Header.DataPageHeaderV2 != nil &&
		(page.Header.DataPageHeaderV2.Encoding != format.Encoding_RLE_DICTIONARY &&
			page.Header.DataPageHeaderV2.Encoding != format.Encoding_PLAIN_DICTIONARY) {
		return nil
	}

	hasDict := dictPage != nil && dictPage.DataTable != nil
	var dictSize int64
	if hasDict {
		dictSize = int64(len(dictPage.DataTable.Values))
	}
	for i, value := range page.DataTable.Values {
		if value == nil {
			continue
		}
		if !hasDict {
			return fmt.Errorf("dictionary-encoded page has no dictionary")
		}
		index, ok := value.(int64)
		if !ok {
			return fmt.Errorf("dictionary index has type %T", value)
		}
		if index < 0 || index >= dictSize {
			return fmt.Errorf("dictionary index %d out of range [0, %d)", index, dictSize)
		}
		page.DataTable.Values[i] = dictPage.DataTable.Values[index]
	}
	return nil
}

// Read page RawData
func ReadPageRawData(thriftReader *thrift.TBufferedTransport, schemaHandler *schema.SchemaHandler, colMetaData *format.ColumnMetaData, opts *PageReadOptions) (*Page, error) {
	if err := opts.Validate(); err != nil {
		return nil, err
	}
	var opt PageReadOptions
	if opts != nil {
		opt = *opts
	}
	opt.MaxPageSize = ResolveSizeLimit(opt.MaxPageSize, DefaultMaxPageSize)
	var err error

	pageHeader, err := readPageHeader(thriftReader, opt)
	if err != nil {
		return nil, fmt.Errorf("read page header: %w", err)
	}

	var page *Page
	if pageHeader.GetType() == format.PageType_DATA_PAGE || pageHeader.GetType() == format.PageType_DATA_PAGE_V2 {
		page = NewDataPage()
	} else if pageHeader.GetType() == format.PageType_DICTIONARY_PAGE {
		page = NewDictPage()
	} else {
		return page, fmt.Errorf("unsupported page type: %v", pageHeader.GetType())
	}

	compressedPageSize := pageHeader.GetCompressedPageSize()
	if compressedPageSize < 0 || int64(compressedPageSize) > opt.MaxPageSize {
		return nil, PageSizeError(int64(compressedPageSize), opt.MaxPageSize)
	}
	var buf []byte
	if opt.Decryptor != nil {
		buf, err = readEncryptedPageBody(thriftReader, pageHeader, opt)
		if err != nil {
			return nil, fmt.Errorf("read encrypted page body: %w", err)
		}
	} else {
		buf = make([]byte, compressedPageSize)
		if _, err := io.ReadFull(thriftReader, buf); err != nil {
			return nil, fmt.Errorf("read page body: %w", err)
		}
	}

	if err := common.ValidatePageCRC(pageHeader.IsSetCrc(), pageHeader.GetCrc(), opt.CRCMode, buf); err != nil {
		return nil, perr.Errorf(perr.ErrInvalidFile, "CRC validation failed: %w", err)
	}

	page.Header = pageHeader
	page.CompressType = colMetaData.GetCodec()
	page.RawData = buf
	page.compressor = opt.Compressor
	page.maxDecodedBatchBytes = opt.MaxDecodedBatchBytes
	page.chunkValues = colMetaData.GetNumValues()
	page.Path = make([]string, 0)
	page.Path = append(page.Path, schemaHandler.GetRootInName())
	page.Path = append(page.Path, colMetaData.GetPathInSchema()...)
	se, err := columnElement(schemaHandler, common.PathToStr(page.Path))
	if err != nil {
		return nil, err
	}
	page.Schema = se
	if opt.Decryptor != nil && (pageHeader.GetType() == format.PageType_DATA_PAGE || pageHeader.GetType() == format.PageType_DATA_PAGE_V2) {
		opt.Decryptor.PageOrdinal++
	}
	return page, nil
}

// Get values from raw data
func (p *Page) GetValueFromRawData() error {
	switch p.Header.GetType() {
	case format.PageType_DICTIONARY_PAGE:
		return p.processDictionaryPage()
	case format.PageType_DATA_PAGE, format.PageType_DATA_PAGE_V2:
		return p.decodeBatchValues()
	default:
		return fmt.Errorf("unsupported page type")
	}
}

// Process dictionary page
func (p *Page) processDictionaryPage() error {
	if p.Schema == nil {
		return fmt.Errorf("page schema is nil")
	}
	if p.Schema.Type == nil {
		return fmt.Errorf("page schema type is nil")
	}
	if p.Header == nil {
		return fmt.Errorf("page header is nil")
	}
	if p.Header.DictionaryPageHeader == nil {
		return fmt.Errorf("page dictionary header is nil")
	}
	if p.DataTable == nil {
		return fmt.Errorf("page data table is nil")
	}

	bytesReader := bytes.NewReader(p.RawData)
	values, err := ReadDictionaryValues(bytesReader, *p.Schema.Type, p.Header.DictionaryPageHeader.GetNumValues(), uint64(p.Schema.GetTypeLength()))
	if err != nil {
		return fmt.Errorf("read plain values from dictionary page: %w", err)
	}
	p.DataTable.Values = values
	return nil
}

// ReadPageHeader reads a page header using ctx.
func ReadPageHeader(ctx context.Context, thriftReader *thrift.TBufferedTransport) (*format.PageHeader, error) {
	protocol := thrift.NewTCompactProtocolConf(thriftReader, &thrift.TConfiguration{})
	pageHeader := format.NewPageHeader()
	if err := pageHeader.Read(ctx, protocol); err != nil {
		return pageHeader, fmt.Errorf("decode page header: %w", err)
	}
	return pageHeader, nil
}

func readPageHeader(thriftReader *thrift.TBufferedTransport, opt PageReadOptions) (*format.PageHeader, error) {
	if opt.Decryptor == nil {
		return ReadPageHeader(pageContext(opt), thriftReader)
	}
	module, err := ReadPageModule(thriftReader, opt.MaxPageSize)
	if err != nil {
		return nil, fmt.Errorf("read encrypted page header module: %w", err)
	}
	pageHeader, err := decryptPageHeader(pageContext(opt), module, opt.Decryptor)
	if err != nil {
		return nil, fmt.Errorf("decrypt page header: %w", err)
	}
	return pageHeader, nil
}

func pageContext(opt PageReadOptions) context.Context {
	if opt.Context == nil {
		return context.Background()
	}
	return opt.Context
}

// Read page from parquet file
func ReadPage(thriftReader *thrift.TBufferedTransport, schemaHandler *schema.SchemaHandler, colMetaData *format.ColumnMetaData, opts *PageReadOptions) (*Page, int64, int64, error) {
	if err := opts.Validate(); err != nil {
		return nil, 0, 0, err
	}
	var opt PageReadOptions
	if opts != nil {
		opt = *opts
	}
	opt.MaxPageSize = ResolveSizeLimit(opt.MaxPageSize, DefaultMaxPageSize)

	pageHeader, err := readPageHeader(thriftReader, opt)
	if err != nil {
		return nil, 0, 0, fmt.Errorf("read page header: %w", err)
	}

	compressedPageSize := pageHeader.GetCompressedPageSize()
	if compressedPageSize < 0 || int64(compressedPageSize) > opt.MaxPageSize {
		return nil, 0, 0, PageSizeError(int64(compressedPageSize), opt.MaxPageSize)
	}

	path := make([]string, 0)
	path = append(path, schemaHandler.GetRootInName())
	path = append(path, colMetaData.GetPathInSchema()...)
	name := common.PathToStr(path)
	// Check the column before reading and decompressing the page body for it.
	_, maxRepetitionLevel, maxDefinitionLevel, err := columnLevels(schemaHandler, path)
	if err != nil {
		return nil, 0, 0, err
	}

	var buf, values []byte
	if pageHeader.GetType() == format.PageType_DATA_PAGE_V2 {
		buf, values, err = readPageV2Data(thriftReader, pageHeader, colMetaData, opt.Compressor, opt, maxRepetitionLevel, maxDefinitionLevel)
	} else {
		buf, err = readPageV1Data(thriftReader, pageHeader, colMetaData, opt.Compressor, opt)
	}
	if err != nil {
		return nil, 0, 0, fmt.Errorf("read page data: %w", err)
	}

	switch pageHeader.GetType() {
	case format.PageType_DICTIONARY_PAGE:
		page, err := readDictionaryPageBody(pageHeader, buf, path, name, schemaHandler, colMetaData)
		if err != nil {
			return nil, 0, 0, fmt.Errorf("read dictionary page body: %w", err)
		}
		return page, 0, 0, nil
	case format.PageType_DATA_PAGE, format.PageType_DATA_PAGE_V2:
		page, numValues, numRows, err := readDataPageBody(pageHeader, buf, values, path, name, schemaHandler, colMetaData, opt.MaxDecodedBatchBytes)
		if err == nil && opt.Decryptor != nil {
			opt.Decryptor.PageOrdinal++
		}
		if err != nil {
			return page, numValues, numRows, fmt.Errorf("read data page body: %w", err)
		}
		return page, numValues, numRows, nil
	case format.PageType_INDEX_PAGE:
		return nil, 0, 0, fmt.Errorf("unsupported page type: INDEX_PAGE")
	default:
		return nil, 0, 0, fmt.Errorf("error page type %v", pageHeader.GetType())
	}
}

// columnElement returns the leaf schema element at an internal column path, which a missing path must not alias to the root.
func columnElement(sh *schema.SchemaHandler, path string) (*format.SchemaElement, error) {
	idx, ok := sh.MapIndex[path]
	if !ok || idx < 0 || int(idx) >= len(sh.SchemaElements) || sh.SchemaElements[idx] == nil {
		return nil, fmt.Errorf("column %s is not in the schema", columnpath.FromInternal(sh.InPathToExPath, path))
	}
	// A group has no physical type, and GetType would read it as BOOLEAN.
	if sh.SchemaElements[idx].Type == nil {
		return nil, fmt.Errorf("column %s is not a leaf in the schema", columnpath.FromInternal(sh.InPathToExPath, path))
	}
	return sh.SchemaElements[idx], nil
}

// columnLevels returns the leaf schema element at an internal column path and its maximum repetition and definition levels.
func columnLevels(sh *schema.SchemaHandler, path []string) (*format.SchemaElement, int32, int32, error) {
	se, err := columnElement(sh, common.PathToStr(path))
	if err != nil {
		return nil, 0, 0, err
	}
	maxRL, err := sh.MaxRepetitionLevel(path)
	if err != nil {
		return nil, 0, 0, err
	}
	maxDL, err := sh.MaxDefinitionLevel(path)
	if err != nil {
		return nil, 0, 0, err
	}
	return se, maxRL, maxDL, nil
}
