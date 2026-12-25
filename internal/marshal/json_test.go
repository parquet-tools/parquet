package marshal

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
	"github.com/parquet-tools/parquet/internal/layout"
	"github.com/parquet-tools/parquet/internal/schema"
)

// TestEncodeJSONGeospatialObject covers the one primitive column that takes a JSON object, as
// every geospatial rendering is one.
func TestEncodeJSONGeospatialObject(t *testing.T) {
	sch, err := schema.NewSchemaHandlerFromJSON(`{
		"Tag": "name=parquet_go_root",
		"Fields": [{"Tag": "name=geom, type=BYTE_ARRAY, logicaltype=GEOMETRY"}]
	}`)
	require.NoError(t, err)

	// The hex rendering, which is the GEOMETRY default.
	rec := `{"geom":{"wkb_hex":"0101000000000000000000f03f0000000000000040","crs":"OGC:CRS84"}}`
	res, err := encodeJSONRows([]any{rec}, sch)
	require.NoError(t, err)

	table := (*res)[common.PathToStr([]string{"Parquet_go_root", "Geom"})]
	require.NotNil(t, table)
	require.Len(t, table.Values, 1)
	require.Equal(t,
		"\x01\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\xf0\x3f\x00\x00\x00\x00\x00\x00\x00\x40",
		table.Values[0])

	// A non-geospatial primitive still refuses one, which is the rule the case narrows.
	plain, err := schema.NewSchemaHandlerFromJSON(`{
		"Tag": "name=parquet_go_root",
		"Fields": [{"Tag": "name=s, type=BYTE_ARRAY, convertedtype=UTF8"}]
	}`)
	require.NoError(t, err)
	_, err = encodeJSONRows([]any{`{"s":{"a":1}}`}, plain)
	require.ErrorContains(t, err, "is primitive and cannot take a JSON object")
}

func TestEncodeJSON(t *testing.T) {
	tests := []struct {
		name         string
		schemaString string
		records      []any
		expectError  bool
		expectedCols int
		checkColumns func(t *testing.T, result *map[string]*layout.Table, sch *schema.SchemaHandler)
	}{
		{
			name: "empty_records",
			schemaString: `{
				"Tag": "name=parquet_go_root",
				"Fields": [
					{"Tag": "name=name, type=BYTE_ARRAY, convertedtype=UTF8", "Type": "string"},
					{"Tag": "name=age, type=INT32", "Type": "int32"}
				]
			}`,
			records:      []any{},
			expectedCols: 2,
			checkColumns: func(t *testing.T, result *map[string]*layout.Table, sch *schema.SchemaHandler) {
				// Should have 2 empty tables for the 2 schema fields
				require.Len(t, *result, 2)
			},
		},
		{
			name: "valid_json_data",
			schemaString: `{
				"Tag": "name=parquet_go_root",
				"Fields": [
					{"Tag": "name=name, type=BYTE_ARRAY, convertedtype=UTF8", "Type": "string"},
					{"Tag": "name=age, type=INT32", "Type": "int32"}
				]
			}`,
			records: []any{
				`{"name": "Alice", "age": 25}`,
				`{"name": "Bob", "age": 30}`,
				[]byte(`{"name": "Charlie", "age": 35}`), // Test []byte input as well
			},
			expectedCols: 2,
			checkColumns: func(t *testing.T, result *map[string]*layout.Table, sch *schema.SchemaHandler) {
				nameColumn := (*result)[sch.GetRootInName()+common.ParGoPathDelimiter+"Name"]
				require.NotNil(t, nameColumn)
				require.Len(t, nameColumn.Values, 3)
				require.Equal(t, "Alice", nameColumn.Values[0])

				ageColumn := (*result)[sch.GetRootInName()+common.ParGoPathDelimiter+"Age"]
				require.NotNil(t, ageColumn)
				require.Len(t, ageColumn.Values, 3)
			},
		},
		{
			name: "invalid_json",
			schemaString: `{
				"Tag": "name=parquet_go_root",
				"Fields": [
					{"Tag": "name=name, type=BYTE_ARRAY, convertedtype=UTF8", "Type": "string"}
				]
			}`,
			records: []any{
				`{"name": "Alice"`, // Invalid JSON - missing closing brace
			},
			expectError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sch, err := schema.NewSchemaHandlerFromJSON(tt.schemaString)
			require.NoError(t, err)

			result, err := encodeJSONRows(tt.records, sch)

			if tt.expectError {
				require.Error(t, err)
				require.Contains(t, err.Error(), "unexpected EOF")
				return
			}

			require.NoError(t, err)

			require.NotNil(t, result)

			if tt.expectedCols > 0 {
				require.Len(t, *result, tt.expectedCols)
			}

			if tt.checkColumns != nil {
				tt.checkColumns(t, result, sch)
			}
		})
	}
}

func TestEncodeJSON_Comprehensive(t *testing.T) {
	t.Run("simple_struct", func(t *testing.T) {
		schemaString := `{
			"Tag": "name=parquet_go_root",
			"Fields": [
				{"Tag": "name=name, type=BYTE_ARRAY, convertedtype=UTF8", "Type": "string"},
				{"Tag": "name=age, type=INT32", "Type": "int32"}
			]
		}`

		sch, err := schema.NewSchemaHandlerFromJSON(schemaString)
		require.NoError(t, err)

		jsonRecords := []any{
			`{"name": "Alice", "age": 25}`,
			[]byte(`{"name": "Bob", "age": 30}`),
		}

		result, err := encodeJSONRows(jsonRecords, sch)
		require.NoError(t, err)

		require.NotNil(t, result)
		require.Len(t, *result, 2)
	})

	t.Run("nested_struct", func(t *testing.T) {
		schemaString := `{
			"Tag": "name=parquet_go_root",
			"Fields": [
				{
					"Tag": "name=person",
					"Fields": [
						{"Tag": "name=name, type=BYTE_ARRAY, convertedtype=UTF8", "Type": "string"},
						{"Tag": "name=age, type=INT32", "Type": "int32"}
					]
				}
			]
		}`

		sch, err := schema.NewSchemaHandlerFromJSON(schemaString)
		require.NoError(t, err)

		jsonRecords := []any{
			`{"person": {"name": "Alice", "age": 25}}`,
		}

		result, err := encodeJSONRows(jsonRecords, sch)
		require.NoError(t, err)

		require.NotNil(t, result)
	})

	t.Run("optional_fields", func(t *testing.T) {
		schemaString := `{
			"Tag": "name=parquet_go_root",
			"Fields": [
				{"Tag": "name=name, type=BYTE_ARRAY, convertedtype=UTF8", "Type": "string"},
				{"Tag": "name=nickname, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=OPTIONAL", "Type": "string"}
			]
		}`

		sch, err := schema.NewSchemaHandlerFromJSON(schemaString)
		require.NoError(t, err)

		jsonRecords := []any{
			`{"name": "Alice"}`,                    // Missing optional field
			`{"name": "Bob", "nickname": "Bobby"}`, // Has optional field
		}

		result, err := encodeJSONRows(jsonRecords, sch)
		require.NoError(t, err)

		require.NotNil(t, result)

		// Check that optional field handling works
		nicknameColumn := (*result)[sch.GetRootInName()+common.ParGoPathDelimiter+"Nickname"]
		require.NotNil(t, nicknameColumn)
		require.Len(t, nicknameColumn.Values, 2)
	})

	t.Run("real_map_type", func(t *testing.T) {
		// Test simple map handling - this will be covered by more comprehensive tests below
		schemaString := `{
			"Tag": "name=parquet_go_root",
			"Fields": [
				{"Tag": "name=simple_map, type=BYTE_ARRAY, convertedtype=UTF8", "Type": "string"}
			]
		}`

		sch, err := schema.NewSchemaHandlerFromJSON(schemaString)
		require.NoError(t, err)

		jsonRecords := []any{
			`{"simple_map": "test_value"}`,
		}

		result, err := encodeJSONRows(jsonRecords, sch)
		require.NoError(t, err)

		require.NotNil(t, result)
	})

	t.Run("list_type", func(t *testing.T) {
		// Create schema with LIST converted type - use simpler array structure
		schemaString := `{
			"Tag": "name=parquet_go_root",
			"Fields": [
				{"Tag": "name=items, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=REPEATED", "Type": "[]string"}
			]
		}`

		sch, err := schema.NewSchemaHandlerFromJSON(schemaString)
		require.NoError(t, err)

		jsonRecords := []any{
			`{"items": ["item1", "item2", "item3"]}`,
			`{"items": []}`, // Empty list
		}

		result, err := encodeJSONRows(jsonRecords, sch)
		require.NoError(t, err)

		require.NotNil(t, result)
	})

	t.Run("repeated_field", func(t *testing.T) {
		// Create schema with repeated field (not LIST)
		schemaString := `{
			"Tag": "name=parquet_go_root",
			"Fields": [
				{"Tag": "name=numbers, type=INT32, repetitiontype=REPEATED", "Type": "int32"}
			]
		}`

		sch, err := schema.NewSchemaHandlerFromJSON(schemaString)
		require.NoError(t, err)

		jsonRecords := []any{
			`{"numbers": [1, 2, 3]}`,
			`{"numbers": []}`, // Empty repeated field
		}

		result, err := encodeJSONRows(jsonRecords, sch)
		require.NoError(t, err)

		require.NotNil(t, result)
	})

	t.Run("primitive_types", func(t *testing.T) {
		schemaString := `{
			"Tag": "name=parquet_go_root",
			"Fields": [
				{"Tag": "name=bool_val, type=BOOLEAN", "Type": "bool"},
				{"Tag": "name=int32_val, type=INT32", "Type": "int32"},
				{"Tag": "name=int64_val, type=INT64", "Type": "int64"},
				{"Tag": "name=float_val, type=FLOAT", "Type": "float32"},
				{"Tag": "name=double_val, type=DOUBLE", "Type": "float64"},
				{"Tag": "name=byte_array_val, type=BYTE_ARRAY, convertedtype=UTF8", "Type": "string"}
			]
		}`

		sch, err := schema.NewSchemaHandlerFromJSON(schemaString)
		require.NoError(t, err)

		jsonRecords := []any{
			`{
				"bool_val": true,
				"int32_val": 123,
				"int64_val": 456789,
				"float_val": 3.14,
				"double_val": 2.718281828,
				"byte_array_val": "hello"
			}`,
		}

		result, err := encodeJSONRows(jsonRecords, sch)
		require.NoError(t, err)

		require.NotNil(t, result)
		require.Len(t, *result, 6)
	})

	t.Run("missing_fields_in_json", func(t *testing.T) {
		schemaString := `{
			"Tag": "name=parquet_go_root",
			"Fields": [
				{"Tag": "name=required_field, type=BYTE_ARRAY, convertedtype=UTF8", "Type": "string"},
				{"Tag": "name=missing_field, type=INT32, repetitiontype=OPTIONAL", "Type": "int32"}
			]
		}`

		sch, err := schema.NewSchemaHandlerFromJSON(schemaString)
		require.NoError(t, err)

		jsonRecords := []any{
			`{"required_field": "present"}`, // Missing missing_field
		}

		result, err := encodeJSONRows(jsonRecords, sch)
		require.NoError(t, err)

		require.NotNil(t, result)

		// Check that missing fields get nil values
		missingColumn := (*result)[sch.GetRootInName()+common.ParGoPathDelimiter+"Missing_field"]
		require.NotNil(t, missingColumn)
		require.Len(t, missingColumn.Values, 1)
		require.Nil(t, missingColumn.Values[0])
	})

	t.Run("complex_nested_with_optional_map_values", func(t *testing.T) {
		// Test with nested structure and optional fields
		schemaString := `{
			"Tag": "name=parquet_go_root",
			"Fields": [
				{
					"Tag": "name=nested",
					"Fields": [
						{"Tag": "name=optional_field, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=OPTIONAL", "Type": "string"},
						{"Tag": "name=required_field, type=INT32", "Type": "int32"}
					]
				}
			]
		}`

		sch, err := schema.NewSchemaHandlerFromJSON(schemaString)
		require.NoError(t, err)

		jsonRecords := []any{
			`{"nested": {"required_field": 42}}`, // Missing optional_field
		}

		result, err := encodeJSONRows(jsonRecords, sch)
		require.NoError(t, err)

		require.NotNil(t, result)
	})

	t.Run("list_with_optional_elements", func(t *testing.T) {
		// Test list with optional elements
		schemaString := `{
			"Tag": "name=parquet_go_root",
			"Fields": [
				{"Tag": "name=optional_list, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=OPTIONAL", "Type": "string"}
			]
		}`

		sch, err := schema.NewSchemaHandlerFromJSON(schemaString)
		require.NoError(t, err)

		jsonRecords := []any{
			`{}`, // Missing optional list entirely
		}

		result, err := encodeJSONRows(jsonRecords, sch)
		require.NoError(t, err)

		require.NotNil(t, result)
	})
}

func TestEncodeJSON_EdgeCases(t *testing.T) {
	t.Run("json_decode_error", func(t *testing.T) {
		schemaString := `{
			"Tag": "name=parquet_go_root",
			"Fields": [
				{"Tag": "name=name, type=BYTE_ARRAY, convertedtype=UTF8", "Type": "string"}
			]
		}`

		sch, err := schema.NewSchemaHandlerFromJSON(schemaString)
		require.NoError(t, err)

		invalidJSON := []any{
			`{"name": "unclosed string`,
		}

		_, err = encodeJSONRows(invalidJSON, sch)
		require.Error(t, err)
		require.Contains(t, err.Error(), "unexpected EOF")
	})

	t.Run("type_conversion_error", func(t *testing.T) {
		schemaString := `{
			"Tag": "name=parquet_go_root",
			"Fields": [
				{"Tag": "name=number, type=INT32", "Type": "int32"}
			]
		}`

		sch, err := schema.NewSchemaHandlerFromJSON(schemaString)
		require.NoError(t, err)

		// A JSON string is the wrong form for a numeric column whatever it holds, so the
		// mismatch is reported before anything tries to parse the text.
		invalidTypeJSON := []any{
			`{"number": "not_a_number"}`,
		}

		_, err = encodeJSONRows(invalidTypeJSON, sch)
		require.Error(t, err)
		require.Contains(t, err.Error(), `INT32 column takes a JSON number, got string "not_a_number"`)
	})

	t.Run("empty_path_handling", func(t *testing.T) {
		schemaString := `{
			"Tag": "name=parquet_go_root",
			"Fields": [
				{
					"Tag": "name=nested",
					"Fields": [
						{"Tag": "name=field, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=OPTIONAL", "Type": "string"}
					]
				}
			]
		}`

		sch, err := schema.NewSchemaHandlerFromJSON(schemaString)
		require.NoError(t, err)

		// JSON with empty nested object
		jsonRecords := []any{
			`{"nested": {}}`,
		}

		result, err := encodeJSONRows(jsonRecords, sch)
		require.NoError(t, err)

		require.NotNil(t, result)
	})

	t.Run("ignored_schema_fields", func(t *testing.T) {
		schemaString := `{
			"Tag": "name=parquet_go_root",
			"Fields": [
				{"Tag": "name=known_field, type=BYTE_ARRAY, convertedtype=UTF8", "Type": "string"}
			]
		}`

		sch, err := schema.NewSchemaHandlerFromJSON(schemaString)
		require.NoError(t, err)

		// JSON with extra field not in schema
		jsonRecords := []any{
			`{
				"known_field": "value",
				"unknown_field": "this should be ignored"
			}`,
		}

		result, err := encodeJSONRows(jsonRecords, sch)
		require.NoError(t, err)

		require.NotNil(t, result)

		// Should only have known_field column
		require.Len(t, *result, 1)
	})

	t.Run("byte_slice_input", func(t *testing.T) {
		schemaString := `{
			"Tag": "name=parquet_go_root",
			"Fields": [
				{"Tag": "name=data, type=BYTE_ARRAY, convertedtype=UTF8", "Type": "string"}
			]
		}`

		sch, err := schema.NewSchemaHandlerFromJSON(schemaString)
		require.NoError(t, err)

		// Test both string and []byte inputs
		jsonRecords := []any{
			`{"data": "from_string"}`,
			[]byte(`{"data": "from_bytes"}`),
		}

		result, err := encodeJSONRows(jsonRecords, sch)
		require.NoError(t, err)

		require.NotNil(t, result)

		dataColumn := (*result)[sch.GetRootInName()+common.ParGoPathDelimiter+"Data"]
		require.NotNil(t, dataColumn)

		require.Len(t, dataColumn.Values, 2)

		require.Equal(t, "from_string", dataColumn.Values[0])

		require.Equal(t, "from_bytes", dataColumn.Values[1])
	})
}

func TestEncodeJSON_UseNumber(t *testing.T) {
	// Test that UseNumber() is working correctly for numeric precision
	schemaString := `{
		"Tag": "name=parquet_go_root",
		"Fields": [
			{"Tag": "name=large_number, type=INT64", "Type": "int64"}
		]
	}`

	sch, err := schema.NewSchemaHandlerFromJSON(schemaString)
	require.NoError(t, err)

	// Use a large number that would lose precision as float64
	jsonRecords := []any{
		`{"large_number": 9007199254740993}`, // 2^53 + 1, loses precision as float64
	}

	result, err := encodeJSONRows(jsonRecords, sch)
	require.NoError(t, err)

	require.NotNil(t, result)

	numberColumn := (*result)[sch.GetRootInName()+common.ParGoPathDelimiter+"Large_number"]
	require.NotNil(t, numberColumn)

	require.Len(t, numberColumn.Values, 1)

	// The value should be preserved as the exact integer
	expectedValue := int64(9007199254740993)
	require.Equal(t, expectedValue, numberColumn.Values[0])
}

// Test Real MAP type using Go struct to generate proper schema
func TestEncodeJSON_RealMapType(t *testing.T) {
	// Create schema using Go struct with MAP field
	type MapStruct struct {
		MapField map[string]int32 `parquet:"name=map, type=MAP, convertedtype=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32"`
	}

	sch, err := schema.NewSchemaHandlerFromStruct(new(MapStruct))
	require.NoError(t, err)

	// Test with non-empty map to trigger MAP handling code
	jsonRecords := []any{
		`{"MapField": {"key1": 100, "key2": 200, "key3": 300}}`,
	}

	result, err := encodeJSONRows(jsonRecords, sch)
	require.NoError(t, err)

	require.NotNil(t, result)

	// Test with empty map to trigger lines 71-78 (empty map handling)
	jsonRecords2 := []any{
		`{"MapField": {}}`,
	}

	result2, err := encodeJSONRows(jsonRecords2, sch)
	require.NoError(t, err)

	require.NotNil(t, result2)
}

// Test Real LIST type using Go struct to generate proper schema
func TestEncodeJSON_RealListType(t *testing.T) {
	// Create schema using Go struct with LIST field
	type ListStruct struct {
		ListField []string `parquet:"name=list, type=LIST, convertedtype=LIST, valuetype=BYTE_ARRAY, valueconvertedtype=UTF8"`
	}

	sch, err := schema.NewSchemaHandlerFromStruct(new(ListStruct))
	require.NoError(t, err)

	// Test with non-empty list to trigger LIST handling code
	jsonRecords := []any{
		`{"ListField": ["item1", "item2", "item3"]}`,
	}

	result, err := encodeJSONRows(jsonRecords, sch)
	require.NoError(t, err)

	require.NotNil(t, result)

	// Test with empty list to trigger lines 157-165 (empty list handling)
	jsonRecords2 := []any{
		`{"ListField": []}`,
	}

	result2, err := encodeJSONRows(jsonRecords2, sch)
	require.NoError(t, err)

	require.NotNil(t, result2)
}

// Test Repeated field type (non-LIST) with empty arrays (covers lines 189-213)
func TestEncodeJSON_RepeatedFieldEmpty(t *testing.T) {
	schemaString := `{
		"Tag": "name=parquet_go_root",
		"Fields": [
			{"Tag": "name=repeated_numbers, type=INT32, repetitiontype=REPEATED", "Type": "int32"}
		]
	}`

	sch, err := schema.NewSchemaHandlerFromJSON(schemaString)
	require.NoError(t, err)

	// Test with empty repeated field to trigger lines 190-198
	jsonRecords := []any{
		`{"repeated_numbers": []}`,
	}

	result, err := encodeJSONRows(jsonRecords, sch)
	require.NoError(t, err)

	require.NotNil(t, result)
}

func TestEncodeJSON_ComplexPath_IsChildPath(t *testing.T) {
	// Test cases that exercise the IsChildPath logic in the marshal code
	schemaString := `{
		"Tag": "name=parquet_go_root",
		"Fields": [
			{
				"Tag": "name=level1",
				"Fields": [
					{
						"Tag": "name=level2, repetitiontype=OPTIONAL",
						"Fields": [
							{"Tag": "name=leaf, type=BYTE_ARRAY, convertedtype=UTF8", "Type": "string"}
						]
					}
				]
			}
		]
	}`

	sch, err := schema.NewSchemaHandlerFromJSON(schemaString)
	require.NoError(t, err)

	// Test with missing nested fields to trigger IsChildPath logic
	jsonRecords := []any{
		`{"level1": {}}`, // Missing level2 entirely
	}

	result, err := encodeJSONRows(jsonRecords, sch)
	require.NoError(t, err)

	require.NotNil(t, result)

	// Should have created nil entries for missing nested fields
	leafColumn := (*result)[sch.GetRootInName()+common.ParGoPathDelimiter+"Level1"+common.ParGoPathDelimiter+"Level2"+common.ParGoPathDelimiter+"Leaf"]
	require.NotNil(t, leafColumn)
	require.Len(t, leafColumn.Values, 1)
	require.Nil(t, leafColumn.Values[0])
}

func TestEncodeJSON_StringToVariableName(t *testing.T) {
	// Test the StringToVariableName conversion used in struct handling
	schemaString := `{
		"Tag": "name=parquet_go_root",
		"Fields": [
			{"Tag": "name=camel_case_field, type=BYTE_ARRAY, convertedtype=UTF8", "Type": "string"},
			{"Tag": "name=simple_field, type=BYTE_ARRAY, convertedtype=UTF8", "Type": "string"}
		]
	}`

	sch, err := schema.NewSchemaHandlerFromJSON(schemaString)
	require.NoError(t, err)

	// Test with JSON keys that match schema - focus on the struct key mapping logic
	jsonRecords := []any{
		`{
			"camel_case_field": "value1",
			"simple_field": "value2"
		}`,
	}

	result, err := encodeJSONRows(jsonRecords, sch)
	require.NoError(t, err)

	require.NotNil(t, result)

	// Check that field names work correctly - verify they exist and have correct values
	field1Found := false
	field2Found := false

	for _, table := range *result {

		// Check if this is the camel_case_field
		if len(table.Values) == 1 && table.Values[0] == "value1" {
			field1Found = true
		}
		// Check if this is the simple_field
		if len(table.Values) == 1 && table.Values[0] == "value2" {
			field2Found = true
		}
	}

	require.True(t, field1Found)

	require.True(t, field2Found)
}

// Test types.JSONTypeToParquetType error handling (covers lines 218-222)
func TestEncodeJSON_TypeConversionError(t *testing.T) {
	schemaString := `{
		"Tag": "name=parquet_go_root",
		"Fields": [
			{"Tag": "name=timestamp_field, type=INT96", "Type": "string"}
		]
	}`

	_, err := schema.NewSchemaHandlerFromJSON(schemaString)
	require.NoError(t, err)
}

// Test map with invalid key access (covers line 125 condition)
func TestEncodeJSON_MapInvalidKeyAccess(t *testing.T) {
	schemaString := `{
		"Tag": "name=parquet_go_root",
		"Fields": [
			{
				"Tag": "name=struct_field",
				"Fields": [
					{"Tag": "name=present_field, type=BYTE_ARRAY, convertedtype=UTF8", "Type": "string"},
					{"Tag": "name=missing_field, type=INT32, repetitiontype=OPTIONAL", "Type": "int32"}
				]
			}
		]
	}`

	sch, err := schema.NewSchemaHandlerFromJSON(schemaString)
	require.NoError(t, err)

	// JSON with struct that has invalid map index access
	jsonRecords := []any{
		`{"struct_field": {"present_field": "value", "unknown_field": "ignored"}}`,
	}

	result, err := encodeJSONRows(jsonRecords, sch)
	require.NoError(t, err)

	require.NotNil(t, result)

	// Should have nil value for missing_field due to invalid key access path
	missingField := (*result)[sch.GetRootInName()+common.ParGoPathDelimiter+"Struct_field"+common.ParGoPathDelimiter+"Missing_field"]
	require.NotNil(t, missingField)
	require.Len(t, missingField.Values, 1)
	require.Nil(t, missingField.Values[0])
}

func TestEncodeJSON_InvalidMapIndexValue(t *testing.T) {
	// Test with valid map value but invalid index access
	schemaString := `{
		"Tag": "name=parquet_go_root",
		"Fields": [
			{"Tag": "name=field1, type=BYTE_ARRAY, convertedtype=UTF8", "Type": "string"},
			{"Tag": "name=field2, type=INT32", "Type": "int32"}
		]
	}`

	sch, err := schema.NewSchemaHandlerFromJSON(schemaString)
	require.NoError(t, err)

	// JSON with map index that would be invalid but still parseable
	jsonRecords := []any{
		`{
			"field1": "value1",
			"field2": 42
		}`,
	}

	result, err := encodeJSONRows(jsonRecords, sch)
	require.NoError(t, err)

	require.NotNil(t, result)

	// Should handle the valid case correctly
	field1 := (*result)[sch.GetRootInName()+common.ParGoPathDelimiter+"Field1"]
	require.NotNil(t, field1)
	require.Len(t, field1.Values, 1)
	require.Equal(t, "value1", field1.Values[0])
}

// Test MapIndex access with invalid values to trigger error paths
func TestEncodeJSON_MapIndexErrors(t *testing.T) {
	// Test struct field access that could have invalid map index
	schemaString := `{
		"Tag": "name=parquet_go_root",
		"Fields": [
			{
				"Tag": "name=struct_field",
				"Fields": [
					{"Tag": "name=valid_field, type=BYTE_ARRAY, convertedtype=UTF8", "Type": "string"},
					{"Tag": "name=another_field, type=INT32", "Type": "int32"}
				]
			}
		]
	}`

	sch, err := schema.NewSchemaHandlerFromJSON(schemaString)
	require.NoError(t, err)

	// A null for a REQUIRED field is refused rather than stored as a missing value.
	jsonRecords := []any{
		`{"struct_field": {"valid_field": "test", "another_field": null}}`,
	}

	_, err = encodeJSONRows(jsonRecords, sch)
	require.ErrorContains(t, err, "column struct_field.another_field is REQUIRED and cannot take a JSON null")
}

func TestEncodeJSONUnknown(t *testing.T) {
	schemaString := `{
		"Tag": "name=parquet_go_root",
		"Fields": [
			{"Tag": "name=customer", "Fields": [
				{"Tag": "name=id, type=INT32, logicaltype=UNKNOWN, repetitiontype=OPTIONAL", "Type": "int32"}
			]}
		]
	}`

	sch, err := schema.NewSchemaHandlerFromJSON(schemaString)
	require.NoError(t, err)

	t.Run("null_value_accepted", func(t *testing.T) {
		_, err := encodeJSONRows([]any{`{"customer":{"id":null}}`}, sch)
		require.NoError(t, err)
	})

	t.Run("non_null_value_rejected", func(t *testing.T) {
		_, err := encodeJSONRows([]any{`{"customer":{"id":42}}`}, sch)
		require.EqualError(t, err, "process JSON node: column customer.id: UNKNOWN column must have nil value, got non-nil")
	})
}

// Test struct field mapping with StringToVariableName conversion
func TestEncodeJSON_StructFieldMapping(t *testing.T) {
	schemaString := `{
		"Tag": "name=parquet_go_root",
		"Fields": [
			{
				"Tag": "name=nested_struct",
				"Fields": [
					{"Tag": "name=snake_case_field, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=OPTIONAL", "Type": "string"},
					{"Tag": "name=another_field, type=INT32, repetitiontype=OPTIONAL", "Type": "int32"}
				]
			}
		]
	}`

	sch, err := schema.NewSchemaHandlerFromJSON(schemaString)
	require.NoError(t, err)

	// Test struct with fields that require StringToVariableName conversion
	jsonRecords := []any{
		`{"nested_struct": {"snake_case_field": "test_value"}}`, // Missing another_field to trigger nil handling
	}

	result, err := encodeJSONRows(jsonRecords, sch)
	require.NoError(t, err)

	require.NotNil(t, result)
}

// Test nil map index values (covers line 125 IsValid() check)
func TestEncodeJSON_NilMapIndexValues(t *testing.T) {
	schemaString := `{
		"Tag": "name=parquet_go_root",
		"Fields": [
			{
				"Tag": "name=struct_field",
				"Fields": [
					{"Tag": "name=field1, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=OPTIONAL", "Type": "string"},
					{"Tag": "name=field2, type=INT32, repetitiontype=OPTIONAL", "Type": "int32"}
				]
			}
		]
	}`

	sch, err := schema.NewSchemaHandlerFromJSON(schemaString)
	require.NoError(t, err)

	// Test with struct that has missing fields to trigger IsValid() check
	jsonRecords := []any{
		`{"struct_field": {"field1": "present"}}`, // field2 is missing
	}

	result, err := encodeJSONRows(jsonRecords, sch)
	require.NoError(t, err)

	require.NotNil(t, result)

	// Verify field2 got nil value due to missing key
	field2Column := (*result)[sch.GetRootInName()+common.ParGoPathDelimiter+"Struct_field"+common.ParGoPathDelimiter+"Field2"]
	require.NotNil(t, field2Column)
	require.Len(t, field2Column.Values, 1)
	require.Nil(t, field2Column.Values[0])
}

// Test additional edge cases for comprehensive coverage
func TestEncodeJSON_AdditionalEdgeCases(t *testing.T) {
	// Test 1: Optional fields in MAP values (covers line 104-106 optional handling)
	t.Run("map_with_optional_values", func(t *testing.T) {
		type MapOptionalStruct struct {
			MapField map[string]*int32 `parquet:"name=map, type=MAP, convertedtype=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32"`
		}

		sch, err := schema.NewSchemaHandlerFromStruct(new(MapOptionalStruct))
		require.NoError(t, err)

		// Test map with optional values - some keys missing
		jsonRecords := []any{
			`{"MapField": {"key1": 100, "key3": 300}}`, // key2 missing to test optional handling
		}

		result, err := encodeJSONRows(jsonRecords, sch)
		require.NoError(t, err)

		require.NotNil(t, result)
	})

	// Test 2: Optional elements in LIST (covers line 182-184 optional handling)
	t.Run("list_with_optional_elements", func(t *testing.T) {
		type ListOptionalStruct struct {
			ListField []*string `parquet:"name=list, type=LIST, convertedtype=LIST, valuetype=BYTE_ARRAY, valueconvertedtype=UTF8"`
		}

		sch, err := schema.NewSchemaHandlerFromStruct(new(ListOptionalStruct))
		require.NoError(t, err)

		// Test list with string elements
		jsonRecords := []any{
			`{"ListField": ["item1", "item2", "item3"]}`,
		}

		result, err := encodeJSONRows(jsonRecords, sch)
		require.NoError(t, err)

		require.NotNil(t, result)
	})

	// Test 3: Multiple maps with different repetition levels (covers lines 90-94, 108-112)
	t.Run("multiple_map_entries", func(t *testing.T) {
		type MultiMapStruct struct {
			MapField map[string]int32 `parquet:"name=map, type=MAP, convertedtype=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32"`
		}

		sch, err := schema.NewSchemaHandlerFromStruct(new(MultiMapStruct))
		require.NoError(t, err)

		// Test map with multiple entries to trigger repetition level logic
		jsonRecords := []any{
			`{"MapField": {"first": 1, "second": 2, "third": 3, "fourth": 4}}`,
		}

		result, err := encodeJSONRows(jsonRecords, sch)
		require.NoError(t, err)

		require.NotNil(t, result)
	})

	// Test 4: Multiple list entries (covers lines 172-176, 206-210)
	t.Run("multiple_list_entries", func(t *testing.T) {
		type MultiListStruct struct {
			ListField []string `parquet:"name=list, type=LIST, convertedtype=LIST, valuetype=BYTE_ARRAY, valueconvertedtype=UTF8"`
		}

		sch, err := schema.NewSchemaHandlerFromStruct(new(MultiListStruct))
		require.NoError(t, err)

		// Test list with multiple entries to trigger repetition level logic
		jsonRecords := []any{
			`{"ListField": ["first", "second", "third", "fourth", "fifth"]}`,
		}

		result, err := encodeJSONRows(jsonRecords, sch)
		require.NoError(t, err)

		require.NotNil(t, result)
	})
}

func TestEncodeJSON_NodePoolReset(t *testing.T) {
	// Test that covers multiple JSON records to exercise nodePool.reset
	schemaString := `{
		"Tag": "name=parquet_go_root",
		"Fields": [
			{"Tag": "name=id, type=INT32", "Type": "int32"},
			{"Tag": "name=name, type=BYTE_ARRAY, convertedtype=UTF8", "Type": "string"}
		]
	}`

	sch, err := schema.NewSchemaHandlerFromJSON(schemaString)
	require.NoError(t, err)

	// Multiple records to exercise the node buffer reset logic
	jsonRecords := []any{
		`{"id": 1, "name": "first"}`,
		`{"id": 2, "name": "second"}`,
		`{"id": 3, "name": "third"}`,
	}

	result, err := encodeJSONRows(jsonRecords, sch)
	require.NoError(t, err)

	require.NotNil(t, result)

	// Verify all records were processed
	idColumn := (*result)[sch.GetRootInName()+common.ParGoPathDelimiter+"Id"]
	nameColumn := (*result)[sch.GetRootInName()+common.ParGoPathDelimiter+"Name"]

	require.NotNil(t, idColumn)
	require.Len(t, idColumn.Values, 3)

	require.NotNil(t, nameColumn)
	require.Len(t, nameColumn.Values, 3)

	// Check specific values
	expectedIds := []int32{1, 2, 3}
	expectedNames := []string{"first", "second", "third"}

	for i := 0; i < 3; i++ {
		require.Equal(t, expectedIds[i], idColumn.Values[i], "Expected correct id value at index %d", i)
		require.Equal(t, expectedNames[i], nameColumn.Values[i], "Expected correct name value at index %d", i)
	}
}

// TestEncodeJSON_ShapeMustMatchColumn checks every value shape against every column kind.
func TestEncodeJSON_ShapeMustMatchColumn(t *testing.T) {
	columns := []struct {
		name    string
		tag     string
		samples map[string]string
	}{
		{
			name: "primitive",
			tag:  `{"Tag": "name=col, type=BYTE_ARRAY, convertedtype=UTF8"}`,
			samples: map[string]string{
				"scalar": `"text"`, "object": `{"a":"b"}`, "array": `["a"]`, "null": `null`,
			},
		},
		{
			name: "repeated primitive",
			tag:  `{"Tag": "name=col, type=INT32, repetitiontype=REPEATED"}`,
			samples: map[string]string{
				"scalar": `5`, "object": `{"a":1}`, "array": `[1,2]`, "null": `null`,
			},
		},
		{
			name: "group",
			tag:  `{"Tag": "name=col", "Fields": [{"Tag": "name=inner, type=INT32"}]}`,
			samples: map[string]string{
				"scalar": `5`, "object": `{"inner":1}`, "array": `[{"inner":1}]`, "null": `null`,
			},
		},
		{
			name: "repeated group",
			tag:  `{"Tag": "name=col, repetitiontype=REPEATED", "Fields": [{"Tag": "name=inner, type=INT32"}]}`,
			samples: map[string]string{
				"scalar": `5`, "object": `{"inner":1}`, "array": `[{"inner":1}]`, "null": `null`,
			},
		},
		{
			name: "LIST",
			tag:  `{"Tag": "name=col, type=LIST, convertedtype=LIST", "Fields": [{"Tag": "name=element, type=INT32"}]}`,
			samples: map[string]string{
				"scalar": `5`, "object": `{"element":1}`, "array": `[1,2]`, "null": `null`,
			},
		},
		{
			name: "MAP",
			tag:  `{"Tag": "name=col, type=MAP, convertedtype=MAP", "Fields": [{"Tag": "name=key, type=BYTE_ARRAY, convertedtype=UTF8"}, {"Tag": "name=value, type=INT32"}]}`,
			samples: map[string]string{
				"scalar": `5`, "object": `{"a":1}`, "array": `[{"key":"a"}]`, "null": `null`,
			},
		},
	}

	// The shapes each column kind accepts. Anything absent must be reported, never
	// stored as a null or spread across the column's rows. These columns are REQUIRED,
	// so only a REPEATED one takes null, as no elements.
	accepts := map[string]map[string]bool{
		"primitive":          {"scalar": true},
		"repeated primitive": {"array": true, "null": true},
		"group":              {"object": true},
		"repeated group":     {"array": true, "null": true},
		"LIST":               {"array": true},
		"MAP":                {"object": true},
	}

	for _, col := range columns {
		for _, shape := range []string{"scalar", "object", "array", "null"} {
			t.Run(col.name+"/"+shape, func(t *testing.T) {
				sch, err := schema.NewSchemaHandlerFromJSON(
					`{"Tag": "name=parquet_go_root", "Fields": [` + col.tag + `]}`,
				)
				require.NoError(t, err)

				_, err = encodeJSONRows([]any{`{"col":` + col.samples[shape] + `}`}, sch)
				if accepts[col.name][shape] {
					require.NoError(t, err)
					return
				}
				require.Error(t, err)
				require.Regexp(t, `(column col |for col:)`, err.Error())
			})
		}
	}
}

// TestEncodeJSONRepeatedTakesOneArray pins that a REPEATED field takes exactly one array of its elements.
func TestEncodeJSONRepeatedTakesOneArray(t *testing.T) {
	type inner struct {
		X int32   `parquet:"name=x, type=INT32"`
		N []int32 `parquet:"name=n, type=INT32, repetitiontype=REPEATED"`
	}
	type row struct {
		R []int32 `parquet:"name=r, type=INT32, repetitiontype=REPEATED"`
		G []inner `parquet:"name=g, repetitiontype=REPEATED"`
		V []any   `parquet:"name=v, type=VARIANT, repetitiontype=REPEATED"`
	}
	sch, err := schema.NewSchemaHandlerFromStruct(new(row))
	require.NoError(t, err)
	const bare, nested = "is REPEATED and takes a JSON array of its elements", "is REPEATED and takes one level of elements, not an array inside its array"
	for _, tc := range []struct {
		row, errMsg string
	}{
		{`{"r":42}`, "column r " + bare},
		{`{"g":{"x":7}}`, "column g " + bare},
		{`{"v":5}`, "column v " + bare},
		{`{"v":{"a":1}}`, "column v " + bare},
		{`{"g":[{"x":1}],"r":[[1]]}`, "column r " + nested},
		{`{"g":[[{"x":1}]]}`, "column g " + nested},
		{`{"g":[{"x":1,"n":[1]},{"x":2,"n":3}]}`, "column g.n " + bare},
		{`{"g":[{"x":1,"n":[1]},{"x":2,"n":[[3]]}]}`, "column g.n " + nested},
	} {
		t.Run(tc.row, func(t *testing.T) {
			_, err := encodeJSONRows([]any{tc.row}, sch)
			require.ErrorContains(t, err, tc.errMsg)
		})
	}

	// A REPEATED field inside a REPEATED group repeats at both levels, and a VARIANT element can be an array.
	tables, err := encodeJSONRows([]any{`{"r":[1],"g":[{"x":1,"n":[1,2]},{"x":2,"n":[3]}],"v":[[1],{"a":[2]}]}`}, sch)
	require.NoError(t, err)
	n := (*tables)[common.PathToStr([]string{sch.GetRootInName(), "G", "N"})]
	require.Equal(t, []any{int32(1), int32(2), int32(3)}, n.Values)
	require.Equal(t, []int32{2, 2, 2}, n.DefinitionLevels)
	require.Equal(t, []int32{0, 2, 1}, n.RepetitionLevels)
	var got []row
	require.NoError(t, Unmarshal(tables, 0, 1, &got, sch))
	require.Equal(t, []row{{
		R: []int32{1},
		G: []inner{{X: 1, N: []int32{1, 2}}, {X: 2, N: []int32{3}}},
		V: []any{[]any{int64(1)}, map[string]any{"a": []any{int64(2)}}},
	}}, got)
}

// TestEncodeJSON_ListRejectsObject pins the row a LIST used to swallow into a null list.
func TestEncodeJSON_ListRejectsObject(t *testing.T) {
	sch, err := schema.NewSchemaHandlerFromJSON(`{
		"Tag": "name=parquet_go_root",
		"Fields": [{"Tag": "name=col, type=LIST, convertedtype=LIST", "Fields": [{"Tag": "name=element, type=INT32"}]}]
	}`)
	require.NoError(t, err)

	_, err = encodeJSONRows([]any{`{"col":{"not":"a list"}}`}, sch)
	require.ErrorContains(t, err, "is a LIST and cannot take a JSON object")
}

func TestEncodeJSONSpelledOutCollections(t *testing.T) {
	root := func(field string) string { return `{"Tag":"name=parquet_go_root","Fields":[` + field + `]}` }
	keyOnly := root(`{"Tag":"name=m, convertedtype=MAP","Fields":[{"Tag":"name=entries, repetitiontype=REPEATED","Fields":[{"Tag":"name=k, type=INT32"}]}]}`)
	tests := map[string]struct {
		schema string
		row    string
		column []string
		values []any
		errMsg string
	}{
		"key_only_map":        {schema: keyOnly, row: `{"m":[3,4]}`, column: []string{"M", "Entries", "K"}, values: []any{int32(3), int32(4)}},
		"key_only_map_empty":  {schema: keyOnly, row: `{"m":[]}`, column: []string{"M", "Entries", "K"}, values: []any{nil}},
		"key_only_map_null":   {schema: keyOnly, row: `{"m":[3,null]}`, errMsg: "column m.entries.k is REQUIRED and cannot take a JSON null"},
		"key_only_map_object": {schema: keyOnly, row: `{"m":{"entries":[{"k":3}]}}`, errMsg: "column m is a MAP without a value and takes a JSON array of its keys"},
		"list_without_repeated_field": {
			schema: root(`{"Tag":"name=v, convertedtype=LIST","Fields":[{"Tag":"name=x, type=INT32"}]}`),
			row:    `{"v":[1]}`,
			errMsg: "column v is not repeated and cannot take a JSON array",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			sch, err := schema.NewSchemaHandlerFromJSON(tt.schema)
			require.NoError(t, err)
			res, err := encodeJSONRows([]any{tt.row}, sch)
			if tt.errMsg != "" {
				require.ErrorContains(t, err, tt.errMsg)
				return
			}
			require.NoError(t, err)
			table := (*res)[common.PathToStr(append([]string{"Parquet_go_root"}, tt.column...))]
			require.NotNil(t, table)
			require.Equal(t, tt.values, table.Values)
		})
	}
}

// TestEncodeJSON_ListAndMapLogicalSpelling covers LIST and MAP annotated with the logical
// type alone, which a schema assembled from SchemaElement values can carry.
func TestEncodeJSON_ListAndMapLogicalSpelling(t *testing.T) {
	tests := []struct {
		name string
		tag  string
		row  string
		set  func(*format.SchemaElement)
	}{
		{
			name: "LIST",
			tag:  `{"Tag": "name=col, type=LIST, convertedtype=LIST", "Fields": [{"Tag": "name=element, type=INT32"}]}`,
			row:  `{"col": [1, 2]}`,
			set: func(se *format.SchemaElement) {
				se.LogicalType = &format.LogicalType{LIST: format.NewListType()}
			},
		},
		{
			name: "MAP",
			tag:  `{"Tag": "name=col, type=MAP, convertedtype=MAP", "Fields": [{"Tag": "name=key, type=BYTE_ARRAY, convertedtype=UTF8"}, {"Tag": "name=value, type=INT32"}]}`,
			row:  `{"col": {"a": 1}}`,
			set: func(se *format.SchemaElement) {
				se.LogicalType = &format.LogicalType{MAP: format.NewMapType()}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sch, err := schema.NewSchemaHandlerFromJSON(
				`{"Tag": "name=parquet_go_root", "Fields": [` + tt.tag + `]}`,
			)
			require.NoError(t, err)

			// Drop the converted type so only the logical one names the structure.
			se := sch.SchemaElements[sch.MapIndex[sch.GetRootInName()+common.ParGoPathDelimiter+"Col"]]
			require.NotNil(t, se)
			se.ConvertedType = nil
			tt.set(se)

			_, err = encodeJSONRows([]any{tt.row}, sch)
			require.NoError(t, err)
		})
	}
}

func TestEncodeJSONSchemaWithoutColumns(t *testing.T) {
	sch, err := schema.NewSchemaHandlerFromJSON(`{"Tag": "name=parquet_go_root", "Fields": []}`)
	require.NoError(t, err)

	tests := map[string]struct {
		row    string
		errMsg string
	}{
		"empty-object":   {row: `{}`},
		"unknown-fields": {row: `{"x": 1}`},
		"array":          {row: `[]`, errMsg: "cannot take a JSON array"},
		"scalar":         {row: `5`, errMsg: "without a physical type"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			tables, err := encodeJSONRows([]any{tt.row}, sch)
			if tt.errMsg != "" {
				require.ErrorContains(t, err, tt.errMsg)
				return
			}
			require.NoError(t, err)
			require.Empty(t, *tables)
		})
	}
}

func TestEncodeJSONMapKeySchema(t *testing.T) {
	const mapSchema = `{"Tag":"name=root","Fields":[{"Tag":"name=entries, type=MAP","Fields":[{"Tag":"name=key, type=INT64"},{"Tag":"name=value, type=INT64"}]}]}`
	sch, err := schema.NewSchemaHandlerFromJSON(mapSchema)
	require.NoError(t, err)
	res, err := encodeJSONRows([]any{`{"entries":{"9007199254740993":1}}`}, sch)
	require.NoError(t, err)
	keyPath := common.PathToStr([]string{"Root", "Entries", "Key_value", "Key"})
	require.Equal(t, []any{int64(9007199254740993)}, (*res)[keyPath].Values)
	_, err = encodeJSONRows([]any{`{"entries":{"1":"2"}}`}, sch)
	require.ErrorContains(t, err, "takes a JSON number")
}

func TestEncodeJSONInvalidStructMapKey(t *testing.T) {
	sch, err := schema.NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[{"Tag":"name=entries, type=MAP","Fields":[{"Tag":"name=key","Fields":[{"Tag":"name=x, type=INT64"}]},{"Tag":"name=value, type=INT64"}]}]}`)
	require.NoError(t, err)
	_, err = encodeJSONRows([]any{`{"entries":{"[]":1}}`}, sch)
	require.ErrorContains(t, err, "at entries.key_value.key: decode struct MAP key")
}

func TestEncodeJSONFieldCollision(t *testing.T) {
	sch, err := schema.NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[
		{"Tag":"name=p, repetitiontype=OPTIONAL","Fields":[{"Tag":"name=aB, type=INT64"},{"Tag":"name=a-b, type=INT64, repetitiontype=OPTIONAL"}]},
		{"Tag":"name=entries, type=MAP, repetitiontype=OPTIONAL","Fields":[{"Tag":"name=key","Fields":[{"Tag":"name=x, type=INT64"}]},{"Tag":"name=value, type=INT64"}]}
	]}`)
	require.NoError(t, err)
	for _, tc := range []struct{ name, row, want string }{
		{"case", `{"p":{"aB":1,"AB":2}}`, `properties "AB" and "aB" both map to field p.aB`},
		{"punctuation and null", `{"p":{"a-b":null,"a45b":1}}`, `properties "a-b" and "a45b" both map to field p.a-b`},
		{"struct map key", `{"entries":{"{\"x\":1,\"X\":2}":3}}`, `properties "X" and "x"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := encodeJSONRows([]any{tc.row}, sch)
			require.ErrorContains(t, err, tc.want)
		})
	}
	for _, row := range []string{
		`{"p":{"aB":1,"z":2,"Z":3}}`,
		`{"p":{"AB":1}}`,
		`{"p":{"aB":1,"ab":2}}`,
	} {
		t.Run(row, func(t *testing.T) {
			tables, err := encodeJSONRows([]any{row}, sch)
			require.NoError(t, err)
			path := common.PathToStr([]string{"Root", "P", "AB"})
			require.Equal(t, []any{int64(1)}, (*tables)[path].Values)
		})
	}
}

// TestEncodeJSONNulls checks that a JSON null in a LIST or MAP is a null at the level already
// reached, and that a null row, a null REPEATED element or a missing REQUIRED field fails.
func TestEncodeJSONNulls(t *testing.T) {
	sch, err := schema.NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[
		{"Tag":"name=l, type=LIST, repetitiontype=OPTIONAL","Fields":[{"Tag":"name=element, type=INT32, repetitiontype=OPTIONAL"}]},
		{"Tag":"name=m, type=MAP, repetitiontype=OPTIONAL","Fields":[
			{"Tag":"name=key, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=REQUIRED"},
			{"Tag":"name=value, type=INT32, repetitiontype=OPTIONAL"}]}]}`)
	require.NoError(t, err)

	tables, err := encodeJSONRows([]any{`{"l":[1,null],"m":{"a":null}}`}, sch)
	require.NoError(t, err)
	want := []struct {
		values []any
		dls    []int32
	}{
		{[]any{int32(1), nil}, []int32{3, 2}},
		{[]any{"a"}, []int32{2}},
		{[]any{nil}, []int32{2}},
	}
	require.Len(t, sch.ValueColumns, len(want))
	for i, path := range sch.ValueColumns {
		require.Equal(t, want[i].values, (*tables)[path].Values, path)
		require.Equal(t, want[i].dls, (*tables)[path].DefinitionLevels, path)
	}

	_, err = encodeJSONRows([]any{`null`}, sch)
	require.ErrorContains(t, err, "cannot write a null JSON row")

	strict, err := schema.NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[
		{"Tag":"name=r, type=INT32, repetitiontype=REPEATED"},
		{"Tag":"name=g, repetitiontype=REQUIRED","Fields":[{"Tag":"name=a, type=INT32, repetitiontype=OPTIONAL"}]}]}`)
	require.NoError(t, err)
	_, err = encodeJSONRows([]any{`{"r":[1,null],"g":{}}`}, strict)
	require.ErrorContains(t, err, "column r is REPEATED and cannot take a JSON null element")
	_, err = encodeJSONRows([]any{`{"r":[1]}`}, strict)
	require.ErrorContains(t, err, "column g is REQUIRED and missing from the JSON object")

	// With several fields missing, the first in schema order is the one reported.
	pair, err := schema.NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[
		{"Tag":"name=z, type=INT32"}, {"Tag":"name=a, type=INT32"}]}`)
	require.NoError(t, err)
	for range 5 {
		_, err = encodeJSONRows([]any{`{}`}, pair)
		require.EqualError(t, err, "process JSON node: column z is REQUIRED and missing from the JSON object")
	}
}
