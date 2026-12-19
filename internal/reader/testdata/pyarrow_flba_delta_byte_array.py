# Writes the files embedded in read_test.go as pyarrowFLBADeltaByteArrayV1 and V2, with pyarrow 26.0.1.
import decimal
import uuid

import pyarrow as pa
import pyarrow.parquet as pq

ids = [uuid.UUID(int=0x0123456789abcdef0000000000000000 + i).bytes for i in range(5)]
t = pa.table({
    "u": pa.array(ids, pa.uuid()),
    "f": pa.array([b"abcd", b"abce", None, b"xbcd", b"xbcd"], pa.binary(4)),
    "d": pa.array([decimal.Decimal(x) for x in ["1.23", "-4.56", "1.24", "999.99", "0.00"]], pa.decimal128(10, 2)),
})
for page_version in ["1.0", "2.0"]:
    pq.write_table(t, f"flba-delta-byte-array-v{page_version[0]}.parquet", use_dictionary=False, compression="NONE",
                   data_page_version=page_version, store_schema=False,
                   column_encoding={c: "DELTA_BYTE_ARRAY" for c in t.column_names})
