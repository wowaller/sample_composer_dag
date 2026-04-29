from pyarrow import parquet
from tabulate import tabulate

# Open the Parquet file
parquet_file = 'part-r-00000.parquet'
metadata = parquet.ParquetFile(parquet_file).metadata

print(metadata)
# Prepare data for tabular display
table_data = []
headers = [
    "Column Index", "Name", "Physical Type", "Logical Type", "Num Values",
    "Null Count", "Min", "Max", "Compression", "Encodings", "File Offset",
    "Total Compressed Size", "Total Uncompressed Size"
]

for column_index in range(metadata.num_columns):
    column_meta = metadata.row_group(0).column(column_index)
    name = metadata.schema.column(column_index).name
    physical_type = column_meta.physical_type
    logical_type = column_meta.statistics.logical_type if column_meta.statistics else "N/A"
    num_values = column_meta.statistics.num_values if column_meta.statistics else "N/A"
    null_count = column_meta.statistics.null_count if column_meta.statistics else "N/A"
    min_val = column_meta.statistics.min if column_meta.statistics else "N/A"
    max_val = column_meta.statistics.max if column_meta.statistics else "N/A"
    compression = column_meta.compression
    encodings = ", ".join(column_meta.encodings)
    file_offset = column_meta.dictionary_page_offset
    total_compressed_size = column_meta.total_compressed_size
    total_uncompressed_size = column_meta.total_uncompressed_size

    table_data.append([
        column_index, name, physical_type, logical_type, num_values, null_count,
        min_val, max_val, compression, encodings, file_offset,
        total_compressed_size, total_uncompressed_size
    ])

table_html = tabulate(table_data, headers=headers, tablefmt="html")
print(table_html)