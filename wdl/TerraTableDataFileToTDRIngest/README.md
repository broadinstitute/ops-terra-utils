# WDL Input Overview
This workflow ingests one or more tabular files (`.tsv` or `.csv`) stored in GCS into tables in an existing TDR dataset. It is the file-based counterpart to `TerraWorkspaceTableToTDRIngest`: use it when the data is too large (or otherwise impractical) to load into a Terra workspace data table first. It performs the same steps as that workflow (validating headers, creating/updating the TDR table schema, optionally truncating or filtering existing rows, and batch ingesting rows and referenced files), but starts from the file instead of a workspace table.

The dataset must already exist. The target table does not need to exist; it will be created (or checked against the existing schema) based on the file contents.

## Ingesting multiple files
`input_files`, `target_table_names` and (optionally) `primary_keys` are matched up **by position**: the second file is ingested into the second table name using the second primary key, and so on. Each file is then processed one at a time, going through the full process of validating, creating/updating the table schema, and ingesting. All other inputs (`update_strategy`, `bulk_mode`, `batch_size`, `records_to_ingest`, etc.) apply to every table.
* There must be exactly one entry in `target_table_names` per input file, and the table names must be unique (the workflow fails if the same table name is listed more than once).
* `primary_keys` can be left out entirely. If provided it must have one entry per file; use an empty string `""` for any file that should use its first column (e.g. `["id", "", "sample_id"]`).
* The list lengths, file paths/extensions and table names (including uniqueness) are all checked before anything is downloaded or ingested. The contents of each file (headers, primary key values) are validated when that file's turn comes. If a file fails, it is skipped and the remaining files are still ingested (see [When a table fails](#when-a-table-fails)).
* `records_to_ingest` is applied to every table, so it is mostly useful when ingesting a single table or when the primary key values are shared across files.
* Values must not contain commas, since the lists are passed to the script as comma-separated strings.
* To load a single table, pass single-element arrays (e.g. `["gs://bucket/table.tsv"]`).

Example inputs for loading three tables, where the second table uses its first column as the primary key:
```json
{
    "TerraTableDataFileToTDRIngest.input_files": ["gs://bucket/a.tsv", "gs://bucket/b.tsv", "gs://bucket/c.csv"],
    "TerraTableDataFileToTDRIngest.target_table_names": ["table_a", "table_b", "table_c"],
    "TerraTableDataFileToTDRIngest.primary_keys": ["a_id", "", "c_id"]
}
```

## File requirements
* The first row must be a header row. Headers must follow TDR rules (start with a letter, contain only letters, numbers and underscores, max 63 characters).
* The delimiter is inferred from the file extension: `.csv` is comma-delimited and `.tsv` is tab-delimited. Any other extension causes the workflow to fail.
* The primary key is the first column unless a primary key is provided for the file in `primary_keys`. Primary key values must be non-empty and unique.
* All values are read as text and converted to types for schema inference: empty values become null, whole numbers become integers, decimals become floats, `true`/`false` become booleans, everything else is a string. Values with leading zeros (e.g. `007`) stay strings. Columns with mixed types are an error unless `force_disparate_rows_to_string` is true (the default).
* Values starting with `gs://` are treated as file references and the files will be ingested into TDR.
* The TDR dataset's ingest service account must have read access to the bucket(s) holding any referenced files. The account running the workflow must have read access to the input files.

## Using your own TDR schema
By default the TDR table schema is inferred from the data. To use your own schema instead (for example to follow the OMOP standard), set `tdr_schema_json` to the GCS path of a TDR schema JSON file. The file can be any of:
* a TDR schema object, `{"tables": [...], "relationships": [...]}` (the `schema` section of a TDR dataset create request)
* an object holding one under `schema`, such as a full dataset create request
* a list of tables, which is what the `GenerateTdrSchemaJson` workflow writes, so you can generate a schema, edit it and use it here

When `tdr_schema_json` is set:
* Every table in the schema that is not already in the dataset is created, whether or not there is data for it in this run, and then every relationship in the schema that is not already in the dataset is added. The whole schema is checked first (including that every key is one TDR uses, so a typo such as `primary_key` is caught): if it is invalid the workflow fails before anything is changed. Tables are created first and relationships second, as two TDR schema updates, so if TDR itself rejects a relationship that passed these checks, the tables it already created stay.
* Tables already in the dataset are never changed. If a table being ingested is already in the dataset and differs from the schema, that table is skipped and the differences are listed, unless `ignore_existing_schema_mismatch` is true, in which case its data is checked against (and ingested into) the table as it is in the dataset, and columns the table does not have are left out. A table's primary key is only compared if the schema gives one.
* Each table's data is checked against its table before anything is ingested into it. Values are converted to the column's type only where that does not change them: for example `"3"` or `3.0` fit an int64 column but `3.5` does not, `"true"`/`"no"`/`1` fit a boolean column, and `"2024-01-31"` fits a date column. Dates, datetimes and times must be ISO 8601 (e.g. `2024-01-31T13:45:00`). For an array column a list is kept, a JSON array such as `["a", "b"]` is read as a list, and a single value becomes a one-item list.
* A table fails its check if it is not in the schema, if its data has a column the table does not have, if a required or primary key column is empty, or if any value cannot be converted. Every problem is listed, with how many rows have it and a few examples.
* Each table's primary key comes from the schema, and its values must be non-empty and unique. If you also give one in `primary_keys` for that file it must be the same; leave the entry empty (`""`) to use the schema's. If the table has no primary key in the schema and none is given, no column is checked for unique values (the first column is only used to pick `records_to_ingest` and for `filter_existing_ids`). Primary keys of more than one column are not supported.
* Values are converted straight from the text in the file rather than from the type guessed for schema inference, so `007` and `1.50` stay exactly as written in a string column.
* `all_fields_non_required` and `force_disparate_rows_to_string` are not used.
* `gs://` values are only ingested as files in `fileref` (and `dirref`) columns. In any other column they stay text.

## When a table fails
A table that fails (its data does not match its TDR table, or anything else goes wrong with it) is skipped and the other tables are still ingested. Once every table has been tried, the workflow fails, and the end of the log lists every table that failed and why. A table that fails its checks has nothing ingested into it; a table that fails during the TDR ingest itself may have had some batches ingested before the error.

## Inputs Table:
| Input Name                          | Description                                                                                                                                                                                                                                         | Type          | Required | Default                     |
|-------------------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|---------------|----------|-----------------------------|
| **input_files**                     | GCS paths (`gs://...`) of the tsv or csv files to ingest.                                                                                                                                                                                           | Array[String] | Yes      | N/A                         |
| **dataset_id**                      | The ID of the TDR dataset to ingest to.                                                                                                                                                                                                             | String        | Yes      | N/A                         |
| **target_table_names**              | Names of the tables in the TDR dataset to ingest into. Matched to `input_files` by position, so must have the same number of entries.                                                                                                               | Array[String] | Yes      | N/A                         |
| **primary_keys**                    | Columns to use as the TDR primary keys. Matched to `input_files` by position; if provided must have one entry per file (use `""` to default that file).                                                                                             | Array[String] | No       | First column in each file   |
| **bulk_mode**                       | Enables bulk mode for faster ingestion of a large number of files.                                                                                                                                                                                  | Boolean       | Yes      | N/A                         |
| **check_existing_ingested_files**   | If used will download all files for the dataset and replace file paths with existing UUIDs. Drastically improves ingest speed if files already existed. Only works if tdr 'path' ingested previously is original gs path with 'gs://' stripped out. | Boolean       | Yes      | N/A                         |
| **filter_existing_ids**             | If used will check table before ingesting to see if unique id already exists and skip ingesting that row if it does.                                                                                                                                | Boolean       | Yes      | N/A                         |
| **all_fields_non_required**         | If true, all fields in the table will be set to non-required besides the primary key.                                                                                                                                                               | Boolean       | Yes      | N/A                         |
| **update_strategy**                 | Specifies how to handle updates during ingestion. Options are `REPLACE`, `APPEND`, or `UPDATE`.                                                                                                                                                     | String        | No       | `REPLACE`                   |
| **records_to_ingest**               | Optional primary key values to ingest if not all rows are desired. Provide all IDs separated by commas with no spaces.                                                                                                                              | String        | No       | N/A                         |
| **max_retries**                     | The maximum number of retries for a failed request.                                                                                                                                                                                                 | Int           | No       | 5                           |
| **max_backoff_time**                | The maximum backoff time, in seconds, for a failed request.                                                                                                                                                                                         | Int           | No       | 300                         |
| **batch_size**                      | Number of rows to ingest at a time.                                                                                                                                                                                                                 | Int           | No       | 500                         |
| **force_disparate_rows_to_string**  | If rows of a column are of different data types, setting this to true will force them all to be strings in the resulting TDR table schema.                                                                                                          | Boolean       | No       | true                        |
| **trunc_and_reload**                | If true, will soft-delete all rows in the target TDR table before ingesting (NOTE this deletes ALL records in the table).                                                                                                                           | Boolean       | Yes      | N/A                         |
| **ignore_existing_schema_mismatch** | If true, will ignore schema mismatch between the file and an existing TDR table and ingest into the table as it is, converting the data to the table's types (a file whose data cannot be converted is skipped). | Boolean       | No       | false                       |
| **tdr_schema_json**                 | Optional GCS path (`gs://...`) to a TDR schema JSON to use instead of inferring the schema. See [Using your own TDR schema](#using-your-own-tdr-schema).                                                                                           | String        | No       | N/A (schema is inferred)    |
| **docker**                          | Optional override of the docker image.                                                                                                                                                                                                              | String        | No       | ops_terra_utils_slim:latest |

## Outputs Table:
This workflow does not generate any outputs directly. Logs in the stderr file track ingest progress, errors and retries.
