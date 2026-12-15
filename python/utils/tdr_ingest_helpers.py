"""Helpers shared by the scripts that ingest tables into an existing TDR dataset."""
import json
import logging
import sys
from typing import Optional, Union

from ops_utils.gcp_utils import GCPCloudFunctions
from ops_utils.tdr_utils.tdr_schema_validation_utils import TDRSchemaValidationError, parse_tdr_schema
from ops_utils.tdr_utils.tdr_table_utils import TDRSchemaSetUpResult


def load_tdr_schema_json(cloud_path: str) -> dict:
    """
    Read a TDR schema JSON file from GCS and check it is a valid TDR schema.

    Called before anything else is done, so an invalid schema fails the run before any permissions or tables are
    changed. Raises a TDRSchemaValidationError (or ValueError) saying what is wrong.
    """
    if not cloud_path.startswith("gs://"):
        raise ValueError(f"The TDR schema JSON must be a GCS path starting with 'gs://'. Got: {cloud_path}")
    logging.info(f"Reading TDR schema from {cloud_path}")
    contents = GCPCloudFunctions().read_file(cloud_path)
    try:
        schema: Union[dict, list] = json.loads(contents)
    except json.JSONDecodeError as e:
        raise ValueError(f"The TDR schema file {cloud_path} is not valid JSON: {e}")
    return parse_tdr_schema(schema)


def get_target_table_from_schema(
        schema_set_up: TDRSchemaSetUpResult, table_name: str, ignore_existing_schema_mismatch: bool
) -> dict:
    """
    Get the dataset table that data for a table should be ingested into when a schema was provided.

    Raises a TDRSchemaValidationError if the table is not in the provided schema, or if it was already in the dataset
    and does not match the provided schema (unless ignore_existing_schema_mismatch is used).
    """
    if table_name not in schema_set_up.provided_tables:
        raise TDRSchemaValidationError(
            f"Table '{table_name}' is not in the provided TDR schema. Add it to the schema, or leave it out of the "
            "tables to ingest"
        )
    differences = schema_set_up.table_differences.get(table_name)
    if differences:
        if not ignore_existing_schema_mismatch:
            raise TDRSchemaValidationError(
                f"Table '{table_name}' is already in the dataset and does not match the provided TDR schema. Update "
                "the schema (or the dataset table) so they match, or use ignore_existing_schema_mismatch to ingest "
                "into the table as it is in the dataset. Differences:\n- " + "\n- ".join(differences)
            )
        logging.warning(
            f"Table '{table_name}' does not match the provided schema. Because ignore_existing_schema_mismatch was "
            "used, the data will be checked against and ingested into the table as it is in the dataset"
        )
    return schema_set_up.dataset_tables[table_name]


def allow_extra_columns_for_table(
        schema_set_up: Optional[TDRSchemaSetUpResult], table_name: str, ignore_existing_schema_mismatch: bool
) -> bool:
    """
    Whether data for a table may have columns its TDR table does not (TDR then drops them on ingest).

    Only when ignore_existing_schema_mismatch is used and the table does not match: with an inferred schema that the
    existing table does not match, or with a provided schema the existing table does not match.
    """
    if not ignore_existing_schema_mismatch:
        return False
    if schema_set_up is None:
        return True
    return table_name in schema_set_up.table_differences


class TableIngestFailures:
    """Collect the tables that failed so the rest can still be ingested, then fail the run at the end."""

    def __init__(self) -> None:
        self.failures: dict[str, str] = {}

    def add(self, table_name: str, error: Exception) -> None:
        """Record that a table failed, and log why."""
        if isinstance(error, ValueError):
            # A problem with the data or schema (TDRSchemaValidationError is a ValueError): the message says it all
            message = str(error)
            logging.error(f"Table '{table_name}' failed and was skipped. Moving on to the next table.\n{message}")
        else:
            message = f"{type(error).__name__}: {error}"
            logging.exception(f"Table '{table_name}' failed and was skipped. Moving on to the next table")
        self.failures[table_name] = message

    def exit_if_any(self, total_tables: int) -> None:
        """If any table failed, log a summary of every failure and exit with an error so the workflow fails."""
        if not self.failures:
            logging.info(f"All {total_tables} table(s) were ingested")
            return
        lines = [
            f"{len(self.failures)} of {total_tables} table(s) failed and were skipped. The other table(s) were "
            "ingested. Tables that fail their checks have nothing ingested; a table that failed during the TDR "
            "ingest itself may have had some batches ingested before the error.",
        ]
        for table_name, message in self.failures.items():
            lines.append(f"\n=== Table '{table_name}' ===\n{message}")
        logging.error("\n".join(lines))
        sys.exit(1)
