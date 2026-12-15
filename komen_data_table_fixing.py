import csv
import logging
import os

from ops_utils.request_util import RunRequest
from ops_utils.token_util import Token
from ops_utils.terra_util import TerraWorkspace
from ops_utils.csv_util import Csv

logging.basicConfig(
    format="%(levelname)s: %(asctime)s : %(message)s", level=logging.INFO
)


WORKSPACE_NAME = "NS_Test_Komen_Data_Table_Updates"
BILLING_PROJECT = "ops-integration-billing"
TABLES_TO_UPDATE = [
    "sample_pass",
    "sample_pass_no_duplicates",
    "sample_updated",
    "sample_updated_202603",
    "sample_updated_202607",
    "sample_updated_202612",
    "sample_updated_pass_202603",
    "sample_updated_pass_202607",
    "sample_updated_pass_202612",
    "sample_updated_pass_no_duplicates_202603",
    "sample_updated_pass_no_duplicates_202607",
    "sample_updated_pass_no_duplicates_202612"
]

# Where the per-table TSVs are written before upload
OUTPUT_DIR = "/Users/sahakian/Documents/komen_updated_tsvs"
# If True, write the TSVs but do not upload them to Terra
DRY_RUN = False


def get_onyx_mapping_info():
    csv_location = "/Users/sahakian/Documents/onyx_id_mapping.csv"
    with open(csv_location) as csv_file:
        csv_reader = csv.DictReader(csv_file, delimiter=",")
        return list(csv_reader)

if __name__ == '__main__':
    token = Token()
    request_util = RunRequest(token=token)
    terra = TerraWorkspace(
        request_util=request_util,
        workspace_name=WORKSPACE_NAME,
        billing_project=BILLING_PROJECT
    )
    onyx_mapping_info = get_onyx_mapping_info()
    onyx_lookup = {r["Sample ID"].strip(): r["Participant ID"] for r in onyx_mapping_info}

    samples_not_found_in_onyx = []

    for table in TABLES_TO_UPDATE:
        table_metrics = terra.get_gcp_workspace_metrics(
            entity_type=table,
            remove_dicts=True,
        )

        # id column must be first and named entity:<table>_id so Terra updates
        # the existing rows rather than creating new ones
        id_column = f"entity:{table}_id"
        updated_table_metrics = []
        # Update the collaborator_participant_id for each sample in the table
        for row in table_metrics:
            attributes = row["attributes"]
            sample_id = attributes["collaborator_sample_id"].removeprefix("K")
            hashed_participant_id = onyx_lookup.get(sample_id)
            if hashed_participant_id is None:
                samples_not_found_in_onyx.append(sample_id)
                print("Sample ID:", sample_id, "not found in Onyx mapping.")
            else:
                # Only upload the changed column; other columns are left as is
                updated_table_metrics.append({
                    id_column: row["name"],
                    "collaborator_participant_id": hashed_participant_id,
                })

        if not updated_table_metrics:
            logging.info(f"No rows to update for {table}, skipping")
            continue

        os.makedirs(OUTPUT_DIR, exist_ok=True)
        tsv_path = os.path.join(OUTPUT_DIR, f"{table}_updated.tsv")
        Csv(file_path=tsv_path).create_tsv_from_list_of_dicts(
            list_of_dicts=updated_table_metrics,
            header_list=[id_column, "collaborator_participant_id"],
        )
        logging.info(f"Wrote {len(updated_table_metrics)} rows for {table} to {tsv_path}")

        if DRY_RUN:
            logging.info(f"DRY_RUN is on, not uploading {tsv_path}")
        else:
            terra.upload_metadata_to_workspace_table(tsv_path)
            logging.info(f"Uploaded {tsv_path} to {WORKSPACE_NAME}")

    print("Found", len(samples_not_found_in_onyx), "samples not found in Onyx mapping.")
