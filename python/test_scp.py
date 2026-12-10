import json
from pathlib import Path

from humanfriendly import format_size
from ops_utils.request_util import RunRequest
from ops_utils.token_util import Token
from ops_utils.scp_utils import SCP
import logging

logging.basicConfig(
    format="%(levelname)s: %(asctime)s : %(message)s", level=logging.INFO
)

HUMAN_TAXON = "species:NCBITaxon_9606"
H5ad_FILES = "AnnData"
STUDIES_TO_DOWNOAD = [
    "SCP1265",
    "SCP1346",
    "SCP1849",
    "SCP1909",
    "SCP1963",
    "SCP2151",
    "SCP3227"
]

def get_all_studies(scp_util: SCP):
    studies = scp.search_studies(type='gene', facets=HUMAN_TAXON, return_all_pages=True).json()

    good_studies = 0
    for study in studies['matching_accessions']:
        study_info = scp.get_study_information(study).json()
        h5ad_files = []
        if isinstance(study_info['study_files'], list):
            for file_dict in study_info['study_files']:
                if file_dict['file_type'] == H5ad_FILES:
                    h5ad_files.append(file_dict)
            if h5ad_files:
                good_studies += 1
                logging.info(f"Found good candidate! Study ID: {study}. Files below")
                for file_dict in h5ad_files:
                    logging.info(f"{file_dict['name']} ({format_size(file_dict['upload_file_size'])})")
    logging.info(f"Good studies: {good_studies}")

def get_study_files(scp_util: SCP, study_id: str):
    study_info = scp_util.get_study_information(study_id).json()
    h5ad_files = []
    if isinstance(study_info['study_files'], list):
        for file_dict in study_info['study_files']:
            if file_dict['file_type'] == H5ad_FILES:
                logging.info(f"{file_dict['name']} ({format_size(file_dict['upload_file_size'])})")
                h5ad_files.append(file_dict)
    return h5ad_files

if __name__ == '__main__':
    token = Token()
    request_util = RunRequest(token=token, max_retries=2, max_backoff_time=1)
    scp = SCP(request_util=request_util)

    for study_id in STUDIES_TO_DOWNOAD:
        study_dir = Path(study_id)
        study_dir.mkdir(parents=True, exist_ok=True)

        files_to_dl = get_study_files(scp_util=scp, study_id=study_id)
        for file_dict in files_to_dl:
            destination = study_dir / file_dict['name']
            destination.parent.mkdir(parents=True, exist_ok=True)
            downloaded_file = scp.download_file(file_name=file_dict['name'], study=study_id, destination=str(destination))
            logging.info(f"Downloaded file: {downloaded_file} for study ID: {study_id}")






                #downloaded_file = scp.download_file(file_name=file_dict['name'], study=study, destination=file_dict['name'])
                #logging.info(f"Downloaded file: {downloaded_file}")



        # study_info = scp.get_study_information(study=study['accession']).json()
        # print(f"Study: {study['name']}, Info: {json.dumps(study_info, indent=2)}")
        # exit()