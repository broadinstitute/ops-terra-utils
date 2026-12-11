import csv
import logging
import statistics

from ops_utils.request_util import RunRequest
from ops_utils.token_util import Token
from ops_utils.scp_utils import SCP


logging.basicConfig(
    format="%(levelname)s: %(asctime)s : %(message)s", level=logging.INFO
)

HUMAN_TAXON = "species:NCBITaxon_9606"
H5ad_FILES = "AnnData"


class Studies:
    def __init__(self, scp_util: SCP):
        self.scp_util = scp_util

    def get_all_human_public_studies(self) -> list[dict]:
        public_studies = []
        logging.info("Retrieving all human public studies from SCP")
        # TODO: Should this filter on type "study" or "gene"?
        human_studies = self.scp_util.search_studies(type="study", facets=HUMAN_TAXON, return_all_pages=True).json()
        for study in human_studies["studies"]:
            if study["public"]:
                public_studies.append(study)
        return public_studies

    def get_study_files(self) -> list[dict]:
        logging.info("Retrieving study file information from SCP for each human study")
        human_studies = self.get_all_human_public_studies()
        h5ad_files = []
        for study in human_studies:
            study_info = self.scp_util.get_study_information(study=study["accession"]).json()
            study_files = study_info.get("study_files")

            if study_files and isinstance(study_files, list):
                # TODO: Do we want to collect ALL files in a study that has an existing H5ad file? Or ONLY the H5ad file from that study?
                for file_dict in study_files:
                    # Check if the file is either listed as type H5ad OR has a name ending with .h5ad
                    if file_dict["file_type"] == H5ad_FILES or file_dict["name"].endswith(".h5ad"):
                        h5ad_files.append(
                            {
                                "study_id": study["accession"],
                                "files": file_dict
                            }
                        )
        return h5ad_files

    @staticmethod
    def write_summary_tsv(output_metadata: list[dict]) -> None:
        output_file_location = "file_output_summary.tsv"
        logging.info(f"Writing summary TSV file: {output_file_location}")
        metadata_to_write = [
            {
                "study_id": file_dict["study_id"],
                "file_name": file_dict["files"]["name"],
                "file_size": file_dict["files"]["upload_file_size"],
                "file_type": file_dict["files"]["file_type"],
            }
            for file_dict in output_metadata
        ]

        with open(output_file_location, "w") as output_file:
            writer = csv.DictWriter(output_file, delimiter="\t", fieldnames=[
                                    "study_id", "file_name", "file_size", "file_type"])
            writer.writeheader()
            writer.writerows(metadata_to_write)

    @staticmethod
    def format_size(num_bytes: float) -> str:
        """Human-readable size (decimal units, matching GB/TB as typically reported)."""
        for unit in ["B", "KB", "MB", "GB", "TB"]:
            if abs(num_bytes) < 1000 or unit == "TB":
                return f"{num_bytes:,.2f} {unit}"
            num_bytes /= 1000
        return f"{num_bytes:,.2f} TB"

    def log_size_summary(self) -> None:
        """Log total, mean/median, min/max, percentiles and a size-bucket distribution."""
        sizes = [file_dict["files"]["upload_file_size"] for file_dict in metadata]

        if not sizes:
            logging.warning("No h5ad files found, nothing to summarize")
            return

        total = sum(sizes)
        logging.info("-------------File Size Summary-------------")
        logging.info(f"TOTAL NUMBER OF FILES: {len(sizes)}")
        logging.info(f"TOTAL SIZE: {self.format_size(total)} ({total:,} bytes)")
        logging.info(f"MEAN FILE SIZE: {self.format_size(statistics.mean(sizes))}")
        logging.info(f"MEDIAN FILE SIZE: {self.format_size(statistics.median(sizes))}")
        logging.info(f"MIN FILE SIZE: {self.format_size(min(sizes))}")
        logging.info(f"MAX FILE SIZE: {self.format_size(max(sizes))}")

        # (label, upper bound exclusive) in bytes
        buckets = [
            ("< 100 MB", 100 * 1000**2),
            ("100 MB - 1 GB", 1000**3),
            ("1 GB - 5 GB", 5 * 1000**3),
            ("5 GB - 10 GB", 10 * 1000**3),
            ("10 GB - 50 GB", 50 * 1000**3),
            ("> 50 GB", float("inf")),
        ]
        counts = {label: 0 for label, _ in buckets}
        bucket_bytes = {label: 0 for label, _ in buckets}
        for size in sizes:
            for label, upper in buckets:
                if size < upper:
                    counts[label] += 1
                    bucket_bytes[label] += size
                    break

        logging.info("FILE SIZE DISTRIBUTION:")
        for label, _ in buckets:
            logging.info(
                f"  {label:<15} {counts[label]:>5} files "
                f"({counts[label] / len(sizes):.1%}), {self.format_size(bucket_bytes[label])}"
            )


if __name__ == '__main__':
    token = Token()
    request_util = RunRequest(token=token, max_retries=2, max_backoff_time=1)
    scp_util = SCP(request_util=request_util)

    # Instantiate the Studies class with the SCP utility
    study_obj = Studies(scp_util=scp_util)

    # Gather the study file metadata for all human public studies
    metadata = study_obj.get_study_files()
    # Write the metadata to a summary TSV file
    study_obj.write_summary_tsv(output_metadata=metadata)
    # Log a summary of the file sizes
    study_obj.log_size_summary()
