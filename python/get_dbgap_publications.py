"""
To run locally do python3 python/get_dbgap_publications.py --phs_ids phs002591 phs004621, or pass a file with one
PHS accession per line using --phs_id_file instead (one of the two is required).
You may need to install the required packages with pip install -r requirements.txt.

For each dbGaP PHS accession provided (with or without a version, e.g. phs002591 or phs002591.v2.p1), this looks
up the latest study version if needed, downloads its GapExchange XML from the dbGaP FTP site, and extracts any
PubMed IDs linked to the study. It also looks up the matching DUOS study for that PHS ID (skipping and logging a
warning if none is found, or if more than one DUOS study shares the PHS ID) and checks which of the study's
PubMed IDs are already registered as publications on that DUOS study. For each publication that is not, metadata
(title, journal, year, DOI, authors, MeSH tags) is pulled from NCBI E-utilities and citation metrics (citation count,
citations per year, relative citation ratio) from the NIH iCite API.

This script only reads from DUOS and never changes anything in it. The publications that are not yet in DUOS are
printed per PHS ID and written to a TSV file. Every PHS ID appears in the TSV: PHS IDs with nothing to add (no
publications in dbGaP, no or multiple matching DUOS studies, or all publications already in DUOS) or that failed get
a single row explaining why in the `status` column. Use add_publications_to_duos.py to add publications from that
TSV to DUOS.

Use --continue_on_error to log and record a failure for one PHS accession (e.g. a 404 from dbGaP) and keep going.
"""
import logging
from argparse import ArgumentParser, Namespace
from typing import Any, Optional

from ops_utils.csv_util import Csv
from ops_utils.duos_utils.duos_util import DUOS
from ops_utils.request_util import RunRequest
from ops_utils.token_util import Token

from utils.dbgap_utils import NOT_IN_DUOS_STATUS, DbGaPStudy, get_citation_metrics, get_pubmed_metadata_batch

logging.basicConfig(
    format="%(levelname)s: %(asctime)s : %(message)s", level=logging.INFO
)


# Columns written to the output TSV. There is one row per publication not yet in DUOS, or a single row for a PHS ID
# with nothing to add or that failed. `status` says which of those it is.
TSV_COLUMNS = [
    "phsId", "status", "duosStudyId", "duosStudyName", "pubmedId", "title", "journal", "publishedDate",
    "citationCount", "citationsPerYear", "relativeCitationRatio", "doi", "url", "authors", "tags",
]


class DbGaPPublicationsFinder:
    """Find the publications linked to a dbGaP study that are missing from the matching DUOS study."""

    def __init__(self, duos: DUOS, skip_pubmed_metadata: bool):
        self.duos = duos
        self.skip_pubmed_metadata = skip_pubmed_metadata

    def get_publications(self, phs_id: str) -> tuple[list[dict], Optional[str]]:
        """
        Look up the publications dbGaP links to a study, and which of them are already in the matching DUOS study.

        **Returns:**
        - tuple[list[dict], Optional[str]]: The publications, one entry per PMID with PubMed metadata unless
            `skip_pubmed_metadata` is set, and a reason the study was skipped. The list is empty and the reason is
            set if dbGaP has no publications for the study, or if there is not exactly one matching DUOS study.
            The reason is None otherwise.
        """
        logging.info(f"Looking up dbGaP publications for {phs_id}")
        full_accession, pmids = DbGaPStudy(phs_id).get_publication_pmids()
        logging.info(f"Found {len(pmids)} publication(s) for {full_accession} in dbGaP")

        if not pmids:
            logging.info(f"No publications found for {full_accession}")
            return [], f"No publications linked to {full_accession} in dbGaP"

        duos_studies = self.duos.find_studies_by_phs_id(phs_id)
        if not duos_studies:
            logging.warning(f"No DUOS study found for PHS ID {phs_id}, skipping")
            return [], f"No DUOS study found for {phs_id}"
        if len(duos_studies) > 1:
            matched_ids = ", ".join(str(study.get("studyId")) for study in duos_studies)
            logging.error(
                f"Found multiple DUOS studies for PHS ID {phs_id} (study IDs: {matched_ids}), skipping"
            )
            return [], f"Multiple DUOS studies found for {phs_id} (study IDs: {matched_ids})"
        duos_study = duos_studies[0]

        duos_publications = self.duos.get_study_publications(duos_study["studyId"])
        duos_pmids = {str(pub["pubmedId"]).strip() for pub in duos_publications if pub.get("pubmedId")}
        logging.info(f"DUOS study {duos_study.get('studyId')} already has {len(duos_pmids)} publication(s) with a PMID")

        # Metadata is only needed for publications that are not in DUOS yet. Fetch it for all of them in one go
        # to stay under NCBI's rate limit
        pmids_not_in_duos = [pmid for pmid in pmids if str(pmid) not in duos_pmids]
        pubmed_metadata = {}
        if pmids_not_in_duos and not self.skip_pubmed_metadata:
            pubmed_metadata = get_pubmed_metadata_batch(pmids_not_in_duos)

        publications = []
        for pmid in pmids:
            publication = {
                "phsId": full_accession,
                "duosStudyId": duos_study.get("studyId"),
                "duosStudyName": duos_study.get("studyName"),
                "pubmedId": pmid,
                "alreadyInDuos": str(pmid) in duos_pmids,
            }
            publication.update(pubmed_metadata.get(pmid, {}))
            publications.append(publication)
        return publications, None


def _tsv_value(value: Any) -> str:
    """Flatten a publication field to a single TSV-safe string."""
    if value is None:
        return ""
    if isinstance(value, list):
        value = "; ".join(item["name"] if isinstance(item, dict) else str(item) for item in value)
    return " ".join(str(value).split())


def write_missing_publications_tsv(publications: list[dict], output_tsv: str) -> None:
    """Write the rows (publications not yet in DUOS, or a status row for a PHS ID with none) to a TSV."""
    rows = [
        {column: _tsv_value(publication.get(column)) for column in TSV_COLUMNS}
        for publication in publications
    ]
    Csv(file_path=output_tsv).create_tsv_from_list_of_dicts(list_of_dicts=rows, header_list=TSV_COLUMNS)


def get_phs_ids(args: Namespace) -> list[str]:
    """Get the PHS IDs from `--phs_ids` or `--phs_id_file`, with duplicates removed and order kept."""
    if args.phs_id_file:
        with open(args.phs_id_file) as f:
            phs_ids = [line.strip() for line in f if line.strip()]
        if not phs_ids:
            raise ValueError(f"No PHS IDs found in {args.phs_id_file}")
    else:
        phs_ids = args.phs_ids
    return list(dict.fromkeys(phs_ids))


def get_args() -> Namespace:
    parser = ArgumentParser(
        description="Find publications linked to dbGaP studies that are not yet in DUOS, with their PubMed "
                    "metadata and citation metrics. Reads from DUOS only and never changes it"
    )
    phs_group = parser.add_mutually_exclusive_group(required=True)
    phs_group.add_argument(
        "--phs_ids", "-p", nargs="+",
        help="One or more dbGaP PHS accessions separated by spaces, with or without version "
             "(e.g. phs002591 phs004621.v1.p1). Provide this or --phs_id_file, not both"
    )
    phs_group.add_argument(
        "--phs_id_file", "-f",
        help="Path to a file with one dbGaP PHS accession per line, with or without version. Blank lines are "
             "ignored. Provide this or --phs_ids, not both"
    )
    parser.add_argument(
        "--output_tsv", "-o", default="dbgap_publications.tsv",
        help="Path to write a TSV with one row per publication found in dbGaP that is not yet in DUOS, and one row "
             "per PHS accession with nothing to add or that failed, with the reason in the `status` column. "
             "Defaults to dbgap_publications.tsv"
    )
    parser.add_argument(
        "--env", "-e", choices=["prod", "dev"], default="prod",
        help="DUOS environment to look studies and publications up in. Defaults to prod"
    )
    parser.add_argument(
        "--skip_pubmed_metadata", action="store_true",
        help="If set, don't fetch title, journal, authors etc. from PubMed. Only the PMIDs and citation metrics "
             "are reported. add_publications_to_duos.py fetches the PubMed metadata itself, so this does not "
             "affect adding publications to DUOS"
    )
    parser.add_argument(
        "--continue_on_error", action="store_true",
        help="If set, a failure for one PHS accession (e.g. the study is not found in dbGaP) is logged as a warning "
             "and the script moves on to the next accession instead of stopping. The failure is recorded in the "
             "`status` column of the output TSV"
    )
    return parser.parse_args()


if __name__ == '__main__':
    args = get_args()
    phs_ids = get_phs_ids(args)

    token = Token()
    request_util = RunRequest(token=token)
    duos = DUOS(request_util=request_util, env=args.env)
    finder = DbGaPPublicationsFinder(duos=duos, skip_pubmed_metadata=args.skip_pubmed_metadata)

    results = []
    # The TSV rows for each PHS ID: one per publication not yet in DUOS, or a single row saying why there is none
    rows_by_phs: dict[str, list[dict]] = {}
    print("=" * 80)
    for phs_id in phs_ids:
        try:
            publications, skip_reason = finder.get_publications(phs_id)
        except Exception as e:
            if not args.continue_on_error:
                raise
            status = f"Failed to look up publications: {type(e).__name__}: {e}"
            logging.warning(f"{phs_id}: {status}")
            rows_by_phs[phs_id] = [{"phsId": phs_id, "status": status}]
            print("=" * 80)
            continue
        results.extend(publications)
        missing = [pub for pub in publications if not pub["alreadyInDuos"]]
        if not missing:
            status = skip_reason or f"All {len(publications)} publication(s) in dbGaP are already in DUOS"
            logging.info(f"{phs_id}: no publications to add to DUOS. {status}")
            rows_by_phs[phs_id] = [{"phsId": phs_id, "status": status}]
        else:
            for pub in missing:
                pub["status"] = NOT_IN_DUOS_STATUS
            rows_by_phs[phs_id] = missing
        print("=" * 80)

    logging.info(f"Found {len(results)} publication(s) across {len(phs_ids)} PHS accession(s)")

    tsv_rows = [row for rows in rows_by_phs.values() for row in rows]
    pmids = [row["pubmedId"] for row in tsv_rows if row.get("pubmedId")]
    try:
        citation_metrics = get_citation_metrics(pmids)
        logging.info(f"Got citation metrics for {len(citation_metrics)} of {len(set(pmids))} publication(s)")
    except Exception as e:
        # Don't lose the rest of the results because the citation lookup failed
        logging.warning(f"Could not get citation metrics, leaving them blank: {type(e).__name__}: {e}")
        citation_metrics = {}
    for row in tsv_rows:
        if row.get("pubmedId") in citation_metrics:
            row.update(citation_metrics[row["pubmedId"]])
    write_missing_publications_tsv(tsv_rows, args.output_tsv)

    print("Publications found in dbGaP that are not yet in DUOS:")
    for phs_id, rows in rows_by_phs.items():
        if not rows[0].get("pubmedId"):
            outcome = "FAILED" if rows[0]["status"].startswith("Failed") else "nothing to add"
            print(f"\n{phs_id}: {outcome}. {rows[0]['status']}")
            continue
        print(f"\n{phs_id}: {len(rows)} not in DUOS")
        for pub in rows:
            citations = f" [{pub['citationCount']} citations]" if pub.get("citationCount") is not None else ""
            print(
                f"  PMID {pub['pubmedId']}: {pub.get('title') or '(no title; PubMed metadata skipped)'}{citations}"
            )
    logging.info(f"Wrote {len(tsv_rows)} row(s) for {len(phs_ids)} PHS accession(s) to {args.output_tsv}")
