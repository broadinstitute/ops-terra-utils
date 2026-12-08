"""
To run locally do python3 python/add_publications_to_duos.py --input_tsv dbgap_publications.tsv --dry_run.
You may need to install the required packages with pip install -r requirements.txt.

Takes the TSV written by get_dbgap_publications.py, picks the `--top_n` publications with the highest `citationCount`
out of the rows whose status is "Not in DUOS", and adds them to their DUOS studies. Each row is a publication linked
to a study, so a publication linked to several studies counts once per study. Rows with no `citationCount` are never
picked, and ties at the cut-off are settled by the order of the rows in the TSV.

The publication details (title, journal, year, DOI, authors, MeSH tags) are always fetched fresh from PubMed for the
publications picked, rather than read from the input TSV. That is only a few requests, and it means the input TSV can
have been created with --skip_pubmed_metadata, and that nothing is lost by the TSV's flattening of authors and tags.
PubMed IDs DUOS already has on the study (e.g. added since the TSV was made) are skipped.

Adding publications requires being an admin, the creator, or a data custodian of the DUOS study; otherwise DUOS
responds with a 403. Use --dry_run to see what would be added without changing anything in DUOS (it only reads).
A failure on one study is logged and recorded in the output TSV, and the script moves on to the next study.
"""
import csv
import logging
from argparse import ArgumentParser, Namespace
from collections import defaultdict
from typing import Optional

from ops_utils.csv_util import Csv
from ops_utils.duos_utils.duos_util import DUOS
from ops_utils.request_util import RunRequest
from ops_utils.token_util import Token

from utils.dbgap_utils import NOT_IN_DUOS_STATUS, get_pubmed_metadata_batch

logging.basicConfig(
    format="%(levelname)s: %(asctime)s : %(message)s", level=logging.INFO
)

INPUT_COLUMNS = ["phsId", "status", "duosStudyId", "pubmedId", "citationCount"]
OUTPUT_COLUMNS = ["phsId", "duosStudyId", "pubmedId", "citationCount", "title", "status"]


def read_input_tsv(input_tsv: str) -> list[dict]:
    """
    Read the TSV written by get_dbgap_publications.py.

    The quote character has to match the one `Csv` writes with (a single quote). Reading it with the csv default (a
    double quote) would let a title starting with a double quote swallow the rows after it.
    """
    with open(input_tsv, newline="") as f:
        reader = csv.DictReader(f, delimiter="\t", quotechar="'")
        missing_columns = [column for column in INPUT_COLUMNS if column not in (reader.fieldnames or [])]
        if missing_columns:
            raise ValueError(f"{input_tsv} is missing expected column(s): {', '.join(missing_columns)}")
        return list(reader)


def _parse_citation_count(value: Optional[str]) -> Optional[int]:
    try:
        return int(value) if value else None
    except ValueError:
        return None


def select_top_publications(rows: list[dict], top_n: int) -> list[dict]:
    """
    Pick the `top_n` rows with the highest citation count out of the ones that are not in DUOS.

    **Returns:**
    - list[dict]: The picked rows, most cited first, each with `citationCount` as an int.
    """
    candidates = []
    seen = set()
    no_citation_count = 0
    for row in rows:
        if row["status"] != NOT_IN_DUOS_STATUS or not row["pubmedId"] or not row["duosStudyId"]:
            continue
        citation_count = _parse_citation_count(row["citationCount"])
        if citation_count is None:
            no_citation_count += 1
            continue
        key = (row["duosStudyId"], row["pubmedId"])
        if key in seen:
            continue
        seen.add(key)
        candidates.append({**row, "citationCount": citation_count})
    if no_citation_count:
        logging.warning(f"Ignoring {no_citation_count} publication(s) with no citation count")
    # sorted is stable, so ties keep the order they have in the input
    selected = sorted(candidates, key=lambda row: row["citationCount"], reverse=True)[:top_n]
    logging.info(f"Picked {len(selected)} of {len(candidates)} publication(s) not in DUOS that have a citation count")
    if selected:
        logging.info(f"Citation counts of the picked publications range from {selected[-1]['citationCount']} "
                     f"to {selected[0]['citationCount']}")
    return selected


def add_publications(duos: DUOS, selected: list[dict], pubmed_metadata: dict[str, dict], dry_run: bool) -> None:
    """Add the selected publications to their DUOS studies, one study at a time, setting `status` on each row."""
    rows_by_study: dict[str, list[dict]] = defaultdict(list)
    for row in selected:
        if row["pubmedId"] in pubmed_metadata:
            rows_by_study[row["duosStudyId"]].append(row)
        else:
            row["status"] = "Not added (no PubMed record found)"
            logging.warning(f"PMID {row['pubmedId']} (DUOS study {row['duosStudyId']}): {row['status']}")

    for study_number, (study_id, rows) in enumerate(rows_by_study.items(), start=1):
        logging.info(f"[{study_number}/{len(rows_by_study)}] DUOS study {study_id}: {len(rows)} publication(s)")
        try:
            if dry_run:
                # add_study_publications skips PMIDs already on the study, so check for them the same way
                existing_pmids = {
                    str(pub["pubmedId"]).strip() for pub in duos.get_study_publications(int(study_id))
                    if pub.get("pubmedId")
                }
                added_pmids = {row["pubmedId"] for row in rows} - existing_pmids
                added_status = "Would add to DUOS (dry run)"
            else:
                added = duos.add_study_publications(int(study_id), [pubmed_metadata[row["pubmedId"]] for row in rows])
                added_pmids = {str(pub["pubmedId"]) for pub in added}
                added_status = "Added to DUOS"
            for row in rows:
                row["status"] = added_status if row["pubmedId"] in added_pmids else "Already in DUOS"
        except Exception as e:
            status = f"Failed to add to DUOS: {type(e).__name__}: {e}"
            logging.warning(f"DUOS study {study_id}: {status}")
            for row in rows:
                row["status"] = status


def get_args() -> Namespace:
    parser = ArgumentParser(
        description="Add the most cited publications from the TSV made by get_dbgap_publications.py to DUOS"
    )
    parser.add_argument(
        "--input_tsv", "-i", required=True,
        help="TSV written by get_dbgap_publications.py. Needs the phsId, status, duosStudyId, pubmedId and "
             "citationCount columns"
    )
    parser.add_argument(
        "--top_n", "-n", type=int, default=1000,
        help="Number of publications to add, taking the ones with the highest citation count first. Defaults to 1000"
    )
    parser.add_argument(
        "--output_tsv", "-o", default="publications_added_to_duos.tsv",
        help="Path to write a TSV with what happened to each publication picked. "
             "Defaults to publications_added_to_duos.tsv"
    )
    parser.add_argument(
        "--env", "-e", choices=["prod", "dev"], default="prod",
        help="DUOS environment to add publications in. Defaults to prod"
    )
    parser.add_argument(
        "--dry_run", action="store_true",
        help="If set, report what would be added to DUOS without adding anything"
    )
    args = parser.parse_args()
    if args.top_n < 1:
        parser.error("--top_n must be at least 1")
    return args


if __name__ == '__main__':
    args = get_args()

    rows = read_input_tsv(args.input_tsv)
    logging.info(f"Read {len(rows)} row(s) from {args.input_tsv}")
    selected = select_top_publications(rows, args.top_n)
    if not selected:
        logging.info("No publications to add")
        raise SystemExit(0)

    # Always fetched fresh rather than read from the input TSV (see the module docstring)
    pubmed_metadata = get_pubmed_metadata_batch([row["pubmedId"] for row in selected], raise_on_missing=False)
    for row in selected:
        row["title"] = pubmed_metadata.get(row["pubmedId"], {}).get("title")

    token = Token()
    request_util = RunRequest(token=token)
    duos = DUOS(request_util=request_util, env=args.env)
    add_publications(duos=duos, selected=selected, pubmed_metadata=pubmed_metadata, dry_run=args.dry_run)

    output_rows = [{column: " ".join(str(row.get(column) or "").split()) for column in OUTPUT_COLUMNS}
                   for row in selected]
    Csv(file_path=args.output_tsv).create_tsv_from_list_of_dicts(output_rows, header_list=OUTPUT_COLUMNS)

    status_counts: dict[str, int] = defaultdict(int)
    for row in selected:
        # Keep the failure details out of the summary so identical outcomes group together
        status_counts[row["status"].split(":")[0]] += 1
    for status, count in sorted(status_counts.items(), key=lambda item: -item[1]):
        logging.info(f"{count} publication(s): {status}")
    logging.info(f"Wrote {len(output_rows)} row(s) to {args.output_tsv}")
