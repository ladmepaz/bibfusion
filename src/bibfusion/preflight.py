"""Checks that run before the pipeline, so a bad input fails in seconds and not halfway through."""

import os
import re
import time
from dataclasses import dataclass

import pandas as pd
import requests

OK = "ok"
WARNING = "warning"
ERROR = "error"

# Without any of these columns the pipeline crashes, most of them only after the OpenAlex steps,
# or cannot build the SR key (Author full names, Title, Year, Source title).
SCOPUS_COLUMNS = [
    "Authors", "Author full names", "Author(s) ID", "Title", "Year", "Source title", "Art. No.",
    "DOI", "Affiliations", "Index Keywords", "Molecular Sequence Numbers", "Chemicals/CAS",
    "Funding Texts", "References", "Editors", "Publisher", "Sponsors", "Conference name",
    "Conference date", "Conference location", "Conference code", "ISSN", "ISBN", "CODEN",
    "PubMed ID", "Language of Original Document", "Document Type", "Publication Stage",
    "Open Access", "Source", "EID",
]
SCIMAGO_COLUMNS = ["Sourceid", "Title", "Issn", "eIssn", "year", "journal_abbr"]
COUNTRY_COLUMNS = ["Name", "Alpha-2", "Alpha-3"]

# Every check, in the order it is shown. "output" is the results folder.
FIELDS = ("wos", "scopus", "scimago", "country", "output", "api_key")

OPENALEX_TEST_URL = "https://api.openalex.org/works/W2741809807"


@dataclass
class CheckResult:
    name: str
    status: str
    message: str


def has_errors(results):
    return any(r.status == ERROR for r in results)


def _file_problem(path, extension):
    if not os.path.exists(path):
        return f"File not found: {path}"
    if not os.path.isfile(path):
        return f"This is a folder, not a file: {path}"
    if os.path.splitext(path)[1].lower() != extension:
        return f"Expected a {extension} file: {path}"
    if os.path.getsize(path) == 0:
        return f"The file is empty: {path}"
    return None


def _normalize(column):
    # Same rule as scopus_csv_to_df, so both accept the same headers
    column = str(column).lower().replace("(", "").replace(")", "").replace(" ", "_")
    return re.sub(r"\W+", "_", column).strip("_")


def _missing(expected, actual, key=str):
    found = {key(c) for c in actual}
    return [c for c in expected if key(c) not in found]


def check_wos(path):
    name = f"WoS: {os.path.basename(path)}"
    problem = _file_problem(path, ".txt")
    if problem:
        return CheckResult(name, ERROR, problem)

    head, records, references = [], 0, 0
    try:
        # Read to the end: a badly encoded byte anywhere makes the pipeline fail
        with open(path, "r", encoding="utf-8-sig") as f:
            for i, line in enumerate(f):
                if i < 5:
                    head.append(line.strip())
                records += line.rstrip("\n") == "ER"
                references += line.startswith("CR ")
    except UnicodeDecodeError:
        return CheckResult(name, ERROR, "The file is not UTF-8. Export it again from WoS as plain text.")
    except OSError as e:
        return CheckResult(name, ERROR, f"The file cannot be read: {e}")

    if len(head) < 5 or not all(any(h.startswith(tag) for h in head) for tag in ("FN ", "VR ")):
        return CheckResult(name, ERROR, "This is not a WoS plain-text export (FN/VR header not found).")
    if not records:
        return CheckResult(name, ERROR, "The export has no records.")
    if not references:
        return CheckResult(
            name, ERROR, "No cited references. Export again with 'Full Record and Cited References'."
        )
    return CheckResult(name, OK, f"{records} records")


def check_scopus(path):
    name = f"Scopus: {os.path.basename(path)}"
    problem = _file_problem(path, ".csv")
    if problem:
        return CheckResult(name, ERROR, problem)
    try:
        df = pd.read_csv(path, low_memory=False).dropna(how="all")
    except (OSError, ValueError) as e:
        return CheckResult(name, ERROR, f"The file cannot be read as CSV: {e}")

    missing = _missing(SCOPUS_COLUMNS, df.columns, _normalize)
    if missing:
        return CheckResult(
            name, ERROR,
            f"Missing columns: {', '.join(missing)}. Export again from Scopus with all fields selected.",
        )
    if df.empty:
        return CheckResult(name, ERROR, "The export has no records.")
    return CheckResult(name, OK, f"{len(df)} records")


def check_scimago(path):
    name = "Scimago"
    if not path:
        return CheckResult(name, ERROR, "Select the Scimago file.")
    problem = _file_problem(path, ".csv")
    if problem:
        return CheckResult(name, ERROR, problem)
    try:
        # The file is over 200 MB, so only its first rows are read
        df = pd.read_csv(path, nrows=5)
    except (OSError, ValueError) as e:
        return CheckResult(name, ERROR, f"The file cannot be read as comma-separated CSV: {e}")

    missing = _missing(SCIMAGO_COLUMNS, df.columns)
    if missing:
        return CheckResult(
            name, ERROR,
            f"Missing columns: {', '.join(missing)}. A file downloaded directly from scimagojr.com does "
            "not work: BibFusion needs the comma-separated version with 'year' and 'journal_abbr'.",
        )
    if df.empty:
        return CheckResult(name, ERROR, "The file has no rows.")
    return CheckResult(name, OK, "File and columns found")


def check_country(path):
    name = "Country"
    if not path:
        return CheckResult(name, ERROR, "Select the country file.")
    problem = _file_problem(path, ".csv")
    if problem:
        return CheckResult(name, ERROR, problem)
    try:
        df = pd.read_csv(path, sep=";", dtype=str)
    except (OSError, ValueError) as e:
        return CheckResult(name, ERROR, f"The file cannot be read as CSV: {e}")

    missing = _missing(COUNTRY_COLUMNS, df.columns, lambda c: str(c).strip().lower())
    if missing:
        return CheckResult(
            name, ERROR, f"Missing columns: {', '.join(missing)}. Columns must be separated by ';'."
        )
    rows = len(df.dropna())
    if not rows:
        return CheckResult(name, ERROR, "The file has no countries.")
    return CheckResult(name, OK, f"{rows} countries")


def output_dirs(wos_paths, scopus_path):
    """Folders where preprocessing_df writes for these inputs."""
    dirs = []
    if wos_paths:
        base = os.path.dirname(wos_paths[0])
        dirs.append(os.path.join(base, "WoS_results"))
        if scopus_path:
            dirs += [
                os.path.join(base, "all_data_wos_scopus"),
                os.path.join(base, "all_data_wos_scopus_canonical"),
            ]
    if scopus_path:
        dirs.append(os.path.join(os.path.dirname(scopus_path), "Scopus_results"))
    return dirs


def check_output(wos_paths, scopus_path):
    name = "Results folder"
    dirs = output_dirs(wos_paths, scopus_path)
    locked, existing = [], False
    for folder in dirs:
        parent = os.path.dirname(folder) or "."
        if not os.path.isdir(parent):
            return CheckResult(name, ERROR, f"Folder not found: {parent}")
        probe = os.path.join(parent, f".bibfusion_write_test_{os.getpid()}")
        try:
            with open(probe, "x"):
                pass
            os.remove(probe)
        except OSError:
            return CheckResult(name, ERROR, f"Cannot write in this folder: {parent}")
        for root, _, files in os.walk(folder):
            for file in files:
                existing = True
                try:
                    # Excel locks the files it has open; append mode detects that and changes nothing
                    with open(os.path.join(root, file), "a"):
                        pass
                except OSError:
                    locked.append(file)
    if locked:
        return CheckResult(name, ERROR, f"Close these files before starting: {', '.join(locked)}")
    if existing:
        return CheckResult(name, WARNING, "Results of a previous run exist and will be overwritten.")
    return CheckResult(name, OK, "Ready to write")


def check_openalex(api_key):
    name = "OpenAlex"
    if not api_key:
        return CheckResult(
            name, WARNING, "No API key: OpenAlex answers only a few queries a day, so the run may stop before the end."
        )
    for wait in (1, 2, None):
        try:
            response = requests.get(OPENALEX_TEST_URL, params={"api_key": api_key, "select": "id"}, timeout=15)
        except requests.RequestException:
            # The exception text includes the URL, and with it the key
            response = None
        if wait is None or (response is not None and response.status_code != 429 and response.status_code < 500):
            break
        time.sleep(wait)  # a short failure must not look like a problem of the key
    if response is None:
        return CheckResult(
            name, WARNING, "The key could not be checked: OpenAlex did not answer. Check the internet connection."
        )
    if response.status_code in (401, 403):
        return CheckResult(name, ERROR, "OpenAlex rejected the API key.")
    if response.status_code == 429:
        return CheckResult(name, WARNING, "The OpenAlex limit for this key is used up. The run will stop until it is renewed.")
    if not response.ok:
        return CheckResult(name, WARNING, f"OpenAlex answered with error {response.status_code}.")
    return CheckResult(name, OK, "API key accepted")


def clean_key(text):
    """Key without what is often copied with it: spaces, quotes, a comma or the name of the variable."""
    return text.rsplit("=", 1)[-1].strip(" \t\r\n\"',;")


def check_field(field, wos_paths, scopus_path, scimago_path, country_path, api_key):
    """Results of one field. It does not depend on the others, except the results folder."""
    if field == "wos":
        return [check_wos(path) for path in wos_paths]
    if field == "scopus":
        return [check_scopus(scopus_path)] if scopus_path else []
    if field == "scimago":
        return [check_scimago(scimago_path)]
    if field == "country":
        return [check_country(country_path)]
    if field == "output":
        return [check_output(wos_paths, scopus_path)] if wos_paths or scopus_path else []
    return [check_openalex(api_key)]


def iter_checks(wos_paths, scopus_path, scimago_path, country_path, api_key):
    """Yield one CheckResult at a time: input files, Scimago, country, results folder, OpenAlex."""
    if not wos_paths and not scopus_path:
        yield CheckResult("Input files", ERROR, "Select at least one WoS or Scopus file.")
    for field in FIELDS:
        yield from check_field(field, wos_paths, scopus_path, scimago_path, country_path, api_key)
