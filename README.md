# BibFusion

![Python](https://img.shields.io/badge/python-3.11%2B-blue)
![License](https://img.shields.io/badge/license-MIT-green)
![Status](https://img.shields.io/badge/status-under%20active%20development-yellow)
![DOI](https://img.shields.io/badge/DOI-10.47909%2Fijsmc.342-blueviolet)

**BibFusion** is a Python package for **integrating, deduplicating, and harmonizing** exported bibliographic records from **Scopus** and **Web of Science (WoS)** into a single, normalized, analysis-ready relational dataset for bibliometric and scientometric research.

It has a desktop window and a Python API. It parses raw exports, enriches them with metadata from the **OpenAlex** API, resolves duplicates across sources, and emits a set of clean CSV tables (`Article`, `Author`, `Citation`, `Affiliation`, `Journal`, `scimagodb`, …) that can be loaded directly into any analysis tool or graph database.

> ⚠️ **Status:** under active development. Internal functions may change between releases.

---

## Table of Contents

- [What it does](#what-it-does)
- [Architecture](#architecture)
- [Requirements](#requirements)
- [Installation](#installation)
- [Configuration](#configuration)
- [Usage](#usage)
- [Input files](#input-files)
- [Outputs](#outputs)
- [Project structure](#project-structure)
- [Testing](#testing)
- [Citation](#citation)
- [License](#license)

---

## What it does

Given raw exports from **WoS** (`.txt`) and/or **Scopus** (`.csv`), BibFusion runs an end-to-end preprocessing pipeline that:

1. **Parses** exports into pandas DataFrames with a normalized, source-agnostic schema.
2. **Normalizes** text fields to ASCII uppercase and standardizes identifiers (DOI, ISSN, author names, ORCID).
3. **Enriches** records with OpenAlex metadata (authors, ORCIDs, author/work IDs, affiliations, abstracts, references).
4. **Links references** to build a directed citation network (`SR` → `SR_ref`).
5. **Harmonizes journals** against a SCImago Journal Rank (SJR) dataset, filling missing ISSN/EISSN and attaching journal-level metrics.
6. **Deduplicates** and merges WoS + Scopus records into consolidated `All_*` tables.
7. **Consolidates authors** into person-level identities (`AuthorPerson`, `AuthorAlias`, `AuthorConflicts`) to power author-level analyses.
8. **Canonicalizes cited works** so that variants of the same reference share a single `SR` (`all_data_wos_scopus_canonical/`).

The final outputs follow a relational model you can join with primary keys:

| Entity | File | Purpose |
|---|---|---|
| Article | `Article.csv` | Canonical work-level records (query results + reference-only works) |
| Author | `Author.csv` | Author records with stable `AuthorID` / `PersonID` |
| ArticleAuthor | `ArticleAuthor.csv` | Authorship links (`SR` ↔ `AuthorID`) preserving author order |
| Citation | `Citation.csv` | Directed citation edges (`SR` → `SR_ref`) |
| Affiliation | `Affiliation.csv` | Author–affiliation records with extracted countries |
| AuthorAffiliationEdge | `AuthorAffiliationEdge.csv` | Every affiliation of each author, one per row (WoS results only) |
| Journal | `Journal.csv` | Normalized journal outlets with stable `journal_id` |
| Scimagodb | `scimagodb.csv` | Journal-level metrics (SJR, quartiles, H-index, …) joined by `journal_id` |

---

## Architecture

BibFusion is built as an **orchestrator + modular functions** design:

- **`src/bibfusion/pipeline.py`** — the single entry point `preprocessing_df()` that drives the whole flow and logs each step with execution time.
- **`src/bibfusion/modules/`** — 30+ small, focused functions grouped into *WoS*, *Scopus*, and *common/shared* responsibilities.
- **`src/bibfusion/__main__.py`** — opens the desktop window (`bibfusion` command).

```mermaid
flowchart LR
    subgraph Inputs
        A[WoS .txt exports] --> W1[wos_txt_to_df]
        B[Scopus .csv exports] --> S1[scopus_csv_to_df]
        C[Scimago SJR .csv] --> W1
        C --> S1
    end

    subgraph Enrichment
        W1 --> W2[enrich_wos_with_openalex_authors]
        S1 --> S2[enrich_scopus_with_openalex_authors]
        W2 --> W3[get_wos_references → enrich_references_with_openalex]
        S2 --> S3[generate_references_column → openalex_enrich_ref]
    end

    subgraph Harmonization
        W3 --> H[merge + standarize_journal_data]
        S3 --> H
        H --> J[aggregate_sr_and_attach_scimago_ids]
        J --> K[resolve_duplicate_sourceids → Journal / Scimagodb]
    end

    subgraph Entities
        K --> E1[Article / Citation]
        K --> E2[Author / ArticleAuthor / Affiliation]
        E2 --> E3[consolidate_authors → PersonID]
    end

    subgraph Merge
        E1 --> M[merge_all_entities → All_*]
        E2 --> M
        E3 --> M
        M --> N[canonical_ids → canonical All_*]
    end
```

### Tech stack

| Layer | Technology |
|---|---|
| Language | Python ≥ 3.11 |
| Data handling | pandas, numpy |
| Fuzzy matching | rapidfuzz (journal/ISSN/title matching) |
| HTTP / enrichment | requests (OpenAlex API) |
| Packaging | setuptools / `pyproject.toml` |

---

## Requirements

- **Python 3.11 or newer** (`python --version`)
- An internet connection, to ask OpenAlex for metadata
- A **WoS** and/or **Scopus** export, and a **SCImago** file (see [Input files](#input-files))
- [Recommended] A free **OpenAlex API key** (see [Configuration](#configuration))

The window uses Tkinter, which comes with Python on Windows and macOS. On Debian or Ubuntu install it with `sudo apt install python3-tk`.

---

## Installation

Create a virtual environment and install BibFusion from PyPI:

```powershell
# Windows (PowerShell)
python -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install bibfusion
```

```bash
# macOS / Linux
python3 -m venv .venv
source .venv/bin/activate
python -m pip install bibfusion
```

Check the installed version:

```bash
python -m pip show bibfusion
```

To update an older version, run `python -m pip install --upgrade bibfusion`.

### From the source code

To change the code or use the latest changes, activate a virtual environment and install the repository in editable mode:

```bash
git clone https://github.com/ladmepaz/bibfusion
cd bibfusion
python -m pip install -r requirements.txt
python -m pip install -e .
```

`requirements.txt` has the exact versions used in development.

---

## Configuration

### OpenAlex API key (recommended)

BibFusion asks [OpenAlex](https://openalex.org) for the metadata of the articles and their references. It works without a key, but the daily limit is then about ten times smaller, so a large export can pause before the end. When the limit is reached the run pauses and [can be resumed](#pause-and-resume) later.

Create a free account at [openalex.org](https://openalex.org) to get a key ([OpenAlex instructions](https://help.openalex.org/api/authentication/)). Then paste it in the window, or set it as an environment variable, which the window also reads:

```powershell
# Windows (PowerShell), only for the current terminal
$env:OPENALEX_API_KEY = "your-key-here"
```

```bash
# macOS / Linux, only for the current terminal
export OPENALEX_API_KEY="your-key-here"
```

> ⚠️ **Security:** never write the key in scripts that you may share or commit.

---

## Usage

### Desktop window

With the environment active, run:

```bash
bibfusion
```

`python -m bibfusion` does the same. From a copy of the repository there are two more ways, which find the virtual environment in the folder without activating it:

- **Windows:** double-click `BibFusion.bat`.
- **VS Code:** press **F5**, or run `run_bibfusion.py`.

Select the files: each one is checked on its own as soon as you choose it, in any order, and the result appears below it. **Start** stays disabled while there is any error:

1. **Input files** — each WoS / Scopus export exists, can be read, and has the records and columns the pipeline needs.
2. **Scimago** — the file exists and has the required columns.
3. **Country** — the file included in BibFusion is already selected. You can choose another one with the same columns.
4. **Results folder** — it can be written, and no previous result is open in another program such as Excel.
5. **OpenAlex** — the API key is accepted. A missing key or no connection is a warning, not an error.

By default the key is used once and leaves the window when the run starts. On Windows, **Remember key on this PC** saves it in the Windows Credential Manager after OpenAlex accepts it, and **Delete saved key** removes it. If no key is saved, the window reads `OPENALEX_API_KEY`.

While it runs, the window shows the current step, the elapsed time and the number of OpenAlex queries. The bar moves only while the process is really working.

#### Pause and resume

If the internet connection is lost, short cuts are retried and, after about 40 seconds without an answer, the run pauses instead of continuing with incomplete data. The same happens when the OpenAlex query limit is used up or the key is rejected. The answers of OpenAlex are saved as they arrive, so after a pause, **Stop**, closing the window or a power cut you can select the same files and press **Resume**: the local steps run again, but no saved query is repeated. **Start over** discards the saved progress. It is kept in `.bibfusion/progress` in your user folder, never contains the API key, and is deleted when the run finishes.

### Python API

```python
import os

from bibfusion import preprocessing_df

preprocessing_df(
    path_wos=r"C:\data\wos_export.txt",          # single file or list of files
    path_scopus=r"C:\data\scopus_export.csv",    # Scopus CSV export
    path_scimago=r"C:\data\scimago.csv",         # SCImago journal metrics
    API_KEY_OPENALEX=os.getenv("OPENALEX_API_KEY"),
)
```

Parameters:

| Parameter | Type | Required | Description |
|---|---|---|---|
| `path_wos` | `str` or `list[str]` | No* | Path(s) to WoS `.txt` export file(s). If a list, all files are merged. |
| `path_scopus` | `str` | No* | Path to the Scopus `.csv` export file. |
| `path_scimago` | `str` | Yes | Path to the SCImago `.csv` (see [Input files](#input-files)). |
| `path_country` | `str` | No | Path to another country-codes `.csv`. By default, the one included in BibFusion. |
| `API_KEY_OPENALEX` | `str` | No | OpenAlex API key (recommended). It is not read from the environment: pass it as in the example. |
| `resume` | `bool` | No | Continue an interrupted run of the same files (default). `False` starts from zero. |

If the connection is lost, the query limit is used up or the key is rejected, `preprocessing_df` raises `bibfusion.openalex.RunInterrupted`. Call it again with the same files to continue.

\* At least one of `path_wos` / `path_scopus` must be provided. Each source is processed independently into its own results folder; if both are provided, they are additionally merged into `All_*` tables.

---

## Input files

| Source | Required format | Notes |
|---|---|---|
| **Web of Science** | Plain-text `.txt` export | Export as **Plain text file** with **Full Record and Cited References**. Several `.txt` files can be used together. |
| **Scopus** | `.csv` export | Standard Scopus CSV export with **all** the fields selected, including references. |
| **SCImago** | `.csv` separated by commas | One file with all the years. See below. |
| **Country codes** | `.csv` separated by `;` | Included in BibFusion. Columns: `Name;Alpha-2;Alpha-3` (ISO 3166). |

**SCImago file.** The files that [scimagojr.com](https://www.scimagojr.com/journalrank.php) offers do not work as they are downloaded: there is one for each year, without the year or the journal abbreviation. BibFusion needs a single comma-separated file that joins the years and has at least these columns:

| Column | Content |
|---|---|
| `Sourceid` | Identifier of the journal in SCImago |
| `Title` | Name of the journal |
| `Issn`, `eIssn` | ISSN and electronic ISSN, without hyphens |
| `year` | Year of the row |
| `journal_abbr` | Abbreviated name, as WoS writes it (`ANNU REV BIOCHEM`) |

The other SCImago columns (`SJR`, `SJR Best Quartile`, `H index`, …) are copied to `scimagodb.csv`. This file is not included in BibFusion because of its size.

> ⚠️ **Data hygiene:** since OpenAlex DOI coverage is partial, some reference records will not be enriched. Rows without DOIs are kept but may carry fewer enriched fields.

---

## Outputs

Results are written next to your input files:

```
your_data_folder/
├── WoS_results/          # generated when path_wos is provided
│   ├── Article.csv
│   ├── Author.csv
│   ├── ArticleAuthor.csv
│   ├── Citation.csv
│   ├── Affiliation.csv
│   ├── AuthorAffiliationEdge.csv # every affiliation of each author
│   ├── Journal.csv
│   ├── scimagodb.csv
│   ├── journals_to_review.csv    # journals without SCImago data or abbreviation
│   ├── AuthorPerson.csv          # person-level consolidation
│   ├── AuthorAlias.csv
│   ├── AuthorConflicts.csv
│   └── *temp_*.csv               # intermediate artifacts (debugging)
├── Scopus_results/       # generated when path_scopus is provided
│   └── (same tables, except AuthorAffiliationEdge.csv)
├── all_data_wos_scopus/  # generated when BOTH sources are provided
│   ├── All_Articles.csv
│   ├── All_Authors.csv
│   ├── All_ArticleAuthor.csv
│   ├── All_Citation.csv
│   ├── All_Affiliation.csv
│   ├── All_Journal.csv
│   └── All_Scimagodb.csv
└── all_data_wos_scopus_canonical/  # same All_* tables with canonical SRs
    ├── SR_canonical_map.csv        # original SR → canonical SR
    └── audit_issue84/              # merges, blocked merges, discarded rows, summary and full report (report.txt)
```

The pipeline prints the elapsed time of each step, so you can spot slow stages (OpenAlex enrichment is typically the bottleneck due to API rate limits).

---

## Project structure

```
bibfusion/
├── pyproject.toml          # package metadata & build config
├── requirements.txt        # pinned runtime dependencies
├── run_bibfusion.py        # opens the window with the project environment
├── BibFusion.bat           # same, with a double click (Windows)
├── data/
│   ├── country.csv         # ISO-3166 country codes
│   └── scimago.csv         # SCImago journal metrics (untracked, provide your own)
├── src/bibfusion/
│   ├── __init__.py         # public API (preprocessing_df)
│   ├── __main__.py         # entry point: opens the desktop window
│   ├── gui.py              # desktop window
│   ├── preflight.py        # checks that run before the pipeline
│   ├── _worker.py          # child process that runs the pipeline for the window
│   ├── pipeline.py         # main orchestrator
│   ├── openalex.py         # OpenAlex queries
│   ├── progress.py         # saved progress of interrupted runs
│   ├── data/country.csv    # country codes included in the package
│   └── modules/            # WoS / Scopus / shared functions
├── scripts/                # manual tools (validate_canonical_ids.py)
├── tests/                  # pytest suite (see below)
└── docs/                   # data dictionary & pipeline docs
```

---

## Testing

From the repository, with the environment active:

```bash
python -m pip install pytest
python -m pytest -q --ignore tests/wos_df_test.py
```

The tests do not query OpenAlex. `tests/wos_df_test.py` is an old script that no longer runs.

---

## Citation

If you use BibFusion in your research, please cite:

> Britto, A., Robledo, S., & Zuluaga, M. (2026). *BibFusion: A Python package to integrate, deduplicate, and harmonize exported bibliographic records from Scopus and Web of Science for bibliometric analysis.* Iberoamerican Journal of Science Measurement and Communication, 6(1), 1–21. DOI: [10.47909/ijsmc.342](https://doi.org/10.47909/ijsmc.342)

A machine-readable citation is available in [`CITATION.cff`](https://github.com/ladmepaz/bibfusion/blob/main/CITATION.cff).

---

## License

MIT — see [LICENSE](https://github.com/ladmepaz/bibfusion/blob/main/LICENSE).
