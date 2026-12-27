# BibFusion Pipeline Overview

This document describes what `preprocessing_df()` (`src/bibfusion/pipeline.py`) does, step by step, and the files it writes.
The columns of the tables are described in the [data dictionary](bibfusion_data_dictionary_v1.0.0_combined.md).

## Overview

| Part | Runs when | Results folder |
|---|---|---|
| [WoS](#wos) | `path_wos` is given | `WoS_results/`, next to the first WoS file |
| [Scopus](#scopus) | `path_scopus` is given | `Scopus_results/`, next to the Scopus file |
| [Merge of both sources](#merge-of-both-sources) | both are given | `all_data_wos_scopus/`, next to `WoS_results/` |
| [Canonical identifiers](#canonical-identifiers) | both are given | `all_data_wos_scopus_canonical/`, next to `WoS_results/` |

For analyses with both sources, use the tables of `all_data_wos_scopus_canonical/`. With only one source, use the ones of its own folder.

`SR` identifies each work: `FIRST AUTHOR, YEAR, ABBREVIATED JOURNAL`, for example `FANG YL, 2014, MIS QUART`. `SR_ref` is the `SR` of a cited work.

## Ways to run it

- **Window** (`BibFusion.bat`, `python -m bibfusion` or the `bibfusion` command): `preflight.py` checks the files, the results folder and the OpenAlex key. The pipeline then runs in a child process (`_worker.py`).
- **Python**: `preprocessing_df(path_wos, path_scopus, path_scimago, path_country, API_KEY_OPENALEX, resume=True)`. These checks are not made here.

Both ways save the answers of OpenAlex, so an interrupted run can continue. See [Interrupted runs](#interrupted-runs).

## WoS

1) Import
   - `wos_txt_to_df(path_wos, path_country)` → `wos_df`. Several `.txt` files are joined.
   - `country` is taken from the affiliations. See [Countries](#countries).
   - Repeated records are not removed here, but when `Article.csv` is built (step 7).

2) Authors of the main articles
   - `enrich_wos_with_openalex_authors(wos_df, replace=True, keep_raw=False, uppercase_ascii=True)`
   - Replaces `author_full_names` and `orcid` with the OpenAlex data, with the names written as in WoS: `FANG, YULIN`.
   - Adds `author_id_openalex`, `openalex_work_id` and `affiliations_openalex`.
   - An article without DOI, or that OpenAlex does not have, keeps the WoS data.

3) References
   - `get_wos_references(wos_df)` → `wos_references` + `wos_citation` (`Citation.csv`)
     - Each cited reference is read by the position of its parts: author, year, title, volume, page and DOI.
     - `source_title_flag` marks titles to review: `BRACKETS_CLEANED`, `IDENTIFIER_REMOVED` (`01286 IFPRI` → `IFPRI`) or `NO_TITLE`.
     - The `SR` keeps the report number, so two reports of an author in one year stay apart.
     - References that identify no work (no author, title or DOI) are left out.
   - `enrich_references_with_openalex(wos_references)` → `enrich_wos_ref.csv`
     - `author_full_names` as WoS writes them: `FANG, YULIN; QURESHI, ISRAR`
     - `affiliations`: `[FANG, YULIN] CITY UNIVERSITY OF HONG KONG, HK; ...`
     - `affiliation_2` (OpenAlex institutions, UPPERCASE ASCII)
     - `author_id_openalex`, `openalex_work_id`
     - Only references with DOI are asked for. The others keep their original data.

4) Articles + references
   - `merge_wos_ref(wos_df, wos_ref_enriched)` → `wos_df_3`, with each `SR` once
   - Fills `author` of the references with the OpenAlex authors or, without them, the person cited first (it stays empty for institutions).
   - Adds `ismainarticle`: `TRUE` for the articles of the export and `FALSE` for the references.

5) Journals (Scimago)
   - `standarize_journal_data` → `fill_missing_issn_eissn_with_scimago` → `aggregate_sr_and_attach_scimago_ids`
   - `resolve_duplicate_sourceids` → `Journal.csv`, one row per journal
   - `add_year_and_scimago_info` + `complete_journal_abbr` → `scimagodb.csv`, one row per work with the metrics of its journal in its publication year
   - `journals_to_review` → `journals_to_review.csv`, the journals that are not in Scimago or have no abbreviation there
   - See [Journal matching](#journal-matching).

6) Authors
   - `get_wos_author_data(wos_df_3)` → `wos_author_raw`, one row per author and work
     - `Affiliation` is the first affiliation of the author and `AffiliationsAll` has all of them.
     - Each ORCID is given to its author by name when it comes from WoS, and by position when it comes from OpenAlex.
   - `build_author_affiliation_edges(wos_author_raw, wos_df_3)` → `AuthorAffiliationEdge.csv`, one row per author and affiliation. See [Affiliations](#affiliations).
   - `enrich_wos_author_data` fills a missing ORCID with the one the same person has in another work. An abbreviated name is not enough, and nothing is filled when there are several candidates.
   - `unify_author_fullname_and_orcid` → `Author.csv`, `ArticleAuthor.csv` and the affiliations
     - `AuthorID` is `ORCID:...`, else `OA:...`, else `NAME:...`. If one ORCID has several OpenAlex IDs, `OA:` is used, so different people are not joined.
   - `consolidate_authors(Author.csv)` groups the name variants of each person and adds `PersonID` to `Author.csv` and `ArticleAuthor.csv`:
     - `AuthorPerson.csv`: one row per person, with ORCID, OpenAlex IDs, emails and name variants
     - `AuthorAlias.csv`: from each `AuthorID` to its `PersonID`
     - `AuthorConflicts.csv`: ambiguous cases, such as one OpenAlex ID with several ORCIDs
   - `fill_missing_affiliations` + `extract_countries` → `Affiliation.csv`

7) Articles
   - `get_article_entity(wos_df_3)` → `Article.csv`. Of the works with the same DOI, only the first one is kept.

## Scopus

1) Import
   - `scopus_csv_to_df(path_scopus, scimago, path_country)` → `scopus_df`
   - `source_title` is the Scimago abbreviation of the journal, or its title when there is none. `SR` uses it.

2) Authors of the main articles
   - `enrich_scopus_with_openalex_authors(scopus_df, replace=True, uppercase_ascii=True, keep_raw=False)`
   - Replaces `author_full_names` and adds `orcid`, `author_id_openalex` and `openalex_work_id`. The names stay as OpenAlex writes them: `YULIN FANG`.

3) References, taken from OpenAlex and not from the `References` column of the export
   - `generate_references_column` asks for the works that each article cites. An article without DOI, or that OpenAlex does not have, has no citations.
   - `openalex_enrich_ref` asks for the data of each cited work. Books and book sections are left out.
   - `fill_source_title_from_scimago` finds the journal by ISSN or name.
   - `generate_SR_ref` builds `SR_ref`, and `citation_scopus` writes `Citation.csv`.

4) Articles + references
   - `merge_scopus_ref` → `fill_author_from_full_names` → `scopus_get_article_entity` → `Article.csv`. Of the works with the same DOI, only the first one is kept.

5) Journals and authors
   - The same steps as in WoS, with `get_scopus_author_data` and `enrich_scopus_author_data`.
   - `AuthorAffiliationEdge.csv` is only made for WoS.

## Merge of both sources

`merge_all_entities` (`modules/merge_sources.py`) writes the `All_*` tables:

- **Articles**: a DOI that is in both sources becomes one row. The more complete record is kept and its empty fields are filled with the other one. `sources_merged`, `ismain_wos` and `ismain_scopus` tell where it comes from.
- **Authorship, affiliations and citations**: they are pointed to the `SR` of the article that is kept. In the citations, this is done for both the citing and the cited work. An `SR` shared by several DOIs is not changed as cited work, because it does not say which one was cited.
- **Authors**: one row per `PersonID`.
- **Journals and Scimago**: one row per journal. `All_Scimagodb.csv` therefore has the metrics of a single work of each journal. The metrics of every work are in the `scimagodb.csv` of each source.

`AuthorAffiliationEdge.csv`, `AuthorPerson.csv`, `AuthorAlias.csv`, `AuthorConflicts.csv` and `journals_to_review.csv` are not merged.

## Canonical identifiers

`modules/canonical_ids.py` joins the variants of the same work that still have different `SR`, for example `MARCH JG, 1991, ORGAN SCI` and `MARCH J, 1991, ORGAN SCI`:

- Two `SR` are joined by the evidence of their title, their DOI or the parts of the `SR`, or because one is the preprint of the other.
- An `SR` that named several works is split. The main one keeps the `SR` and the others get a suffix: ` [DOI:...]` or ` [T:...]`.
- `All_Articles`, `All_Citation`, `All_ArticleAuthor` and `All_Affiliation` are rewritten. `All_Authors`, `All_Journal` and `All_Scimagodb` are copied without changes.
- Citations of a work to itself, repeated citations and citations whose citing article is not in `All_Articles` are removed.

It also writes:

- `SR_canonical_map.csv`: from each original `SR` to the canonical one
- `audit_issue84/`: the full report (`report.txt`), its summary (`resumen.json`) and one CSV for each kind of change. The names are in Spanish:

| File | Content |
|---|---|
| `fusiones.csv` | Pairs of `SR` joined, with the evidence |
| `fusiones_bloqueadas.csv` | Similar pairs that were not joined, with the reason |
| `obras_separadas.csv` | `SR` that named several works |
| `descartadas_*.csv` | Rows of articles without `SR`, or whose data contradict the rest of the work |
| `citas_huerfanas.csv` | Citations removed because the citing article is not in `All_Articles` |
| `autobucles_eliminados.csv` | Citations of a work to itself |
| `citas_asignadas_por_defecto.csv` | Citations given to the main work of an `SR`, without evidence for another one |
| `autores_*.csv`, `afiliaciones_*.csv` | Rows of authors and affiliations joined or removed |
| `doi_descartados_por_compartidos.csv` | DOIs not used as evidence, because different works share them |
| `top50_antes_despues.csv` | Citations of the 50 most cited works, before and after |

The CSV of a kind of change is only written when there is something to report.

## Journal matching

All the steps, for WoS and Scopus, find the journal with `journal_matching.JournalIndex`, in this order: exact abbreviation, title, ISSN, abbreviation by word prefixes (`J. ENTREP. EMERG. ECON.`) and similar title. When the Scopus export and the Scopus references are read, the ISSN goes first. A value that fits several journals is not used.

Journals outside Scimago are kept, with a negative `journal_id` made from their name. It is the same in WoS and Scopus.

## Affiliations

- `affiliations`: bracketed, per‑author format `[LAST, FIRST] AFFIL; ...` in the WoS data. It comes from WoS in the main articles and from OpenAlex, with the country code at the end, in the references.
- `affiliations_openalex` (WoS main articles): the affiliations of OpenAlex in the same format.
- `affiliation_2`: list of institutions that does not say whose each one is. It comes from WoS in the main articles and from OpenAlex, in UPPERCASE ASCII, in the references.

`source` in `AuthorAffiliationEdge.csv` tells which one was used for each author: `wos_affiliations`, else `openalex`, else `affiliation_2` (only for works with one author).

## Countries

`countries.CountryFinder` only returns countries of the country file, and `GEORGIA`. It joins the variants of a name, such as `TURKIYE` and `TURKEY`.

- `country` in `Article.csv` has one country per affiliation, with short names (`UNITED STATES`), and is empty when none is recognised. Only the main articles have it.
- `Country` in `Affiliation.csv` uses the names of the country file (`UNITED STATES OF AMERICA`), or `NO COUNTRY`.

## OpenAlex queries

- `openalex.prefetch` asks for the works in groups of 100 (four at a time) and saves the answers. The rest of the code still calls `get_work`, which finds them saved.
- The works missing in the groups are asked one by one, at most five per second: OpenAlex finds an old DOI of a work only that way.
- A group costs one query of the daily budget. For 14,510 DOIs, 146 groups instead of 14,510 queries.
- If OpenAlex stops accepting groups, the rest of the works are asked one by one.
- In the single queries, errors 429 wait 5, 10, 20, 40 and 60 seconds. After that the run stops, and can be resumed.
- An API key is optional and free. It gives each user a daily budget of their own instead of sharing the one of the network.

## Interrupted runs

The run stops with `openalex.RunInterrupted` when there is no connection, the query limit is used up or OpenAlex rejects the key. Going on would leave the rest of the data incomplete.

- The answers are saved as they arrive in `~/.bibfusion/progress`, in one file for each set of WoS and Scopus files. It depends on their content, not on their name or folder, and never holds the key.
- Running the same files again repeats the local steps, but not the saved queries. `resume=False`, or **Start over** in the window, starts from zero.
- The saved answers are deleted when the run finishes.

## Files in the results folders

- Final tables: `Article.csv`, `Author.csv`, `ArticleAuthor.csv`, `Citation.csv`, `Affiliation.csv`, `Journal.csv`, `scimagodb.csv`, `AuthorPerson.csv`, `AuthorAlias.csv`, `AuthorConflicts.csv`, `journals_to_review.csv` and, for WoS, `AuthorAffiliationEdge.csv`.
- Intermediate steps, useful to find where a value changed: the files that start with a number, `enrich_wos_ref.csv`, `scimago_raw.csv`, `scopus_author_raw.csv` and `scopus_author_enriched.csv`.

## Notes

- OpenAlex DOI coverage is partial, so some references are not completed.
- To count or compare people, use `PersonID` and not `AuthorID`.
- Results made with version 1.0.0 do not match the new ones: some Scopus `SR` and the `journal_id` of the journals outside Scimago changed. Run both sources again instead of joining old and new tables.

## Diagram

```mermaid
flowchart TD
  subgraph WoS
    A["wos_txt_to_df"] --> B["enrich_wos_with_openalex_authors"]
    B --> C["get_wos_references<br/>→ Citation.csv"]
    C --> D["enrich_references_with_openalex"]
    D --> E["merge_wos_ref<br/>→ wos_df_3"]
    B --> E
  end

  subgraph Scopus
    F["scopus_csv_to_df"] --> G["enrich_scopus_with_openalex_authors"]
    G --> H["generate_references_column<br/>openalex_enrich_ref"]
    H --> I["fill_source_title_from_scimago<br/>generate_SR_ref<br/>→ Citation.csv"]
    I --> J["merge_scopus_ref<br/>fill_author_from_full_names"]
    G --> J
  end

  subgraph Tables["Tables of each source"]
    K["Article entity<br/>→ Article.csv"]
    L["Journal steps with Scimago<br/>→ Journal.csv, scimagodb.csv,<br/>journals_to_review.csv"]
    M["Author data"]
    N["unify_author_fullname_and_orcid<br/>→ Author.csv, ArticleAuthor.csv"]
    O["consolidate_authors<br/>→ AuthorPerson.csv, AuthorAlias.csv,<br/>AuthorConflicts.csv, PersonID"]
    P["extract_countries<br/>→ Affiliation.csv"]
    Q["build_author_affiliation_edges<br/>→ AuthorAffiliationEdge.csv, only WoS"]
    M --> N --> O
    N --> P
    M --> Q
  end

  E --> K
  E --> L
  E --> M
  J --> K
  J --> L
  J --> M

  R["merge_all_entities<br/>→ all_data_wos_scopus/All_*.csv"]
  S["canonical_ids<br/>→ all_data_wos_scopus_canonical/"]
  K --> R
  L --> R
  O --> R
  P --> R
  R --> S
```
