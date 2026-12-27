# Author–affiliation mapping across WoS and OpenAlex

**Status:** implemented for WoS in [PR 95](https://github.com/ladmepaz/preprocessing/pull/95), which closes [issue 73](https://github.com/ladmepaz/preprocessing/issues/73). This document started as the proposal and now describes the result.

## Problem

- An author can have several affiliations, but the author tables only kept one.
- WoS gives the affiliations in two forms: `affiliations`, which says whose each one is (`[LAST, FIRST] AFFIL; ...`), and `affiliation_2`, a list that does not.
- OpenAlex gives the institutions of each author of a work.

## Solution

The code is in `src/bibfusion/modules/author_affiliations.py`.

- `WoS_results/AuthorAffiliationEdge.csv` has one row per author and affiliation, for the main articles and their references. Authors without a known affiliation have no row.
- In `7_temp_wos_author_raw.csv`, `Affiliation` is the first affiliation of the author and `AffiliationsAll` has all of them, separated by `; `.

| Column | Content |
|---|---|
| `SR`, `openalex_work_id` | The work |
| `AuthorOrder`, `AuthorFullName`, `OpenAlexAuthorID` | The author |
| `AffiliationRaw` | Text of the affiliation |
| `affiliation_rank` | Position among the affiliations of the author: 1, 2... |
| `is_primary` | `True` for the first one |
| `source` | `wos_affiliations`, `openalex` or `affiliation_2` |

### Where each affiliation comes from

The first source with data for the author is used:

1. `wos_affiliations`: the WoS addresses of the main articles.
2. `openalex`: the institutions of OpenAlex, with the country code at the end. The references always use this one.
3. `affiliation_2`: only for works with one author, where there is no doubt about whose it is.

### How the authors are matched

By name, within each work: first the same name and, if there is none, the only one that can be the same person (`FANG, Y` for `FANG, YULIN`). If several fit, none is used.

## Differences with the proposal

- `affiliation_2` is not matched by position when it has as many items as authors. In the WoS file of the tests, that was wrong in 31 of 93 articles.
- The authors are matched by name and not by `OpenAlexAuthorID`, because the names of OpenAlex are first converted to the WoS format.
- When WoS and OpenAlex disagree on a main article, WoS is used.

## Not included

- Scopus: `AuthorAffiliationEdge.csv` is only made for WoS.
- The `All_*` tables: the table is not merged. Its `SR` are the ones of `WoS_results/`, which can differ from the ones of the `All_*` tables.
- Institution identifiers (ROR or OpenAlex).

## Tests

`tests/test_author_affiliations.py`
