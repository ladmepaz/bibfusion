# BibFusion Data Dictionary

This document describes the CSV tables that **BibFusion** produces: each variable, its definition, where it comes from (source), how BibFusion transforms it, and notes or examples.

It was first written for v1.0.0, and the file keeps that name so existing links still work. It describes the current code, which has changes after v1.0.0: see [Changes since v1.0.0](#changes-since-v100).

**Repository:** https://github.com/ladmepaz/preprocessing

## Tables

The **seven core tables** are in every results folder, with these names:

| Table | One source (`WoS_results/`, `Scopus_results/`) | Both sources (`all_data_wos_scopus/`, `all_data_wos_scopus_canonical/`) |
|---|---|---|
| [Articles](#articles) | `Article.csv` | `All_Articles.csv` |
| [Authors](#authors) | `Author.csv` | `All_Authors.csv` |
| [ArticleAuthor](#articleauthor) | `ArticleAuthor.csv` | `All_ArticleAuthor.csv` |
| [Citation](#citation) | `Citation.csv` | `All_Citation.csv` |
| [Affiliation](#affiliation) | `Affiliation.csv` | `All_Affiliation.csv` |
| [Journal](#journal) | `Journal.csv` | `All_Journal.csv` |
| [Scimagodb](#scimagodb) | `scimagodb.csv` | `All_Scimagodb.csv` |

With both sources, use the tables of `all_data_wos_scopus_canonical/`, where the variants of each work share one `SR`.

**Additional tables:**
- [AuthorAffiliationEdge](#authoraffiliationedge)
- [AuthorPerson, AuthorAlias and AuthorConflicts](#authorperson-authoralias-and-authorconflicts)
- [journals_to_review](#journals_to_review)
- [SR_canonical_map](#sr_canonical_map)

## How to join the tables

| From | To | Key |
|---|---|---|
| Citation (`SR`, `SR_ref`) | Articles | `SR` |
| ArticleAuthor | Articles | `SR` |
| ArticleAuthor | Authors | `PersonID` |
| Affiliation | ArticleAuthor | `SR` + `AuthorID` |
| Scimagodb | Journal | `journal_id` |
| `scimagodb.csv` of one source | `Article.csv` of the same source | `SR` |

- In `All_Authors.csv` each person has one row, with only one of their `AuthorID`. Join by `PersonID`, not by `AuthorID`.
- `All_Scimagodb.csv` has one row per journal, not per work. To get the journal metrics of each work, use the `scimagodb.csv` of each source.

## Conventions

- **Main article**: a work of the WoS or Scopus export. **Reference**: a work that a main article cites. References have fewer data, so many variables are empty for them.
- In **Source**, "OpenAlex" means that BibFusion asked for the work by its DOI or its OpenAlex ID. "WoS export" and "Scopus export" are only filled for main articles, unless the row says otherwise.
- Most texts are in uppercase without accents. The texts of the Scopus references keep their accents.
- When a work is in both sources, one record is kept and its empty fields are filled with the other one.
- OpenAlex URLs can be in uppercase or lowercase. Ignore the case when you compare them.

---
## Articles

Work-level records: main articles and references.

| Variable | Definition | Source | Transformation / normalization | Notes / example |
|---|---|---|---|---|
| abstract | Abstract text. | WoS export; Scopus export; OpenAlex (Scopus references) | Uppercase. The OpenAlex abstract is rebuilt from its word index. | Empty for WoS references. |
| accession_number | WoS accession number (UT). | WoS export | None. | `WOS:000470942500008`. |
| affiliations | Affiliations of the work. | Scopus export | ASCII/uppercase. | For WoS, only its countries are in this table. See Affiliation and AuthorAffiliationEdge. |
| article_number | Article number given by the publisher. | WoS export; Scopus export | None. | Often empty. |
| author | Authors with abbreviated names. | WoS export; Scopus export; OpenAlex (references) | ASCII/uppercase. In the WoS references, the full names of OpenAlex or, without them, the person cited first. | `FANG YL;QURESHI I` (WoS), `FANG Y.; QURESHI I.` (Scopus). |
| author_full_names | Full names of all the authors, separated by `;`. | OpenAlex; WoS export; Scopus export | Uppercase. OpenAlex replaces the source value when it has the work. | `FANG, YULIN` (WoS), `YULIN FANG` (Scopus). Empty for WoS references that OpenAlex does not have. |
| author_keywords | Keywords given by the authors. | WoS export; Scopus export; OpenAlex (Scopus references) | Uppercase. | In the Scopus references they are the OpenAlex keywords. |
| authors_id | Scopus author IDs, in author order. | Scopus export | None. | Separated by `;`. |
| authors_with_affiliations | Each author with their affiliation. | Scopus export; OpenAlex (Scopus references) | Uppercase. | Empty for WoS. |
| chemicals_cas | Chemicals and CAS numbers. | Scopus export | None. | Rarely filled. |
| cited_by | Number of citations given by the source. | WoS export (Z9); Scopus export; OpenAlex (Scopus references) | None. | The counts of the sources are not comparable. |
| cited_reference_count | Number of references of the work. | WoS export | None. | |
| coden | CODEN identifier. | Scopus export | None. | Rarely filled. |
| conference_code | Conference code. | Scopus export | None. | |
| conference_date | Conference date. | Scopus export | ASCII/uppercase. | |
| conference_location | Conference location. | Scopus export | ASCII/uppercase. | |
| conference_name | Conference name. | Scopus export | ASCII/uppercase. | |
| country | Countries of the affiliations, separated by `; `. | Derived by BibFusion | Each affiliation is compared with the country file. Affiliations without a known country are left out. | One value per affiliation, so a country can be repeated. Short names: `UNITED STATES; SOUTH KOREA`. Only for main articles. |
| document_delivery_number | WoS document delivery number. | WoS export | None. | |
| document_type | Document type. | WoS export; Scopus export | ASCII/uppercase. | `ARTICLE`. The names of the types differ between sources. |
| doi | Digital Object Identifier. | WoS export; Scopus export; OpenAlex (Scopus references) | In the WoS references it is read from the cited reference, in lowercase. | The case varies. Compare it in lowercase, or use `work_id`. |
| early_access_date | Early access date. | WoS export | None. | `OCT 2020`. |
| editors | Editors. | Scopus export | ASCII/uppercase. | |
| eid | Scopus EID. | Scopus export | Uppercase. | `2-S2.0-85063236036`. |
| funding_agency | Funding agencies and grants. | WoS export | ASCII/uppercase. | |
| funding_details | Funding text of WoS. | WoS export | ASCII/uppercase. | |
| funding_texts | Funding text of Scopus. | Scopus export | ASCII/uppercase. | |
| index_keywords | Keywords given by the database. | WoS export (Keywords Plus); Scopus export | ASCII/uppercase. | |
| isbn | ISBN. | Scopus export | None. | |
| ismainarticle | Whether the work is a main article. | Derived by BibFusion | With both sources, true if it is a main article in either one. | `True` / `False`; `TRUE` / `FALSE` in the tables of one source. |
| issn | ISSN of the journal. | Scopus export | None. | The ISSN of Scimago is in Scimagodb. |
| journal | Full name of the journal. | WoS export; Scopus export; OpenAlex (references) | Uppercase. | Empty for WoS references that OpenAlex does not have. |
| language | Language of the document. | WoS export; Scopus export | ASCII/uppercase. | |
| link | Address of the record. | Scopus export; OpenAlex (Scopus references) | Uppercase. | For the Scopus references, the OpenAlex URL of the work. |
| molecular_sequence_numbers | Molecular sequence numbers. | Scopus export | None. | Rarely filled. |
| open_access_indicator | Open access type. | WoS export; Scopus export | ASCII/uppercase. | The values differ between sources. |
| orcid | ORCIDs of the authors, separated by `;`. | OpenAlex; WoS export | In author order, with `NO ORCID` or an empty place for an author without one. | When OpenAlex does not have a WoS article, it is the WoS text: `MILES, MORGAN P/0000-0002-1389-1856`. The ORCID of each author is in Authors. |
| page_count | Number of pages. | Scopus export | None. | Always `1` for the Scopus references: it is not a real count. |
| page_end | Last page. | WoS export; Scopus export | None. | For the Scopus references it repeats `page_start`. |
| page_start | First page. | WoS export; Scopus export; OpenAlex (Scopus references) | None. | It may not be a number. |
| publication_stage | Publication stage. | Scopus export | ASCII/uppercase. | `FINAL`, `ARTICLE IN PRESS`. |
| publisher | Publisher. | Scopus export | ASCII/uppercase. | |
| pubmed_id | PubMed ID. | Scopus export | None. | |
| references | Reference list as exported. | Scopus export | ASCII/uppercase. | Citation is not built from this text, but from the references that OpenAlex gives. |
| source | Database of the record. | Scopus export | ASCII/uppercase. | `SCOPUS`. For the origin of each work use `sources_merged`. |
| source_title | Short name of the journal, used in `SR`. | WoS export; Scimago; OpenAlex | WoS: the WoS abbreviation (J9) or the title as cited. Scopus: the Scimago abbreviation, else the Scimago title, else the name in the source. | `J BUS RES`. |
| sources_merged | Sources that have the work. | Derived by BibFusion | Assigned in the merge. | `wos`, `scopus`, or both: `wos;scopus`, written `scopus;wos` in the canonical table. Only in `All_Articles`. |
| sponsors | Conference sponsors. | Scopus export | ASCII/uppercase. | |
| SR | Identifier of the work: `FIRST AUTHOR, YEAR, SHORT JOURNAL NAME`. | Derived by BibFusion | Built from the source data. In the canonical table, the variants of a work share one `SR`, and different works that had the same one get a suffix: ` [DOI:...]` or ` [T:...]`. | `SADIKU-DUSHI N, 2019, J BUS RES`. Unique in the canonical table; it can be repeated in the others. |
| subject_category | WoS research areas. | WoS export | ASCII/uppercase. | |
| title | Title of the work. | WoS export; Scopus export; OpenAlex (references) | Uppercase. | Empty for WoS references that OpenAlex does not have. |
| usage_count_last_180_days | WoS usage count, last 180 days. | WoS export | None. | |
| usage_count_since_2013 | WoS usage count, since 2013. | WoS export | None. | |
| web_of_science_categories | WoS categories. | WoS export | ASCII/uppercase. | |
| year | Publication year. | WoS export; Scopus export; OpenAlex (Scopus references) | In the WoS references, the year as cited. | Some tools read it with decimals (`2019.0`) because some references have no year. |

Only in `All_Articles.csv`:

| Variable | Definition | Source | Transformation / normalization | Notes / example |
|---|---|---|---|---|
| ismain_wos | Whether the work is a main article of the WoS export. | Derived by BibFusion | Assigned in the merge. | `True` / `False`. |
| ismain_scopus | Whether the work is a main article of the Scopus export. | Derived by BibFusion | Assigned in the merge. | `True` / `False`. |

Only in the canonical `All_Articles.csv`:

| Variable | Definition | Source | Transformation / normalization | Notes / example |
|---|---|---|---|---|
| work_id | Identifier of the work based on its DOI. | Derived by BibFusion | `doi:` and the DOI in lowercase, or `sr:` and the `SR` when it has no DOI or the DOI is repeated. | `doi:10.1016/j.jbusres.2019.03.025`. Unique. |
| SR_variants | All the `SR` that the work had before. | Derived by BibFusion | JSON list. | `["MARCH J, 1991, ORGAN SCI", "MARCH JG, 1991, ORGAN SCI"]` |
| quality_flag | Whether the record has enough data to identify the work. | Derived by BibFusion | The first one that applies: `anonymous` (no known author), `malformed` (`SR` without author or year), `no_title` (no title, or too short to be one), `ok`. | Useful to filter references. |

`All_Articles.csv` also has `__source`, `__doi_norm` and `__is_main`. They are internal columns of the merge: do not use them, because they can disappear in a later version.

---

## Authors

Author records. In `All_Authors.csv`, one row per person (`PersonID`). In the `Author.csv` of each source, one row per `AuthorID`.

| Variable | Definition | Source | Transformation / normalization | Notes / example |
|---|---|---|---|---|
| AuthorFullName | Full name of the author. | OpenAlex; WoS export; Scopus export | Uppercase. The rows of the same person take the longest name. | `FANG, YULIN` (WoS), `YULIN FANG` (Scopus). For display, not to identify people. |
| AuthorID | Identifier of the author in one source. | Derived by BibFusion | `ORCID:...`, else `OA:...` (OpenAlex), else `NAME:...`. If one ORCID has several OpenAlex IDs, `OA:` is used. | `ORCID:0000-0002-1389-1856`, `NAME:AAKER_D`. One person can have several. |
| AuthorName | Abbreviated name. | WoS export; Scopus export; OpenAlex | Uppercase. | `AAKER DA` (WoS), `GIRALDO S.R.` (Scopus). |
| Email | Email address. | WoS export | WoS does not say whose each address is: it is given by similarity with the name or, without it, by order. | It can be the one of a coauthor. Empty for Scopus. |
| OpenAlexAuthorID | OpenAlex ID of the author. | OpenAlex | URL. | Empty for the Scopus references and the works that OpenAlex does not have. |
| Orcid | ORCID of the author. | OpenAlex; WoS export | Only the identifier, without the URL. A missing one is filled with the one the same person has in another work, only when there is no doubt. | `0000-0002-1389-1856`, or `NO ORCID`. |
| PersonID | Identifier of the person, for joins and counts. | Derived by BibFusion | By priority: ORCID, OpenAlex ID, name + email, name. A person with only a name takes the ORCID of the only one with the same name. | Prefixes `ORCID:`, `OA:`, `NAMEEMAIL:` and `NAME:`. With `NAME:`, different people with the same surname and initials are together. |
| ResearcherID | ResearcherID in WoS; Scopus author ID in Scopus. | WoS export; Scopus export | In Scopus, read from the author full names. | `AAM-8779-2021` (WoS), `7202271821` (Scopus). Empty for Scopus when OpenAlex replaced the names. |

---

## ArticleAuthor

Authorship: links each work (`SR`) with its authors, in order.

| Variable | Definition | Source | Transformation / normalization | Notes / example |
|---|---|---|---|---|
| AuthorID | Identifier of the author in the source. | Derived by BibFusion | See Authors. | Key of Affiliation, together with `SR`. |
| AuthorOrder | Position of the author, from 1. | WoS export; Scopus export; OpenAlex | In the canonical table, if two identified people have the same position in a work, one of them goes after the last author. | WoS references that OpenAlex does not have only have the first author. |
| CorrespondingAuthor | Whether the author is the corresponding author. | WoS export | The reprint address is compared with the surname and first initial. | `True` / `False`. Always `False` for Scopus and for references: there it means unknown. |
| openalex_work_id | OpenAlex ID of the work. | OpenAlex | URL. | Empty for the Scopus references, which have it in `link` of Articles. |
| OpenAlexAuthorID | OpenAlex ID of the author. | OpenAlex | URL. | Empty for the Scopus references. |
| PersonID | Identifier of the person. | Derived by BibFusion | See Authors. | Key of Authors. |
| SR | The work. | Derived by BibFusion | See Articles. | Key of Articles. |

---

## Citation

Citations: from the citing work (`SR`) to the cited one (`SR_ref`).

| Variable | Definition | Source | Transformation / normalization | Notes / example |
|---|---|---|---|---|
| SR | The citing work, always a main article. | Derived by BibFusion | See Articles. With both sources, it is the `SR` of the article that is kept. | In the canonical table it is always in Articles. |
| SR_ref | The cited work. | WoS export (cited references); OpenAlex (Scopus) | Same format as `SR`. With both sources, it is the `SR` of the article that is kept. | A few cited works are not in Articles. |

---

## Affiliation

Main affiliation of each author in each work, with its country. For all the affiliations of an author, see AuthorAffiliationEdge.

| Variable | Definition | Source | Transformation / normalization | Notes / example |
|---|---|---|---|---|
| Affiliation | Text of the affiliation. | WoS export; Scopus export; OpenAlex | Uppercase. The first one of the author. | `UNIVERSIDAD DE ANTIOQUIA, CO` (OpenAlex), or `NO AFFILIATION`. |
| AuthorID | The author. | Derived by BibFusion | See Authors. | Key of ArticleAuthor, together with `SR`. |
| Country | Country of the affiliation. | Derived by BibFusion | Compared with the country file. A text that is not a country is never returned. | Names of the country file: `UNITED STATES OF AMERICA`, or `NO COUNTRY`. |
| SR | The work. | Derived by BibFusion | See Articles. | Key of Articles. |

---

## Journal

Journals of the works, one row per journal.

| Variable | Definition | Source | Transformation / normalization | Notes / example |
|---|---|---|---|---|
| journal | Full name of the journal. | WoS export; Scopus export; OpenAlex | Uppercase. The most frequent name when there are several. | Empty when only the short name is known. |
| journal_id | Identifier of the journal. | Scimago; Derived by BibFusion | The Scimago `Sourceid`. For a journal outside Scimago, a negative number made from its name, the same in WoS and Scopus. | `14818`, `-25902365458963`. |
| source_title | Short name of the journal. | WoS export; Scimago; OpenAlex | The shortest one when there are several. | `J BUS RES`. |

---

## Scimagodb

Journal metrics of Scimago, for the publication year of the work.

- `scimagodb.csv` (one source) has a row for each work with a journal.
- `All_Scimagodb.csv` has one row per journal, with the year and the metrics of only one of its works. The journals without Scimago data are together in a single row.

The metrics are empty when the journal is not in Scimago, or Scimago has no data for that year. Except `journal_id`, `SR` and `journal_abbr`, the variables are copied from the Scimago file without changes, and the decimals are written with a comma (`3,408`).

| Variable | Definition | Source | Transformation / normalization | Notes / example |
|---|---|---|---|---|
| %Female | Percentage of female authors. | Scimago | None. | `43,84`. |
| Areas | Subject areas of the journal. | Scimago | None. | Separated by `;`. |
| Categories | Subject categories, with the quartile in each one. | Scimago | None. | `Applied Psychology (Q2); Social Psychology (Q2)`. |
| Citable Docs. (3years) | Citable documents of the three previous years. | Scimago | None. | |
| Citations / Doc. (2years) | Average citations per document, in a two-year window. | Scimago | None. | `3,67`. |
| Country | Country of the publisher. | Scimago | None. | Not the country of the authors. |
| Coverage | Years covered by Scopus. | Scimago | None. | `1970-2025`. |
| eIssn | Second ISSN of the journal in the Scimago file. | Scimago | None. | Without hyphen. |
| H index | H index of the journal. | Scimago | None. | |
| Issn | First ISSN of the journal in the Scimago file. | Scimago | None. | Without hyphen: `15528278`. |
| journal_abbr | Abbreviated name of the journal. | Scimago; WoS export; OpenAlex | When Scimago has none, `source_title` of Journal. | It can be the full title if no abbreviation is known. |
| journal_id | Identifier of the journal. | Scimago; Derived by BibFusion | See Journal. | Key of Journal. |
| Overton | Number of documents cited by public policy documents, according to Overton. | Scimago | None. | |
| Publisher | Publisher of the journal. | Scimago | None. | |
| Rank | Position of the journal in the Scimago ranking of the year. | Scimago | None. | |
| Ref. / Doc. | Average references per document. | Scimago | None. | |
| Region | Region of the publisher. | Scimago | None. | |
| SDG | Number of documents related to the Sustainable Development Goals (UN). | Scimago | None. | |
| SJR | SCImago Journal Rank indicator. | Scimago | None. | `0,804`. |
| SJR Best Quartile | Best quartile of the journal among its categories. | Scimago | None. | `Q1` to `Q4`. |
| SR | The work whose year was used. | Derived by BibFusion | See Articles. | In the canonical folder this table is a copy, so this is not the canonical `SR`. |
| Title | Title of the journal in Scimago. | Scimago | None. | |
| Total Citations (3years) | Citations received by the documents of the three previous years. | Scimago | None. | |
| Total Docs. (1999) | Documents published in 1999. | Scimago | None. | Empty for the other years. |
| Total Docs. (3years) | Documents published in the three previous years. | Scimago | None. | |
| Total Refs. | Total references of the documents of the year. | Scimago | None. | |
| Type | Type of source. | Scimago | None. | `journal`, `book series`. |
| year | Publication year of the work, which is the year of the metrics. | WoS export; Scopus export; OpenAlex | None. | |
| year.1 | Copy of `year`. | Derived by BibFusion | None. | `scimagodb.csv` has two columns named `year`, and pandas renames the second one. Use `year`. |

---

## AuthorAffiliationEdge

`WoS_results/AuthorAffiliationEdge.csv`: all the affiliations of each author, for the WoS articles and their references. One row per author and affiliation. It is not made for Scopus and is not merged into the `All_*` tables. More detail in [Author–affiliation mapping](issue-author-affiliation-mapping.md).

| Variable | Definition | Source | Transformation / normalization | Notes / example |
|---|---|---|---|---|
| SR | The work. | Derived by BibFusion | See Articles. | |
| openalex_work_id | OpenAlex ID of the work. | OpenAlex | URL. | |
| AuthorOrder | Position of the author, from 1. | WoS export; OpenAlex | See ArticleAuthor. | |
| AuthorFullName | Full name of the author. | OpenAlex; WoS export | Uppercase. | `FANG, YULIN`. |
| OpenAlexAuthorID | OpenAlex ID of the author. | OpenAlex | URL. | |
| AffiliationRaw | Text of the affiliation. | WoS export; OpenAlex | ASCII/uppercase. | `CITY UNIVERSITY OF HONG KONG, HK`. |
| affiliation_rank | Position among the affiliations of the author. | Derived by BibFusion | From 1. | |
| is_primary | Whether it is the first affiliation. | Derived by BibFusion | `True` when `affiliation_rank` is 1. | The one in Affiliation. |
| source | Where the affiliation comes from. | Derived by BibFusion | `wos_affiliations`, else `openalex`, else `affiliation_2` (only for works with one author). | |

---

## AuthorPerson, AuthorAlias and AuthorConflicts

They show how the authors of each source were grouped into people. They are in `WoS_results/` and `Scopus_results/`, and are not merged.

**AuthorPerson.csv**, one row per person:

| Variable | Definition |
|---|---|
| PersonID | Identifier of the person. See Authors. |
| CanonicalName | The longest of their names. |
| Orcid | Their ORCID. |
| OpenAlexIDs | Their OpenAlex IDs, separated by `; `. |
| AuthorIDs | Their `AuthorID`, separated by `; `. |
| Emails | Their email addresses, separated by `; `. |
| NameVariants | Their names, separated by `; `. |
| AliasCount | Number of `AuthorID` rows grouped. |

**AuthorAlias.csv**, one row per `AuthorID`: `PersonID`, `AuthorID`, `AuthorFullName`, `AuthorName`, `Orcid`, `Email` and `OpenAlexAuthorID`, as in Authors.

**AuthorConflicts.csv**, one row per case to review. The file has no columns when there are none.

| Variable | Definition |
|---|---|
| type | `OA_to_multiple_ORCID` (one OpenAlex ID with several ORCIDs) or `NameEmail_to_multiple_ORCID` (the same name and email with several ORCIDs). |
| openalex_id | The OpenAlex ID, in the first type. |
| name_key, email | Surname and initials, and email, in the second type. |
| orcids | The ORCIDs found, separated by `; `. |

---

## journals_to_review

`journals_to_review.csv`, in `WoS_results/` and `Scopus_results/`: journals that Scimago does not have, or has without abbreviation. The ones with more works go first.

| Variable | Definition |
|---|---|
| Sourceid | The `journal_id`. Negative when the journal is not in Scimago. |
| journal, source_title | Full and short name, as in the works. |
| issn, eissn | ISSN known for the journal. |
| works | Number of works of the journal. |
| reason | `NOT IN SCIMAGO` or `NO ABBREVIATION`. |

---

## SR_canonical_map

`all_data_wos_scopus_canonical/SR_canonical_map.csv`: from each `SR` of `all_data_wos_scopus/` to the canonical one.

| Variable | Definition |
|---|---|
| SR_original | The `SR` before joining the variants. |
| SR_canonico | The canonical `SR`. |

When one `SR` named several works, the map only gives the main `SR`, without the suffixes of the others.

---

## Changes since v1.0.0

- **New files:** `AuthorAffiliationEdge.csv`, `journals_to_review.csv` and the folder `all_data_wos_scopus_canonical/`.
- **Articles:** new `work_id`, `SR_variants` and `quality_flag` in the canonical table. The WoS references now have authors and corrected titles, and `country` only has real countries.
- **Authors:** the ORCID is given to the author it belongs to, and is no longer filled by abbreviated name.
- **Affiliation:** the WoS references now have affiliations, and `Country` only has countries of the country file.
- **Journal and Scimagodb:** the journals outside Scimago are kept, with a negative `journal_id`, and `journal_abbr` is no longer empty.
- **Citation:** the cited work also takes the `SR` of the article that is kept.
- **Compatibility:** some Scopus `SR` changed. Do not join tables made with v1.0.0 and with the current code.
