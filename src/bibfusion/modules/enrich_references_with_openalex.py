import pandas as pd

from .. import messages, openalex
from .author_names import cited_author_to_wos, openalex_names_to_wos, to_upper_ascii

def _wos_affiliations(names, institutions):
    """Affiliations as WoS writes them: '[FANG, YULIN] CITY UNIVERSITY OF HONG KONG, HK; ...'."""
    blocks = []
    for name, places in zip(names, institutions):
        for place in places:
            text = f"{place['display_name']}, {place['country_code']}" if place.get("country_code") else place["display_name"]
            blocks.append(f"[{name}] {to_upper_ascii(text).replace('[', '(').replace(']', ')')}")
    return "; ".join(blocks)

# Enrich references with OpenAlex
def get_paper_info_from_doi(
    doi,
    sr_ref=None,
    cr_ref=None,
    source_title=None,
    year=None,
    authors=None,
    API_KEY_OPENALEX=None
):
    """
    Fetch detailed paper information from OpenAlex using a DOI.
    Always returns a dict with a consistent schema.
    """
    data = openalex.get_work(f"doi:{doi}", API_KEY_OPENALEX, timeout=30)
    if data is None:
        return None

    # ------------------------
    # Basic metadata
    # ------------------------
    title = data.get("title", "")
    publication_year = data.get("publication_year", "")
    openalex_work_id = data.get("id", "")

    # OpenAlex sends null, not an empty object, for a work without a known source
    source = (data.get("primary_location") or {}).get("source") or {}
    journal = source.get("display_name", "")

    bibliographic_info = data.get("biblio") or {}
    volume = bibliographic_info.get("volume", "")
    issue = bibliographic_info.get("issue", "")
    first_page = bibliographic_info.get("first_page", "")
    last_page = bibliographic_info.get("last_page", "")
    page = f"{first_page}-{last_page}" if first_page or last_page else ""

    # ------------------------
    # Authors / ORCID / IDs / Affiliations
    # ------------------------
    author_full_names = []
    orcids = []
    author_ids = []
    institutions = []

    for auth in data.get("authorships") or []:
        author_data = auth.get("author") or {}

        name = author_data.get("display_name")
        if not name:
            continue  # without a name, the ORCIDs and IDs would no longer match their authors
        orcid = author_data.get("orcid", "")
        author_id = author_data.get("id") or ""

        author_full_names.append(name)
        orcids.append(orcid if orcid else "NO ORCID")
        author_ids.append(author_id)

        institutions.append([i for i in auth.get("institutions") or [] if i.get("display_name")])

    # The first author as cited ('FANG YL') tells where the surname starts
    author_full_names = openalex_names_to_wos(author_full_names, [cited_author_to_wos(authors)])
    author_full_names_str = "; ".join(author_full_names)
    affiliation_2_str = to_upper_ascii("; ".join("; ".join(i["display_name"] for i in p) for p in institutions))

    # ------------------------
    # Keywords
    # ------------------------
    keywords_list = data.get("keywords", [])
    keywords = [k.get("display_name", "") for k in keywords_list if k.get("display_name")]
    keywords_str = "; ".join(keywords)

    # ------------------------
    # Abstract (inverted index)
    # ------------------------
    abstract = data.get("abstract_inverted_index", "")

    return {
        "doi": doi,
        "SR_ref": sr_ref,
        "CR_ref": cr_ref,
        "authors": authors,
        "author_full_names": author_full_names_str,
        "orcid": "; ".join(orcids),
        "affiliations": _wos_affiliations(author_full_names, institutions),
        "affiliation_2": affiliation_2_str,
        "title": title,
        "source_title": source_title,
        "journal": journal,
        "journal_issue_number": issue,
        "year": year,
        "year_openalex": publication_year,
        "volume": volume,
        "issue": issue,
        "page": page,
        "keywords": keywords_str,
        "abstract": abstract,
        "author_id_openalex": "; ".join(author_ids),
        "openalex_work_id": openalex_work_id,
    }

def enrich_references_with_openalex(df, API_KEY_OPENALEX):
    """
        Enriches a references DataFrame with information from OpenAlex.

        Args:
            df (pd.DataFrame): DataFrame containing DOIs in the 'doi' column and 'SR_ref'

        Returns:
            pd.DataFrame: DataFrame with enriched document information
    """
    results = []
    
    for index, row in df.iterrows():
        # Checks whether it has a DOI
        if 'doi' not in row or pd.isna(row['doi']) or row['doi'] == '' or row['doi'] == '-':
            # print(f"Row {index}: DOI not found or empty, skipping...")
            results.append(row.to_dict())  # Converts the row to a dictionary and adds it
            continue
            
        doi = row['doi']
        sr_ref = row['SR_ref']  # Use the existing SR_ref column
        cr_ref = row['CR_ref']  # Use the existing CR_ref column
        source_title = row['source_title']  # Use the existing source_title column
        year = row['year']  # Use the existing year column
        authors = row['authors']  # Use the existing authors column

        try:
            paper_info = get_paper_info_from_doi(doi, sr_ref, cr_ref, source_title, year, authors, API_KEY_OPENALEX)

            # A reference that OpenAlex does not have keeps its original data
            results.append(paper_info or row.to_dict())

        except openalex.RunInterrupted:
            raise
        except Exception as e:
            messages.warn(f"Reference not completed, DOI {doi}: {messages.reason(e)}")
            results.append(row.to_dict())
    
    enrich_references = pd.DataFrame(results)
    if 'source_title_flag' in df.columns:
        enrich_references['source_title_flag'] = df['source_title_flag'].to_list()

    # Reorder columns (including keywords)
    column_order = [
        'doi', 'SR_ref', 'CR_ref',
        'authors', 'author_full_names', 'orcid', 'affiliations', 'affiliation_2',
        'title', 'source_title', 'journal', 'journal_issue_number',
        'year', 'year_openalex', 'volume', 'issue', 'page', 'keywords',
        'author_id_openalex', 'openalex_work_id', 'source_title_flag'
    ]

    # reindex: some columns are missing if OpenAlex completed no reference at all
    return enrich_references.reindex(columns=column_order)

# Example usage:
# import pandas as pd
# df = pd.read_csv('references.csv')
# result = enrich_references_with_openalex(df)
# result.to_csv('enriched_references.csv', index=False)