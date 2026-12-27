import pandas as pd

from .author_names import cited_author_to_wos

# Addresses: in capitals they would not match the ones of the main articles
_KEEP_CASE = {'orcid', 'author_id_openalex', 'openalex_work_id'}


def merge_wos_ref(wos_df: pd.DataFrame, wos_ref_enriched: pd.DataFrame) -> pd.DataFrame:
    """
    Merge the main WoS dataframe (ideally already enriched with
    `enrich_wos_with_openalex_authors`) with the references dataframe
    produced by `enrich_references_with_openalex`.

    - 'ismainarticle' is 'TRUE' for the articles and 'FALSE' for the references.
    - The references take the columns of the articles: 'SR_ref' becomes 'SR', and 'author' is
      filled with the authors of OpenAlex or, without them, with the person cited first.
    - Each 'SR' appears once: the article if there is one, else the reference that OpenAlex
      completed, else one with DOI, else the first one.

    The input dataframes are not modified.
    """
    main = wos_df.assign(ismainarticle='TRUE')

    refs = wos_ref_enriched.drop(columns=['SR', 'CR_ref'], errors='ignore').rename(columns={'SR_ref': 'SR'})
    for col in refs.columns.difference(_KEEP_CASE):
        refs[col] = refs[col].map(lambda x: x.upper() if isinstance(x, str) else x)
    refs['ismainarticle'] = 'FALSE'

    if 'authors' in refs.columns:
        cited = refs['authors'].map(cited_author_to_wos)
        full_names = refs['author_full_names'] if 'author_full_names' in refs.columns else cited
        refs['author'] = full_names.where(full_names.notna() & (full_names != ''), cited).replace('', pd.NA)

    if 'SR' in refs.columns:
        completed = refs['openalex_work_id'].notna() if 'openalex_work_id' in refs.columns else False
        has_doi = refs['doi'].notna() & ~refs['doi'].isin(['', '-']) if 'doi' in refs.columns else False
        refs = (
            refs.assign(_completed=completed, _has_doi=has_doi)
            .sort_values(['SR', '_completed', '_has_doi'], ascending=[True, False, False], kind='stable')
            .drop_duplicates(subset='SR')
            .drop(columns=['_completed', '_has_doi'])
        )
        if 'SR' in main.columns:
            refs = refs[~refs['SR'].isin(main['SR'])]

    columns = list(main.columns) + [c for c in refs.columns if c not in main.columns]
    return pd.concat([main.reindex(columns=columns), refs.reindex(columns=columns)], ignore_index=True)
