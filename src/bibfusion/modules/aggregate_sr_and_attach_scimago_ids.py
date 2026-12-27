import pandas as pd

from .journal_matching import get_index, provisional_id


def aggregate_sr_and_attach_scimago_ids(wos_df, scimago):
    """
    One row per journal as written, that is, per (journal, source_title, issn, eissn), with all its SR
    joined by "; " and the Sourceid of Scimago.

    A journal that is not in Scimago is kept with a negative Sourceid made from its name, so it is
    the same in WoS and in Scopus. Works without any journal data are left out.

    Parameters
    ----------
    wos_df : pd.DataFrame
        Must contain ['SR','journal','source_title','issn'], and 'eissn' if available.
    scimago : pd.DataFrame
        Must contain ['journal_abbr','Title','Issn','eIssn','Sourceid'].

    Returns
    -------
    pd.DataFrame
        ['SR','journal','source_title','issn','eissn','Sourceid']
    """
    group_cols = ['journal', 'source_title', 'issn', 'eissn']
    missing = {'SR', 'journal', 'source_title', 'issn'} - set(wos_df.columns)
    if missing:
        raise KeyError(f"wos_df is missing required columns: {missing}")
    index = get_index(scimago)

    works = wos_df.reindex(columns=['SR'] + group_cols)
    works[group_cols] = works[group_cols].replace(['', 'nan', '<NA>', '-'], pd.NA).astype(object)
    works = works.dropna(subset=group_cols, how='all')

    # dropna=False: most references lack some of the four values, and would be lost
    collapsed = works.groupby(group_cols, as_index=False, dropna=False).agg(
        {'SR': lambda s: '; '.join(s.astype(str))}
    )

    def journal_id(row):
        sid, _ = index.find(row.journal, row.source_title, [row.issn, row.eissn])
        if sid is not None:
            return int(sid)
        return provisional_id(next(v for v in (row.source_title, row.journal, row.issn, row.eissn) if pd.notna(v)))

    collapsed['Sourceid'] = [journal_id(row) for row in collapsed.itertuples(index=False)]
    return collapsed[['SR'] + group_cols + ['Sourceid']]
