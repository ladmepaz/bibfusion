import pandas as pd

from .journal_matching import get_index


def fill_missing_issn_eissn_with_scimago(wos_df: pd.DataFrame, scimago: pd.DataFrame) -> pd.DataFrame:
    """
    Fill the empty 'issn' and 'eissn' with those of the Scimago journal that 'source_title' or
    'journal' names. Returns the same rows and columns as wos_df.
    """
    df = wos_df.copy()
    index = get_index(scimago)
    known = index.journals[['Issn', 'eIssn']].replace('-', pd.NA)

    names = df.reindex(columns=['journal', 'source_title'])
    sids = [index.find(j, a)[0] for j, a in names.itertuples(index=False)]
    for col, scimago_col in (('issn', 'Issn'), ('eissn', 'eIssn')):
        if col in df.columns:
            values = known[scimago_col].to_dict()
            found = pd.Series([values.get(s, pd.NA) for s in sids], index=df.index, dtype=object)
            df[col] = df[col].astype(object).where(df[col].notna() & (df[col] != ''), found)
    return df
