import pandas as pd

from .orcid_utils import fill_missing_orcid

def enrich_scopus_author_data(scopus_authors: pd.DataFrame) -> pd.DataFrame:

    df = scopus_authors.copy()

    # -----------------------------
    # 1. Exclude ANONYMOUS
    # -----------------------------
    df = df[df["AuthorName"].str.upper() != "ANONYMOUS"].copy()
    if df.empty:
        return scopus_authors

    # -----------------------------
    # 2. Fill missing Orcid (same person only)
    #    Before step 3, which completes names by AuthorName and is not proof of identity
    # -----------------------------
    df["Orcid"] = fill_missing_orcid(df)

    # -----------------------------
    # 3. Most common FullName by AuthorName
    # -----------------------------
    most_common_fullname = (
        df.groupby("AuthorName")["AuthorFullName"]
        .agg(lambda x: x.value_counts().idxmax())
    )

    # Replace where AuthorFullName == AuthorName
    mask_fullname = df["AuthorFullName"] == df["AuthorName"]

    df.loc[mask_fullname, "AuthorFullName"] = (
        df.loc[mask_fullname, "AuthorName"].map(most_common_fullname)
    )

    # -----------------------------
    # 4. Strip final
    # -----------------------------
    df["AuthorName"] = df["AuthorName"].astype(str).str.strip()
    df["AuthorFullName"] = df["AuthorFullName"].astype(str).str.strip()

    return df
