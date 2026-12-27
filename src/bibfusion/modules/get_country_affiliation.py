import os

import pandas as pd

from .countries import get_finder

AFFILIATION_PLACEHOLDER = "NO AFFILIATION"
COUNTRY_PLACEHOLDER = "NO COUNTRY"


def fill_missing_affiliations(df: pd.DataFrame) -> pd.DataFrame:
    """
    Fill NaN or blank Affiliations with a consistent placeholder.

    Args:
        df: DataFrame containing an 'Affiliation' column.
    Returns:
        DataFrame with missing or blank affiliations replaced.
    """
    df = df.copy()
    df['Affiliation'] = (
        df['Affiliation']
        .fillna(AFFILIATION_PLACEHOLDER)
        .replace(r'^\s*$', AFFILIATION_PLACEHOLDER, regex=True)
    )
    return df


def extract_countries(df: pd.DataFrame, country_codes_file: str = None) -> pd.DataFrame:
    """
    Add 'Country' with the country of each 'Affiliation', named as in the country file, or
    'NO COUNTRY'. An author with several affiliations gets each country once, separated by '; '.
    Without a country file, the one included in the package is used.
    """
    if country_codes_file and not os.path.exists(country_codes_file):
        raise FileNotFoundError(f"Country codes file not found: {country_codes_file}")
    finder = get_finder(str(country_codes_file) if country_codes_file else None)

    def countries(cell):
        if not isinstance(cell, str) or cell.strip().upper() == AFFILIATION_PLACEHOLDER:
            return COUNTRY_PLACEHOLDER
        found = [c for c in map(finder.find, cell.split(';')) if c]
        return '; '.join(dict.fromkeys(found)) or COUNTRY_PLACEHOLDER

    df = df.copy()
    df['Country'] = df['Affiliation'].apply(countries)
    return df
