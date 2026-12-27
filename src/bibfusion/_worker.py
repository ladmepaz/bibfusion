"""Child process of the GUI: reads the preprocessing_df arguments as JSON from stdin and runs it."""

import json
import sys

from .pipeline import preprocessing_df

if __name__ == "__main__":
    preprocessing_df(**json.load(sys.stdin))
