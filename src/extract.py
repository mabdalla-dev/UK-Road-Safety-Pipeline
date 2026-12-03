from io import BytesIO
from pathlib import Path

import pandas as pd


def _read_csv(source) -> pd.DataFrame:
    """Read a STATS19 CSV while preserving collision IDs as strings."""

    return pd.read_csv(
        source,
        dtype={"collision_index": "string"},
        low_memory=False,
    )


def extract_csv(file_path: str | Path) -> pd.DataFrame:

    path = Path(file_path)

    if not path.exists():
        raise FileNotFoundError(f"File not found: {path}")

    if path.suffix.lower() != ".csv":
        raise ValueError("The provided file must be a CSV")

    return _read_csv(path)


def extract_adls_csv(filesystem_client, file_path: str) -> pd.DataFrame:
    """
    Download a CSV from Azure Data Lake Storage Gen2
    and return it as a Pandas DataFrame.
    """

    file_client = filesystem_client.get_file_client(file_path)

    downloader = file_client.download_file()

    file_data = downloader.readall()

    return _read_csv(BytesIO(file_data))
