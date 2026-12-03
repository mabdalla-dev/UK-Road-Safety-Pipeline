from io import BytesIO

import pandas as pd


def upload_parquet_to_adls(
    filesystem_client,
    df: pd.DataFrame,
    destination_path: str,
) -> int:
    """
    Convert a Pandas DataFrame into Snappy-compressed
    Parquet and upload it to Azure Data Lake Storage.

    Returns the uploaded file size in bytes.
    """

    parquet_buffer = BytesIO()

    df.to_parquet(
        parquet_buffer,
        engine="pyarrow",
        compression="snappy",
        index=False,
        coerce_timestamps="us",
    )

    parquet_data = parquet_buffer.getvalue()

    file_client = filesystem_client.get_file_client(destination_path)

    file_client.upload_data(
        parquet_data,
        overwrite=True,
    )

    return len(parquet_data)
