from src.extract import extract_csv
import pytest


def test_extract_csv_reads_valid_file(tmp_path):

    # Create a temporary CSV file
    csv_file = tmp_path / "collisions.csv"

    csv_file.write_text(
        "collision_index,collision_year\n00123,2025\n00456,2025\n", encoding="utf-8"
    )

    # Execute the extraction function
    df = extract_csv(csv_file)

    # Verify the results
    assert len(df) == 2

    assert "collision_index" in df.columns

    assert df.loc[0, "collision_index"] == "00123"


def test_extract_csv_missing_file(tmp_path):

    missing_file = tmp_path / "missing.csv"

    with pytest.raises(FileNotFoundError):
        extract_csv(missing_file)


def test_extract_csv_invalid_extension(tmp_path):

    invalid_file = tmp_path / "collisions.txt"

    invalid_file.write_text("This is not a CSV file", encoding="utf-8")

    with pytest.raises(ValueError):
        extract_csv(invalid_file)


class FakeDownloader:

    def __init__(self, content):
        self.content = content

    def readall(self):
        return self.content


class FakeFileClient:

    def __init__(self, content):
        self.content = content

    def download_file(self):
        return FakeDownloader(self.content)


class FakeFilesystemClient:

    def __init__(self, content):
        self.content = content
        self.requested_path = None

    def get_file_client(self, file_path):

        self.requested_path = file_path

        return FakeFileClient(self.content)


def test_extract_adls_csv_preserves_collision_index_as_string():

    from src.extract import extract_adls_csv

    csv_content = b"collision_index,collision_year\n" b"00123,2025\n" b"00456,2025\n"

    filesystem_client = FakeFilesystemClient(csv_content)

    df = extract_adls_csv(
        filesystem_client,
        "Bronze/accidents/collisions_2025.csv",
    )

    assert filesystem_client.requested_path == ("Bronze/accidents/collisions_2025.csv")

    assert len(df) == 2

    assert df["collision_index"].tolist() == [
        "00123",
        "00456",
    ]
