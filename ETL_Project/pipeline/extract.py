
from pathlib import Path
import pandas as pd


# Location of your EXISTING Raw folder
RAW_FOLDER = Path("/home/rohit/Downloads/Raw")


def get_csv_files():

    """
    Find all CSV files inside the Raw folder.
    """

    if not RAW_FOLDER.exists():
        raise FileNotFoundError(
            f"Raw folder not found: {RAW_FOLDER}"
        )

    csv_files = list(RAW_FOLDER.glob("*.csv"))

    return csv_files


def extract_csv(file_path):

    """
    Read one CSV file using Pandas.
    """

    print(f"Reading file: {file_path.name}")

    df = pd.read_csv(file_path)

    print("Extraction successful!")
    print("Rows:", len(df))
    print("Columns:", len(df.columns))
    print("Column names:", list(df.columns))

    return df


def extract_all():

    """
    Find and extract every CSV file.
    """

    csv_files = get_csv_files()

    if not csv_files:
        print("No CSV files found in Raw folder.")
        return {}

    extracted_data = {}

    for file_path in csv_files:

        df = extract_csv(file_path)

        extracted_data[file_path.name] = df

    return extracted_data


if __name__ == "__main__":

    data = extract_all()

    print("\nExtraction completed.")
    print("Total files extracted:", len(data))
