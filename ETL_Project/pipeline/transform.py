
import re
import pandas as pd


def clean_column_names(df):
    """
    Standardize column names.
    Example: Order ID -> order_id
    """

    df = df.copy()

    new_columns = []

    for column in df.columns:
        name = str(column).strip().lower()
        name = re.sub(r"[^a-z0-9]+", "_", name)
        name = name.strip("_")
        new_columns.append(name)

    # Prevent two columns from accidentally getting the same name
    if len(new_columns) != len(set(new_columns)):
        raise ValueError(
            "Duplicate column names found after standardization."
        )

    df.columns = new_columns

    return df


def trim_text_values(df):
    """
    Remove unnecessary spaces from text values.
    """

    df = df.copy()

    text_columns = df.select_dtypes(
        include=["object", "string"]
    ).columns

    for column in text_columns:
        df[column] = df[column].map(
            lambda value: value.strip()
            if isinstance(value, str)
            else value
        )

    return df


def remove_exact_duplicates(df):
    """
    Remove rows that are completely identical.
    """

    before = len(df)

    df = df.drop_duplicates().copy()

    removed = before - len(df)

    print("Exact duplicate rows removed:", removed)

    return df


def check_missing_values(df):
    """
    Report missing values without deleting or filling them.
    """

    missing = df.isnull().sum()

    print("\nMissing values by column:")

    print(missing[missing > 0])

    if missing.sum() == 0:
        print("No missing values found.")

    return df


def transform_dataframe(df):

    """
    Apply all approved basic cleaning operations.
    """

    print("\nStarting transformation...")

    original_rows = len(df)

    df = clean_column_names(df)

    df = trim_text_values(df)

    df = remove_exact_duplicates(df)

    df = check_missing_values(df)

    print("\nTransformation completed.")
    print("Original rows:", original_rows)
    print("Cleaned rows:", len(df))
    print("Columns:", list(df.columns))

    return df
