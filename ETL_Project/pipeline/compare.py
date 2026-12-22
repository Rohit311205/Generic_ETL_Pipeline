import json
import pandas as pd

from pipeline.transform import (
    clean_column_names,
    trim_text_values,
    remove_exact_duplicates
)


def prepare_dataframe(df):
    """Standardize columns and remove exact duplicate rows."""
    df = clean_column_names(df)
    df = trim_text_values(df)
    df = remove_exact_duplicates(df)
    return df


def normalize_value(value):
    """Convert Pandas values into JSON-safe values."""
    if pd.isna(value):
        return None

    if hasattr(value, "isoformat"):
        return value.isoformat()

    if hasattr(value, "item"):
        return value.item()

    return value


def row_to_dict(row):
    return {
        str(column): normalize_value(value)
        for column, value in row.items()
    }


def make_record_key(row, key_columns):
    key_values = {
        column: normalize_value(row[column])
        for column in key_columns
    }
    return json.dumps(key_values, sort_keys=True, default=str)


def compare_dataframes(old_df, new_df, key_columns):
    """
    Compare two complete snapshots using primary/composite keys.
    Returns new, modified, unchanged and deleted records.
    """

    old_df = prepare_dataframe(old_df.copy())
    new_df = prepare_dataframe(new_df.copy())

    key_columns = [column.strip().lower() for column in key_columns]

    for column in key_columns:
        if column not in old_df.columns or column not in new_df.columns:
            raise ValueError(f"Key column not found: {column}")

    if old_df[key_columns].isnull().any().any():
        raise ValueError("Old snapshot contains missing key values.")

    if new_df[key_columns].isnull().any().any():
        raise ValueError("New snapshot contains missing key values.")

    old_df = old_df.reset_index(drop=True)
    new_df = new_df.reset_index(drop=True)

    old_records = {}
    new_records = {}

    for _, row in old_df.iterrows():
        record = row_to_dict(row)
        key = make_record_key(record, key_columns)

        if key in old_records:
            raise ValueError(f"Duplicate key in old snapshot: {key}")

        old_records[key] = record

    for _, row in new_df.iterrows():
        record = row_to_dict(row)
        key = make_record_key(record, key_columns)

        if key in new_records:
            raise ValueError(f"Duplicate key in new snapshot: {key}")

        new_records[key] = record

    old_keys = set(old_records)
    new_keys = set(new_records)

    added = []
    modified = []
    unchanged = []
    deleted = []

    for key in sorted(new_keys - old_keys):
        added.append({"key": key, "new_data": new_records[key]})

    for key in sorted(old_keys - new_keys):
        deleted.append({"key": key, "old_data": old_records[key]})

    for key in sorted(old_keys & new_keys):
        if old_records[key] == new_records[key]:
            unchanged.append({"key": key, "data": new_records[key]})
        else:
            modified.append({
                "key": key,
                "old_data": old_records[key],
                "new_data": new_records[key]
            })

    return {
        "new": added,
        "modified": modified,
        "unchanged": unchanged,
        "deleted": deleted
    }


if __name__ == "__main__":
    print("Snapshot comparison module is ready.")
