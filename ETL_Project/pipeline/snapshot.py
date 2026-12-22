
import json
import pandas as pd
from sqlalchemy import text

from pipeline.db_connection import get_engine, RAW_DATABASE
from pipeline.compare import prepare_dataframe, row_to_dict


def get_current_snapshot(dataset_name):
    """Retrieve the latest successful snapshot for a dataset."""

    engine = get_engine(RAW_DATABASE)

    try:
        with engine.connect() as connection:

            snapshot_id = connection.execute(
                text("""
                    SELECT snapshot_id
                    FROM etl_snapshot_metadata
                    WHERE dataset_name = :dataset
                      AND is_current = 1
                      AND status = 'success'
                    ORDER BY snapshot_id DESC
                    LIMIT 1
                """),
                {"dataset": dataset_name}
            ).scalar()

            if snapshot_id is None:
                return None

            rows = connection.execute(
                text("""
                    SELECT row_data
                    FROM etl_snapshot_data
                    WHERE snapshot_id = :snapshot_id
                    ORDER BY record_key
                """),
                {"snapshot_id": snapshot_id}
            ).fetchall()

            records = [json.loads(row[0]) for row in rows]

            return pd.DataFrame(records)

    finally:
        engine.dispose()


def save_snapshot(
    dataset_name,
    filename,
    file_hash,
    dataframe,
    key_columns=None
):
    """
    Store a complete dataset snapshot.

    Generated row numbers are used instead of business keys.
    This supports datasets without primary keys and duplicate IDs.

    Retain only one snapshot per dataset.
    """

    df = prepare_dataframe(dataframe.copy())

    engine = get_engine(RAW_DATABASE)

    try:
        with engine.begin() as connection:

            # Create a new snapshot metadata record.
            snapshot_id = connection.execute(
                text("""
                    INSERT INTO etl_snapshot_metadata
                    (dataset_name, filename, file_hash, status,
                     is_current, row_count)
                    VALUES (:dataset, :filename, :file_hash,
                            'processing', 0, :row_count)
                """),
                {
                    "dataset": dataset_name,
                    "filename": filename,
                    "file_hash": file_hash,
                    "row_count": len(df)
                }
            ).lastrowid

            # Store every row using an automatically generated key.
            for row_number, (_, row) in enumerate(df.iterrows(), start=1):

                record = row_to_dict(row)

                connection.execute(
                    text("""
                        INSERT INTO etl_snapshot_data
                        (snapshot_id, record_key, row_data)
                        VALUES (:snapshot_id, :record_key, :row_data)
                    """),
                    {
                        "snapshot_id": snapshot_id,
                        "record_key": str(row_number),
                        "row_data": json.dumps(record, default=str)
                    }
                )

            # Mark the new snapshot as current.
            connection.execute(
                text("""
                    UPDATE etl_snapshot_metadata
                    SET is_current = 0
                    WHERE dataset_name = :dataset
                """),
                {"dataset": dataset_name}
            )

            connection.execute(
                text("""
                    UPDATE etl_snapshot_metadata
                    SET status = 'success', is_current = 1
                    WHERE snapshot_id = :snapshot_id
                """),
                {"snapshot_id": snapshot_id}
            )

            # Delete older snapshots for this dataset.
            old_ids = connection.execute(
                text("""
                    SELECT snapshot_id
                    FROM etl_snapshot_metadata
                    WHERE dataset_name = :dataset
                      AND snapshot_id != :snapshot_id
                """),
                {
                    "dataset": dataset_name,
                    "snapshot_id": snapshot_id
                }
            ).scalars().all()

            for old_id in old_ids:

                connection.execute(
                    text("""
                        DELETE FROM etl_snapshot_data
                        WHERE snapshot_id = :old_id
                    """),
                    {"old_id": old_id}
                )

                connection.execute(
                    text("""
                        DELETE FROM etl_snapshot_metadata
                        WHERE snapshot_id = :old_id
                    """),
                    {"old_id": old_id}
                )

        print(f"Snapshot saved successfully: {dataset_name}")
        print("Snapshot ID:", snapshot_id)
        print("Rows:", len(df))

        return snapshot_id

    finally:
        engine.dispose()

