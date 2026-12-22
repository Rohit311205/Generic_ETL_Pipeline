
import json
import pandas as pd
from sqlalchemy import text, inspect

from pipeline.db_connection import get_engine, STAGING_DATABASE


def create_rollback_tables():
    """Create the rollback support tables if they do not exist."""

    engine = get_engine(STAGING_DATABASE)

    try:
        with engine.begin() as connection:

            connection.execute(text("""
                CREATE TABLE IF NOT EXISTS etl_rollback_metadata (
                    table_name VARCHAR(255) PRIMARY KEY,
                    row_count BIGINT NOT NULL,
                    available TINYINT(1) NOT NULL DEFAULT 1,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """))

            connection.execute(text("""
                CREATE TABLE IF NOT EXISTS etl_rollback_data (
                    table_name VARCHAR(255) NOT NULL,
                    row_number BIGINT NOT NULL,
                    row_data LONGTEXT NOT NULL,
                    PRIMARY KEY (table_name, row_number)
                )
            """))

        print("Rollback tables created/verified.")

    finally:
        engine.dispose()


def backup_staging_table(table_name):
    """
    Save the current Staging table as the one available rollback copy.

    If the Staging table does not exist, this is its first upload.
    No backup is needed.
    """

    if table_name in ("etl_rollback_metadata", "etl_rollback_data"):
        raise ValueError("Cannot back up a rollback support table.")

    create_rollback_tables()

    engine = get_engine(STAGING_DATABASE)

    try:
        inspector = inspect(engine)

        # First upload: there is no previous table to back up.
        if not inspector.has_table(table_name):
            print(
                f"No previous Staging table found: {table_name}. "
                "Skipping backup for first upload."
            )
            return False

        df = pd.read_sql_table(table_name, engine)

        records = []

        for _, row in df.iterrows():
            record = {}

            for column, value in row.items():

                if pd.isna(value):
                    record[column] = None

                elif hasattr(value, "isoformat"):
                    record[column] = value.isoformat()

                elif hasattr(value, "item"):
                    record[column] = value.item()

                else:
                    record[column] = value

            records.append(record)

        with engine.begin() as connection:

            # Remove the previous unused backup.
            connection.execute(
                text("""
                    DELETE FROM etl_rollback_data
                    WHERE table_name = :name
                """),
                {"name": table_name}
            )

            connection.execute(
                text("""
                    DELETE FROM etl_rollback_metadata
                    WHERE table_name = :name
                """),
                {"name": table_name}
            )

            for number, record in enumerate(records):

                connection.execute(
                    text("""
                        INSERT INTO etl_rollback_data
                        (table_name, row_number, row_data)
                        VALUES (:name, :number, :data)
                    """),
                    {
                        "name": table_name,
                        "number": number,
                        "data": json.dumps(record, default=str)
                    }
                )

            connection.execute(
                text("""
                    INSERT INTO etl_rollback_metadata
                    (table_name, row_count, available)
                    VALUES (:name, :count, 1)
                """),
                {
                    "name": table_name,
                    "count": len(records)
                }
            )

        print(
            f"Rollback copy saved: {table_name} "
            f"({len(records)} rows)"
        )

        return True

    finally:
        engine.dispose()


def restore_staging_table(table_name):
    """Restore the saved copy. A successful restore consumes it."""

    if table_name in ("etl_rollback_metadata", "etl_rollback_data"):
        raise ValueError("Cannot restore a rollback support table.")

    create_rollback_tables()

    engine = get_engine(STAGING_DATABASE)

    try:
        inspector = inspect(engine)

        if not inspector.has_table(table_name):
            raise ValueError(f"Staging table not found: {table_name}")

        with engine.connect() as connection:

            metadata = connection.execute(
                text("""
                    SELECT available
                    FROM etl_rollback_metadata
                    WHERE table_name = :name
                """),
                {"name": table_name}
            ).first()

            if metadata is None or metadata[0] != 1:
                raise ValueError("No unused rollback copy is available.")

            rows = connection.execute(
                text("""
                    SELECT row_data
                    FROM etl_rollback_data
                    WHERE table_name = :name
                    ORDER BY row_number
                """),
                {"name": table_name}
            ).fetchall()

        records = [json.loads(row[0]) for row in rows]
        df = pd.DataFrame(records)

        quoted_table = engine.dialect.identifier_preparer.quote(table_name)

        with engine.begin() as connection:

            connection.execute(
                text(f"DELETE FROM {quoted_table}")
            )

            if not df.empty:
                df.to_sql(
                    name=table_name,
                    con=connection,
                    if_exists="append",
                    index=False
                )

            connection.execute(
                text("""
                    UPDATE etl_rollback_metadata
                    SET available = 0
                    WHERE table_name = :name
                """),
                {"name": table_name}
            )

        print(f"Rollback completed: {table_name}")
        print("Restored rows:", len(df))
        print("This rollback copy has now been consumed.")

    finally:
        engine.dispose()

