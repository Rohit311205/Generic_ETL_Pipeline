
import re
import pandas as pd
from sqlalchemy import inspect, MetaData, Table, delete

from pipeline.db_connection import (
    get_engine,
    RAW_DATABASE,
    STAGING_DATABASE
)


def create_table_name(filename):
    """
    Convert a CSV filename into a logical database table name.

    Examples:
        Ram.csv   -> ram
        Ram_1.csv -> ram_1

    Numeric version suffix handling will be done in main.py.
    """

    table_name = filename.rsplit(".", 1)[0].lower()
    table_name = re.sub(r"[^a-z0-9]+", "_", table_name)
    table_name = table_name.strip("_")

    if not table_name:
        raise ValueError("Invalid table name.")

    return table_name


def load_dataframe(df, database_name, table_name):
    """Insert into a new table only. Never overwrite an existing table."""

    engine = get_engine(database_name)

    try:
        inspector = inspect(engine)

        if inspector.has_table(table_name):
            raise ValueError(
                f"Table '{table_name}' already exists in {database_name}."
            )

        df.to_sql(
            name=table_name,
            con=engine,
            if_exists="fail",
            index=False,
            chunksize=1000
        )

        print(f"Successfully loaded into {database_name}.{table_name}")
        print("Rows loaded:", len(df))

    finally:
        engine.dispose()


def load_to_raw(original_df, filename):
    table_name = create_table_name(filename)
    load_dataframe(original_df, RAW_DATABASE, table_name)


def load_to_staging(cleaned_df, dataset_name):
    """
    Load a complete dataset into Staging.

    First upload:
        Create a new table.

    Later uploads:
        Validate columns, then replace all rows.

    The caller must create a rollback backup before replacing
    an existing table.
    """

    table_name = create_table_name(dataset_name)
    engine = get_engine(STAGING_DATABASE)

    try:
        inspector = inspect(engine)

        # FIRST UPLOAD: Create the table automatically.
        if not inspector.has_table(table_name):

            cleaned_df.to_sql(
                name=table_name,
                con=engine,
                if_exists="fail",
                index=False,
                chunksize=1000
            )

            print(f"New Staging table created: {table_name}")
            print("Rows loaded:", len(cleaned_df))
            return

        # EXISTING TABLE: Validate columns before changing data.
        existing_columns = [
            column["name"]
            for column in inspector.get_columns(table_name)
        ]

        incoming_columns = list(cleaned_df.columns)

        if existing_columns != incoming_columns:
            raise ValueError(
                f"Column mismatch for {table_name}. "
                f"Database: {existing_columns}; "
                f"Incoming: {incoming_columns}. "
                "Existing Staging data has not been changed."
            )

        metadata = MetaData()
        table = Table(table_name, metadata, autoload_with=engine)

        # Replace old rows and insert new rows in one transaction.
        with engine.begin() as connection:

            connection.execute(delete(table))

            if not cleaned_df.empty:
                cleaned_df.to_sql(
                    name=table_name,
                    con=connection,
                    if_exists="append",
                    index=False,
                    chunksize=1000
                )

        print(f"Staging table updated: {table_name}")
        print("Rows now present:", len(cleaned_df))

    finally:
        engine.dispose()

