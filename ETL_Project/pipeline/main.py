
import re
from pathlib import Path

from sqlalchemy import text

from pipeline.extract import extract_all
from pipeline.transform import transform_dataframe
from pipeline.load import create_table_name, load_to_staging
from pipeline.snapshot import save_snapshot
from pipeline.rollback import backup_staging_table

from pipeline.tracker import (
    calculate_file_hash,
    register_file,
    mark_file_success,
    mark_file_failed,
    create_tracking_table
)

from pipeline.db_connection import get_engine, RAW_DATABASE


RAW_FOLDER = Path("/home/rohit/Downloads/Raw")


def get_dataset_version(filename):
    """
    Identify logical dataset and numeric version.

    Ram.csv       -> ram, 0
    Ram_1.csv     -> ram, 1
    Ram_2.csv     -> ram, 2
    """

    stem = Path(filename).stem

    match = re.match(r"^(.*?)(?:_(\d+))?$", stem)

    if not match or not match.group(1):
        raise ValueError(f"Invalid dataset filename: {filename}")

    base_name = match.group(1)
    version = int(match.group(2) or 0)

    dataset_name = create_table_name(base_name)

    return dataset_name, version


def select_latest_files(extracted_data):
    """
    Select the highest available version of each dataset.
    """

    latest_files = {}

    for filename, dataframe in extracted_data.items():

        dataset_name, version = get_dataset_version(filename)

        if dataset_name not in latest_files:
            latest_files[dataset_name] = (
                version, filename, dataframe
            )

        elif version > latest_files[dataset_name][0]:
            latest_files[dataset_name] = (
                version, filename, dataframe
            )

        elif version == latest_files[dataset_name][0]:
            raise ValueError(
                f"Two files have the same version for dataset "
                f"'{dataset_name}'. Check the filenames."
            )

    return latest_files


def get_current_snapshot_source(dataset_name):
    """
    Return the filename and hash currently represented
    by the active MariaDB snapshot.
    """

    engine = get_engine(RAW_DATABASE)

    try:
        with engine.connect() as conn:

            result = conn.execute(
                text("""
                    SELECT filename, file_hash
                    FROM etl_snapshot_metadata
                    WHERE dataset_name = :dataset_name
                      AND status = 'success'
                      AND is_current = 1
                    ORDER BY snapshot_id DESC
                    LIMIT 1
                """),
                {"dataset_name": dataset_name}
            )

            row = result.mappings().first()

            if row is None:
                return None

            return row["filename"], row["file_hash"]

    finally:
        engine.dispose()


def process_file(dataset_name, filename, original_df):

    file_path = RAW_FOLDER / filename
    file_hash = calculate_file_hash(str(file_path))

    # Check what is currently loaded in MariaDB.
    current_snapshot = get_current_snapshot_source(dataset_name)

    # Skip only if this exact file is already the current snapshot.
    if current_snapshot == (filename, file_hash):

        print("\nThis file is already the current database version.")
        print("Skipping:", filename)

        return

    print("\n======================================")
    print("Dataset:", dataset_name)
    print("Selected file:", filename)
    print("======================================")

    # Register the file, even if it was processed previously.
    register_file(filename, file_hash)

    try:

        # Step 1: Clean incoming data.
        print("\nCleaning incoming data...")

        cleaned_df = transform_dataframe(original_df.copy())

        print("Original rows:", len(original_df))
        print("Cleaned rows:", len(cleaned_df))

        # Step 2: Back up the currently loaded Staging data.
        print("\nSaving previous Staging data...")

        backup_staging_table(dataset_name)

        # Step 3: Replace Staging with selected file.
        print("\nLoading selected dataset into Staging...")

        load_to_staging(cleaned_df, dataset_name)

        # Step 4: Save the new active snapshot.
        print("\nSaving snapshot...")

        snapshot_id = save_snapshot(
            dataset_name,
            filename,
            file_hash,
            cleaned_df
        )

        # Step 5: Mark successful.
        mark_file_success(filename, file_hash)

        print("\nSuccessfully completed:", filename)
        print("Dataset:", dataset_name)
        print("Snapshot ID:", snapshot_id)

    except Exception as error:

        mark_file_failed(filename, file_hash, str(error))

        print("\nPipeline failed:", filename)
        print("Reason:", error)

        raise


def run_pipeline():

    print("\n========== SNAPSHOT CDC PIPELINE STARTED ==========\n")

    create_tracking_table()

    # Read currently available CSV files.
    extracted_data = extract_all()

    if not extracted_data:
        print("No CSV files found.")
        print("Existing database data will remain unchanged.")
        return

    # Select the latest available version.
    latest_files = select_latest_files(extracted_data)

    print("\nLatest datasets selected:")

    for dataset_name, (version, filename, _) in latest_files.items():

        print(
            f"{dataset_name}: {filename} "
            f"(version {version})"
        )

    # Compare each selected file against the active snapshot.
    for dataset_name, (_, filename, dataframe) in latest_files.items():

        process_file(
            dataset_name,
            filename,
            dataframe
        )

    print("\n========== PIPELINE FINISHED ==========")


if __name__ == "__main__":
    run_pipeline()

