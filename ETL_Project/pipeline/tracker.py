
import hashlib
from sqlalchemy import text

from pipeline.db_connection import get_engine, RAW_DATABASE


def calculate_file_hash(file_path):
    """Calculate SHA256 fingerprint of a CSV file."""

    sha256 = hashlib.sha256()

    with open(file_path, "rb") as file:
        for chunk in iter(lambda: file.read(4096), b""):
            sha256.update(chunk)

    return sha256.hexdigest()


def create_tracking_table():
    """Create tracking table if it does not exist."""

    engine = get_engine(RAW_DATABASE)

    try:
        with engine.begin() as connection:
            connection.execute(text("""
                CREATE TABLE IF NOT EXISTS etl_file_log (
                    id BIGINT AUTO_INCREMENT PRIMARY KEY,
                    filename VARCHAR(255) NOT NULL,
                    file_hash CHAR(64) NOT NULL,
                    status VARCHAR(20) NOT NULL DEFAULT 'pending',
                    processed_at DATETIME NULL,
                    error_message TEXT NULL,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    UNIQUE KEY uq_filename_hash (filename, file_hash)
                )
            """))

        print("Tracking table is ready: raw.etl_file_log")

    finally:
        engine.dispose()


def is_file_processed(filename, file_hash):
    """Check whether this exact file version was successful."""

    engine = get_engine(RAW_DATABASE)

    try:
        with engine.connect() as connection:
            result = connection.execute(
                text("""
                    SELECT status
                    FROM etl_file_log
                    WHERE filename = :filename
                    AND file_hash = :file_hash
                    AND status = 'success'
                    LIMIT 1
                """),
                {"filename": filename, "file_hash": file_hash}
            )

            return result.first() is not None

    finally:
        engine.dispose()


def register_file(filename, file_hash):
    """Register a new or retrying file as pending."""

    engine = get_engine(RAW_DATABASE)

    try:
        with engine.begin() as connection:
            connection.execute(
                text("""
                    INSERT INTO etl_file_log
                    (filename, file_hash, status, error_message)
                    VALUES (:filename, :file_hash, 'pending', NULL)
                    ON DUPLICATE KEY UPDATE
                    status = 'pending',
                    error_message = NULL
                """),
                {"filename": filename, "file_hash": file_hash}
            )

    finally:
        engine.dispose()


def mark_file_success(filename, file_hash):
    """Mark a file as successfully processed."""

    engine = get_engine(RAW_DATABASE)

    try:
        with engine.begin() as connection:
            result = connection.execute(
                text("""
                    UPDATE etl_file_log
                    SET status = 'success',
                        processed_at = NOW(),
                        error_message = NULL
                    WHERE filename = :filename
                    AND file_hash = :file_hash
                """),
                {"filename": filename, "file_hash": file_hash}
            )

            if result.rowcount == 0:
                raise ValueError("File tracking record not found.")

    finally:
        engine.dispose()


def mark_file_failed(filename, file_hash, error_message):
    """Record a processing failure."""

    engine = get_engine(RAW_DATABASE)

    try:
        with engine.begin() as connection:
            result = connection.execute(
                text("""
                    UPDATE etl_file_log
                    SET status = 'failed',
                        error_message = :error_message
                    WHERE filename = :filename
                    AND file_hash = :file_hash
                """),
                {
                    "filename": filename,
                    "file_hash": file_hash,
                    "error_message": str(error_message)[:60000]
                }
            )

            if result.rowcount == 0:
                raise ValueError("File tracking record not found.")

    finally:
        engine.dispose()


if __name__ == "__main__":
    create_tracking_table()

