
import os
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

load_dotenv()

DB_HOST = os.getenv("DB_HOST")
DB_PORT = os.getenv("DB_PORT")
DB_USER = os.getenv("DB_USER")
DB_PASSWORD = os.getenv("DB_PASSWORD")

RAW_DATABASE = os.getenv("RAW_DATABASE")
STAGING_DATABASE = os.getenv("STAGING_DATABASE")


def get_engine(database_name):

    connection_url = (
        f"mysql+pymysql://{DB_USER}:{DB_PASSWORD}"
        f"@{DB_HOST}:{DB_PORT}/{database_name}"
    )

    return create_engine(connection_url)


def test_connection():

    for database in [RAW_DATABASE, STAGING_DATABASE]:

        engine = get_engine(database)

        with engine.connect() as connection:
            result = connection.execute(text("SELECT DATABASE()"))
            print("Connected successfully:", result.scalar())


if __name__ == "__main__":
    test_connection()
