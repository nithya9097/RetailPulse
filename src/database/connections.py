
import os
from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

# Load environment variables
load_dotenv()


def get_mysql_engine():
    user = os.getenv("MYSQL_USER")
    password = os.getenv("MYSQL_PASSWORD")
    host = os.getenv("MYSQL_HOST").strip().lstrip("@")
    port = int(os.getenv("MYSQL_PORT"))
    database = os.getenv("MYSQL_DATABASE")

    url = URL.create(
        drivername="mysql+pymysql",
        username=user,
        password=password,
        host=host,
        port=port,
        database=database,
        query={"charset": "utf8mb4"}
    )

    return create_engine(url)




def get_postgres_engine():
    user = os.getenv("POSTGRES_USER")
    password = os.getenv("POSTGRES_PASSWORD")
    host = os.getenv("POSTGRES_HOST").strip().lstrip("@")
    port = int(os.getenv("POSTGRES_PORT"))
    database = os.getenv("POSTGRES_DATABASE")

    url = URL.create(
        drivername="postgresql+psycopg2",
        username=user,
        password=password,
        host=host,
        port=port,
        database=database
    )

    return create_engine(url)



def test_connection(engine, database_name):
    """Test database connectivity."""

    try:
        with engine.connect() as connection:
            result = connection.execute(
                text("SELECT 1")
            )
            print(f"{database_name}: Connected successfully!")
            print("Test result:", result.scalar())

    except Exception as error:
        print(f"{database_name}: Connection failed!")
        print("Error:", error)