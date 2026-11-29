
from src.database.connections import (
    get_mysql_engine,
    get_postgres_engine,
    test_connection
)

if __name__ == "__main__":
    print("Starting RetailPulse database connection tests...\n")

    mysql_engine = get_mysql_engine()
    postgres_engine = get_postgres_engine()

    test_connection(mysql_engine, "MySQL")
    test_connection(postgres_engine, "PostgreSQL")

    print("\nDatabase connection tests completed.")