import os
import glob
import polars as pl
from clickhouse_driver import Client
from dotenv import load_dotenv
import click
from rich.console import Console
from rich.table import Table

load_dotenv()


def get_client():
    """Establishes a connection to ClickHouse and returns a client object."""
    host = os.environ.get("CLICKHOUSE_HOST", "localhost")
    user = os.environ.get("CLICKHOUSE_USER", "default")
    password = os.environ.get("CLICKHOUSE_PASSWORD", "")
    database = os.environ.get("CLICKHOUSE_DB", "default")
    port = int(os.environ.get("CLICKHOUSE_PORT", 9000))
    try:
        client = Client(host=host, user=user, password=password, database=database, port=port)
        return client
    except Exception as e:
        click.echo(f"Failed to connect to ClickHouse: {e}", err=True)
        return None

@click.group()
def cli():
    """A CLI for loading data and getting recommendations from ClickHouse."""
    pass

@cli.command('load-data')
def load_data():
    """
    Creates the event table and loads data from CSV files in the 'data/' directory.
    """
    client = get_client()
    if not client:
        return

    try:
        print("Successfully connected to ClickHouse!")

        table_name = "event"
        print(f"Dropping table '{table_name}' if it exists...")
        client.execute(f'DROP TABLE IF EXISTS {table_name}')

        print(f"Creating table '{table_name}' with an optimal schema...")
        client.execute(f'''
            CREATE TABLE {table_name} (
                event_time      DateTime,
                event_type      LowCardinality(String),
                product_id      UInt64,
                category_id     UInt64,
                category_code   LowCardinality(Nullable(String)),
                brand           LowCardinality(Nullable(String)),
                price           Float32,
                user_id         UInt64,
                user_session    Nullable(UUID)
            ) ENGINE = MergeTree()
            ORDER BY (event_time, product_id, user_id)
        ''')

        print(f"Table '{table_name}' created successfully.")

        csv_files = glob.glob("data/*.csv")
        if not csv_files:
            print("No CSV files found in 'data/' directory.")
            return

        print(f"Found {len(csv_files)} CSV file(s) to insert.")

        total_rows_inserted = 0
        for file_path in csv_files:
            print(f"Processing and inserting data from: {file_path}")
            reader = pl.read_csv_batched(file_path, batch_size=50000)

            while True:
                batches = reader.next_batches(1)
                if not batches:
                    break

                batch_df = batches[0]
                processed_batch = batch_df.with_columns(
                    pl.col("event_time").str.strip_chars_end(" UTC").str.to_datetime("%Y-%m-%d %H:%M:%S"),
                    pl.when(pl.col("category_code") == "").then(None).otherwise(pl.col("category_code")).alias("category_code"),
                    pl.when(pl.col("brand") == "").then(None).otherwise(pl.col("brand")).alias("brand"),
                    pl.when(pl.col("user_session") == "").then(None).otherwise(pl.col("user_session")).alias("user_session")
                )
                
                client.execute(f'INSERT INTO {table_name} VALUES', processed_batch.rows())
                total_rows_inserted += len(processed_batch)
                print(f"Inserted {len(processed_batch)} rows. Total inserted so far: {total_rows_inserted}")
        
        print("\nData insertion complete.")

        # Verify that data was inserted
        count = client.execute(f'SELECT count() FROM {table_name}')[0][0]
        if count == total_rows_inserted:
            print(f"Verification successful: Table '{table_name}' contains {count} rows.")
        else:
            click.echo(f"Verification failed: Mismatch in row count. Inserted {total_rows_inserted} rows, but table '{table_name}' contains {count} rows.", err=True)

    except Exception as e:
        click.echo(f"An error occurred during data loading: {e}", err=True)


@cli.command('cross-sell')
@click.option('--user-id', required=True, type=int, help='The ID of the user to get recommendations for.')
@click.option('--time', required=True, type=str, help="The reference time for recommendations (e.g., '2019-11-01 00:00:00').")
def cross_sell(user_id, time):
    """Recommends products frequently purchased with a user's last viewed item."""
    client = get_client()
    if not client:
        return

    query = """
        WITH
            target_product_id AS (
                SELECT product_id
                FROM event
                WHERE user_id = %(user_id)s AND event_type = 'view' AND event_time < %(point_in_time)s
                ORDER BY event_time DESC
                LIMIT 1
            ),
            sessions_with_target_product AS (
                SELECT DISTINCT user_session
                FROM event
                WHERE product_id = (SELECT product_id FROM target_product_id)
                  AND event_type = 'purchase'
                  AND event_time < %(point_in_time)s
                  AND user_session IS NOT NULL
            )
        SELECT
            product_id,
            any(category_code),
            any(brand),
            count() AS co_purchase_count
        FROM event
        WHERE user_session IN (SELECT user_session FROM sessions_with_target_product)
          AND event_type = 'purchase'
          AND event_time < %(point_in_time)s
          AND product_id != (SELECT product_id FROM target_product_id)
        GROUP BY product_id
        ORDER BY co_purchase_count DESC
        LIMIT 10;
    """
    params = {'user_id': user_id, 'point_in_time': time}
    try:
        click.echo(f"Getting cross-sell recommendations for user {user_id}...")
        results = client.execute(query, params)
        if results:
            console = Console()
            table = Table(title=f"Top 10 Cross-Sell Recommendations for User {user_id}")
            table.add_column("Product ID", justify="right", style="cyan", no_wrap=True)
            table.add_column("Category", style="magenta")
            table.add_column("Brand", style="green")
            table.add_column("Co-purchase Count", justify="right", style="yellow")

            for row in results:
                table.add_row(str(row[0]), str(row[1]), str(row[2]), str(row[3]))
            
            console.print(table)
        else:
            click.echo("No cross-sell recommendations found.")
    except Exception as e:
        click.echo(f"An error occurred while fetching recommendations: {e}", err=True)


@cli.command('alternatives')
@click.option('--user-id', required=True, type=int, help='The ID of the user to get recommendations for.')
@click.option('--time', required=True, type=str, help="The reference time for recommendations (e.g., '2019-11-01 00:00:00').")
def alternatives(user_id, time):
    """Recommends alternative products from the same category and price range."""
    client = get_client()
    if not client:
        return

    query = """
        WITH
            last_viewed_product AS (
                SELECT
                    product_id,
                    category_id,
                    price
                FROM event
                WHERE user_id = %(user_id)s AND event_type = 'view' AND event_time < %(point_in_time)s
                ORDER BY event_time DESC
                LIMIT 1
            )
        SELECT
            product_id,
            any(category_code),
            any(brand),
            count() AS popularity_score
        FROM event
        WHERE category_id = (SELECT category_id FROM last_viewed_product)
          AND event_type = 'view'
          AND event_time < %(point_in_time)s
          AND product_id != (SELECT product_id FROM last_viewed_product)
          AND price BETWEEN (SELECT price FROM last_viewed_product) * 0.8 AND (SELECT price FROM last_viewed_product) * 1.2
        GROUP BY product_id
        ORDER BY popularity_score DESC
        LIMIT 10;
    """
    params = {'user_id': user_id, 'point_in_time': time}
    try:
        click.echo(f"Getting alternative recommendations for user {user_id}...")
        results = client.execute(query, params)
        if results:
            console = Console()
            table = Table(title=f"Top 10 Alternative Recommendations for User {user_id}")
            table.add_column("Product ID", justify="right", style="cyan", no_wrap=True)
            table.add_column("Category", style="magenta")
            table.add_column("Brand", style="green")
            table.add_column("Popularity Score", justify="right", style="yellow")

            for row in results:
                table.add_row(str(row[0]), str(row[1]), str(row[2]), str(row[3]))

            console.print(table)
        else:
            click.echo("No alternative recommendations found.")
    except Exception as e:
        click.echo(f"An error occurred while fetching recommendations: {e}", err=True)


@cli.command('discovery')
@click.option('--user-id', required=True, type=int, help='The ID of the user to get recommendations for.')
@click.option('--time', required=True, type=str, help="The reference time for recommendations (e.g., '2019-11-01 00:00:00').")
def discovery(user_id, time):
    """Recommends products based on behavior of similar users."""
    client = get_client()
    if not client:
        return

    query = """
        WITH
            target_user_views AS (
                SELECT DISTINCT product_id
                FROM event
                WHERE user_id = %(user_id)s
                  AND event_type = 'view'
                  AND event_time < %(point_in_time)s
            ),
            similar_users AS (
                SELECT DISTINCT user_id
                FROM event
                WHERE product_id IN (SELECT product_id FROM target_user_views)
                  AND user_id != %(user_id)s
                  AND event_type = 'view'
                  AND event_time < %(point_in_time)s
                LIMIT 1000
            )
        SELECT
            product_id,
            any(category_code),
            any(brand),
            count(DISTINCT user_id) AS recommendation_score
        FROM event
        WHERE user_id IN (SELECT user_id FROM similar_users)
          AND event_type = 'view'
          AND product_id NOT IN (SELECT product_id FROM target_user_views)
          AND event_time < %(point_in_time)s
        GROUP BY product_id
        ORDER BY recommendation_score DESC
        LIMIT 10;
    """
    params = {'user_id': user_id, 'point_in_time': time}
    try:
        click.echo(f"Getting discovery recommendations for user {user_id}...")
        results = client.execute(query, params)
        if results:
            console = Console()
            table = Table(title=f"Top 10 Discovery Recommendations for User {user_id}")
            table.add_column("Product ID", justify="right", style="cyan", no_wrap=True)
            table.add_column("Category", style="magenta")
            table.add_column("Brand", style="green")
            table.add_column("Recommendation Score", justify="right", style="yellow")

            for row in results:
                table.add_row(str(row[0]), str(row[1]), str(row[2]), str(row[3]))

            console.print(table)
        else:
            click.echo("No discovery recommendations found.")
    except Exception as e:
        click.echo(f"An error occurred while fetching recommendations: {e}", err=True)


if __name__ == "__main__":
    cli()
