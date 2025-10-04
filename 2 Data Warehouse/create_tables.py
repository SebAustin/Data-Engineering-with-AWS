import configparser
import psycopg2
import logging
from sql_queries import create_table_queries, drop_table_queries

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


def drop_tables(cur, conn):
    """
    Drop all tables if they exist to start fresh.
    
    Args:
        cur: Database cursor
        conn: Database connection
    """
    logger.info("Dropping existing tables...")
    for query in drop_table_queries:
        try:
            cur.execute(query)
            conn.commit()
            logger.info(f"Successfully executed: {query[:50]}...")
        except psycopg2.Error as e:
            logger.error(f"Error dropping table: {e}")
            raise


def create_tables(cur, conn):
    """
    Create all required tables for the data warehouse.
    
    Args:
        cur: Database cursor
        conn: Database connection
    """
    logger.info("Creating new tables...")
    for query in create_table_queries:
        try:
            cur.execute(query)
            conn.commit()
            logger.info(f"Successfully executed: {query[:50]}...")
        except psycopg2.Error as e:
            logger.error(f"Error creating table: {e}")
            raise


def main():
    """
    Main function to set up the database schema.
    Connects to Redshift, drops existing tables, and creates new ones.
    """
    try:
        # Load configuration
        config = configparser.ConfigParser()
        config.read('dwh.cfg')
        
        logger.info("Connecting to Redshift cluster...")
        conn = psycopg2.connect("host={} dbname={} user={} password={} port={}".format(*config['CLUSTER'].values()))
        cur = conn.cursor()
        
        logger.info("Connected successfully!")
        
        # Drop and create tables
        drop_tables(cur, conn)
        create_tables(cur, conn)
        
        logger.info("Database setup completed successfully!")
        
    except Exception as e:
        logger.error(f"Error in main: {e}")
        raise
    finally:
        if 'conn' in locals():
            conn.close()
            logger.info("Database connection closed.")


if __name__ == "__main__":
    main()