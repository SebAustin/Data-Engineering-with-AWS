import configparser
import psycopg2
import logging
import time
from sql_queries import copy_table_queries, insert_table_queries, analytical_queries

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


def load_staging_tables(cur, conn):
    """
    Load data from S3 into staging tables with detailed progress monitoring.
    
    Args:
        cur: Database cursor
        conn: Database connection
    """
    logger.info("=" * 80)
    logger.info("🚀 STARTING DATA LOADING FROM S3")
    logger.info("=" * 80)
    
    # Set session parameters for better performance
    logger.info("⚙️  Applying performance optimizations...")
    performance_settings = [
        "SET work_mem = '256MB'",
        "SET maintenance_work_mem = '256MB'",
        "SET checkpoint_segments = 32",
        "SET wal_buffers = '16MB'"
    ]
    
    for setting in performance_settings:
        try:
            cur.execute(setting)
            conn.commit()
            logger.debug(f"✅ Applied: {setting}")
        except psycopg2.Error as e:
            logger.warning(f"⚠️  Could not set performance parameter: {e}")
            # Rollback to clear any failed transaction
            conn.rollback()
    
    # Load each staging table with detailed progress
    table_details = [
        {
            "name": "staging_events",
            "description": "User activity logs and song play events",
            "source": "s3://udacity-dend/log-data",
            "format": "JSON with JSONPath mapping"
        },
        {
            "name": "staging_songs", 
            "description": "Music catalog and song metadata",
            "source": "s3://udacity-dend/song-data",
            "format": "JSON (auto-detected)"
        }
    ]
    
    for i, query in enumerate(copy_table_queries):
        table_info = table_details[i]
        table_name = table_info["name"]
        
        try:
            logger.info("")
            logger.info("─" * 60)
            logger.info(f"📊 LOADING TABLE {i+1}/{len(copy_table_queries)}: {table_name.upper()}")
            logger.info("─" * 60)
            logger.info(f"📝 Description: {table_info['description']}")
            logger.info(f"🌐 Source: {table_info['source']}")
            logger.info(f"📄 Format: {table_info['format']}")
            logger.info(f"⏰ Started at: {time.strftime('%Y-%m-%d %H:%M:%S')}")
            logger.info("")
            logger.info("⏳ Loading data from S3... This may take several minutes...")
            
            start_time = time.time()
            
            # Execute the COPY command with proper error handling
            try:
                cur.execute(query)
                conn.commit()
            except psycopg2.Error as e:
                logger.error(f"❌ COPY command failed: {e}")
                conn.rollback()
                raise
            
            elapsed_time = time.time() - start_time
            minutes, seconds = divmod(elapsed_time, 60)
            
            logger.info("")
            logger.info("✅ LOADING COMPLETED!")
            logger.info(f"⏱️  Duration: {int(minutes)}m {seconds:.1f}s")
            logger.info(f"📈 Rate: {elapsed_time:.2f} seconds total")
            
            # Get record count after loading
            try:
                cur.execute(f"SELECT COUNT(*) FROM {table_name}")
                record_count = cur.fetchone()[0]
                logger.info(f"📊 Records loaded: {record_count:,}")
                if record_count > 0:
                    records_per_second = record_count / elapsed_time
                    logger.info(f"🚀 Loading rate: {records_per_second:,.0f} records/second")
            except psycopg2.Error as e:
                logger.warning(f"Could not get record count: {e}")
                conn.rollback()
            
            logger.info("─" * 60)
            
        except psycopg2.Error as e:
            logger.error("")
            logger.error("❌ LOADING FAILED!")
            logger.error(f"Error loading {table_name}: {e}")
            logger.error("─" * 60)
            # Rollback the failed transaction
            conn.rollback()
            raise
    
    logger.info("")
    logger.info("🎉 ALL STAGING TABLES LOADED SUCCESSFULLY!")
    logger.info("=" * 80)


def insert_tables(cur, conn):
    """
    Insert data from staging tables into fact and dimension tables.
    
    Args:
        cur: Database cursor
        conn: Database connection
    """
    logger.info("Inserting data into fact and dimension tables...")
    for i, query in enumerate(insert_table_queries):
        try:
            logger.info(f"Inserting into table {i+1}/{len(insert_table_queries)}...")
            cur.execute(query)
            conn.commit()
            logger.info(f"Successfully inserted into table {i+1}")
        except psycopg2.Error as e:
            logger.error(f"Error inserting into table {i+1}: {e}")
            raise


def run_data_quality_checks(cur, conn):
    """
    Run comprehensive data quality checks with detailed reporting.
    
    Args:
        cur: Database cursor
        conn: Database connection
    """
    logger.info("")
    logger.info("=" * 80)
    logger.info("🔍 RUNNING DATA QUALITY CHECKS")
    logger.info("=" * 80)
    
    # Detailed table information for checks
    table_checks = [
        {"name": "staging_events", "description": "User activity logs", "type": "Staging"},
        {"name": "staging_songs", "description": "Music catalog data", "type": "Staging"},
        {"name": "songplays", "description": "Song play events", "type": "Fact"},
        {"name": "users", "description": "User information", "type": "Dimension"},
        {"name": "songs", "description": "Song catalog", "type": "Dimension"},
        {"name": "artists", "description": "Artist information", "type": "Dimension"},
        {"name": "time", "description": "Time dimension", "type": "Dimension"}
    ]
    
    total_records = 0
    empty_tables = []
    
    for table_info in table_checks:
        table_name = table_info["name"]
        description = table_info["description"]
        table_type = table_info["type"]
        
        try:
            # Get record count
            cur.execute(f"SELECT COUNT(*) FROM {table_name}")
            result = cur.fetchone()[0]
            total_records += result
            
            # Format the output
            status_icon = "✅" if result > 0 else "⚠️"
            logger.info(f"{status_icon} {table_type:8} | {table_name:15} | {description:20} | {result:>10,} records")
            
            if result == 0:
                empty_tables.append(table_name)
            
            # Additional checks for specific tables
            if table_name == "songplays" and result > 0:
                # Check for songplay quality
                cur.execute("SELECT COUNT(*) FROM songplays WHERE song_id IS NOT NULL")
                songs_with_ids = cur.fetchone()[0]
                logger.info(f"   └─ Songs with valid IDs: {songs_with_ids:,} ({songs_with_ids/result*100:.1f}%)")
                
            elif table_name == "users" and result > 0:
                # Check user level distribution
                cur.execute("SELECT level, COUNT(*) FROM users GROUP BY level")
                level_counts = cur.fetchall()
                logger.info(f"   └─ User levels: {dict(level_counts)}")
                
        except psycopg2.Error as e:
            logger.error(f"❌ Error checking {table_name}: {e}")
    
    # Summary
    logger.info("")
    logger.info("─" * 80)
    logger.info(f"📊 SUMMARY: {total_records:,} total records across all tables")
    
    if empty_tables:
        logger.warning(f"⚠️  Empty tables detected: {', '.join(empty_tables)}")
    else:
        logger.info("✅ All tables contain data")
    
    # Data quality score
    quality_score = ((len(table_checks) - len(empty_tables)) / len(table_checks)) * 100
    logger.info(f"🎯 Data Quality Score: {quality_score:.1f}%")
    logger.info("=" * 80)


def run_analytical_queries(cur, conn):
    """
    Run analytical queries and display results.
    
    Args:
        cur: Database cursor
        conn: Database connection
    """
    logger.info("Running analytical queries...")
    
    for query_name, query in analytical_queries:
        try:
            logger.info(f"\n--- {query_name} ---")
            cur.execute(query)
            results = cur.fetchall()
            
            if results:
                # Display column headers
                columns = [desc[0] for desc in cur.description]
                print(f"\n{query_name}:")
                print("-" * 50)
                print(" | ".join(columns))
                print("-" * 50)
                
                # Display first 10 results
                for row in results[:10]:
                    print(" | ".join(str(cell) for cell in row))
                
                if len(results) > 10:
                    print(f"... and {len(results) - 10} more rows")
            else:
                print(f"No results found for {query_name}")
                
        except psycopg2.Error as e:
            logger.error(f"Error running analytical query '{query_name}': {e}")


def check_connection(cur, conn):
    """
    Check database connection and reset if needed.
    
    Args:
        cur: Database cursor
        conn: Database connection
    """
    try:
        cur.execute("SELECT 1")
        conn.commit()
        return True
    except psycopg2.Error as e:
        logger.warning(f"Connection check failed: {e}")
        conn.rollback()
        return False


def main():
    """
    Main ETL function to load and transform data.
    Loads data from S3, transforms it, and runs quality checks.
    """
    try:
        # Load configuration
        config = configparser.ConfigParser()
        config.read('dwh.cfg')
        
        logger.info("Connecting to Redshift cluster...")
        conn = psycopg2.connect("host={} dbname={} user={} password={} port={}".format(*config['CLUSTER'].values()))
        cur = conn.cursor()
        
        logger.info("Connected successfully!")
        
        # Check connection before starting
        if not check_connection(cur, conn):
            logger.error("Database connection is not healthy. Exiting.")
            return
        
        # Load staging tables
        load_staging_tables(cur, conn)
        
        # Check connection after staging load
        if not check_connection(cur, conn):
            logger.error("Connection lost after staging load. Exiting.")
            return
        
        # Insert into fact and dimension tables
        insert_tables(cur, conn)
        
        # Run data quality checks
        run_data_quality_checks(cur, conn)
        
        # Run analytical queries
        run_analytical_queries(cur, conn)
        
        logger.info("ETL process completed successfully!")
        
    except Exception as e:
        logger.error(f"Error in main: {e}")
        if 'conn' in locals():
            conn.rollback()
        raise
    finally:
        if 'conn' in locals():
            conn.close()
            logger.info("Database connection closed.")


if __name__ == "__main__":
    main()