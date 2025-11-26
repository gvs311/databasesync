#!/usr/bin/env python3
import os
import sys
import time
import logging
from datetime import datetime
from typing import List, Dict, Any, Optional
import psycopg2
from psycopg2 import sql, extras
from psycopg2.extensions import connection, cursor
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler('sync.log')
    ]
)
logger = logging.getLogger(__name__)


class DatabaseSync:
    """Handles database synchronization from AWS to Azure."""
    
    def __init__(self):
        """Initialize database connections."""
        self.aws_conn: Optional[connection] = None
        self.azure_conn: Optional[connection] = None
        self.table_name = os.getenv('TABLE_NAME', 'userDetailTable')
        self.primary_key = os.getenv('PRIMARY_KEY', 'id')
        self.batch_size = int(os.getenv('BATCH_SIZE', '100'))
        self.sync_interval = int(os.getenv('SYNC_INTERVAL', '300'))  # seconds
        
    def connect_aws(self) -> connection:
        """Establish connection to AWS Postgres database."""
        try:
            conn = psycopg2.connect(
                host=os.getenv('AWS_DB_HOST'),
                port=os.getenv('AWS_DB_PORT', '5432'),
                database=os.getenv('AWS_DB_NAME'),
                user=os.getenv('AWS_DB_USER'),
                password=os.getenv('AWS_DB_PASSWORD'),
                sslmode=os.getenv('AWS_DB_SSLMODE', 'require')
            )
            logger.info("Successfully connected to AWS Postgres database")
            return conn
        except Exception as e:
            logger.error(f"Failed to connect to AWS database: {e}")
            raise
    
    def connect_azure(self) -> connection:
        """Establish connection to Azure Postgres database."""
        try:
            conn = psycopg2.connect(
                host=os.getenv('AZURE_DB_HOST'),
                port=os.getenv('AZURE_DB_PORT', '5432'),
                database=os.getenv('AZURE_DB_NAME'),
                user=os.getenv('AZURE_DB_USER'),
                password=os.getenv('AZURE_DB_PASSWORD'),
                sslmode=os.getenv('AZURE_DB_SSLMODE', 'require')
            )
            logger.info("Successfully connected to Azure Postgres database")
            return conn
        except Exception as e:
            logger.error(f"Failed to connect to Azure database: {e}")
            raise
    
    def get_unsynced_records(self, cur: cursor) -> List[Dict[str, Any]]:
        """Fetch records where azuresync is false."""
        try:
            query = sql.SQL(
                "SELECT id, username, userstatus, azuresync FROM {} WHERE azuresync = false ORDER BY {} LIMIT %s"
            ).format(
                sql.SQL(self.table_name),
                sql.Identifier(self.primary_key)
            )
            print(query.as_string(cur))
            cur.execute(query, (self.batch_size,))
            columns = [desc[0] for desc in cur.description]
            records = [dict(zip(columns, row)) for row in cur.fetchall()]
            logger.info(f"Found {len(records)} unsynced records")
            return records
        except Exception as e:
            logger.error(f"Error fetching unsynced records: {e}")
            raise
    
    def upsert_record_to_azure(self, cur: cursor, record: Dict[str, Any]) -> bool:
        """Insert or update a record in Azure database."""
        try:
            # Remove azuresync column from the record for Azure insert
            azure_record = {k: v for k, v in record.items() if k != 'azuresync'}
            
            columns = list(azure_record.keys())
            values = list(azure_record.values())
            
            # Build the INSERT ... ON CONFLICT ... UPDATE query
            insert_query = sql.SQL(
                "INSERT INTO {} ({}) VALUES ({}) ON CONFLICT ({}) DO UPDATE SET {}"
            ).format(
                sql.SQL(self.table_name),
                sql.SQL(', ').join(map(sql.Identifier, columns)),
                sql.SQL(', ').join(sql.Placeholder() * len(columns)),
                sql.Identifier(self.primary_key),
                sql.SQL(', ').join(
                    sql.SQL("{} = EXCLUDED.{}").format(
                        sql.Identifier(col), sql.Identifier(col)
                    ) for col in columns if col != self.primary_key
                )
            )
            
            cur.execute(insert_query, values)
            return True
        except Exception as e:
            logger.error(f"Error upserting record to Azure: {e}")
            return False
    
    def mark_as_synced(self, cur: cursor, record_id: Any) -> bool:
        """Update azuresync column to true in AWS database."""
        try:
            update_query = sql.SQL(
                "UPDATE {} SET azuresync = true WHERE {} = %s"
            ).format(
                sql.SQL(self.table_name),
                sql.Identifier(self.primary_key)
            )
            cur.execute(update_query, (record_id,))
            return True
        except Exception as e:
            logger.error(f"Error marking record as synced: {e}")
            return False
    
    def sync_records(self) -> Dict[str, int]:
        """Main sync process."""
        stats = {'synced': 0, 'failed': 0}
        
        try:
            # Get unsynced records from AWS
            with self.aws_conn.cursor() as aws_cur:
                records = self.get_unsynced_records(aws_cur)
            
            if not records:
                logger.info("No records to sync")
                return stats
            
            # Process each record
            for record in records:
                record_id = record.get(self.primary_key)
                
                try:
                    # Insert/Update in Azure
                    with self.azure_conn.cursor() as azure_cur:
                        if self.upsert_record_to_azure(azure_cur, record):
                            self.azure_conn.commit()
                            
                            # Mark as synced in AWS
                            with self.aws_conn.cursor() as aws_cur:
                                if self.mark_as_synced(aws_cur, record_id):
                                    self.aws_conn.commit()
                                    stats['synced'] += 1
                                    logger.info(f"Successfully synced record {record_id}")
                                else:
                                    self.aws_conn.rollback()
                                    stats['failed'] += 1
                        else:
                            self.azure_conn.rollback()
                            stats['failed'] += 1
                            
                except Exception as e:
                    logger.error(f"Error syncing record {record_id}: {e}")
                    self.azure_conn.rollback()
                    self.aws_conn.rollback()
                    stats['failed'] += 1
            
            logger.info(f"Sync completed: {stats['synced']} synced, {stats['failed']} failed")
            return stats
            
        except Exception as e:
            logger.error(f"Error during sync process: {e}")
            return stats
    
    def run(self):
        """Main run loop."""
        logger.info("Starting Database Sync Application")
        
        try:
            # Establish connections
            self.aws_conn = self.connect_aws()
            self.azure_conn = self.connect_azure()
            
            # Run sync loop
            run_once = os.getenv('RUN_ONCE', 'false').lower() == 'true'
            
            while True:
                try:
                    logger.info("Starting sync cycle...")
                    stats = self.sync_records()
                    logger.info(f"Sync cycle completed: {stats}")
                    
                    if run_once:
                        logger.info("RUN_ONCE mode enabled, exiting...")
                        break
                    
                    logger.info(f"Waiting {self.sync_interval} seconds until next sync...")
                    time.sleep(self.sync_interval)
                    
                except KeyboardInterrupt:
                    logger.info("Received interrupt signal, shutting down...")
                    break
                except Exception as e:
                    logger.error(f"Error in sync cycle: {e}")
                    time.sleep(60)  # Wait a minute before retrying
                    
        except Exception as e:
            logger.error(f"Fatal error: {e}")
            sys.exit(1)
        finally:
            self.cleanup()
    
    def cleanup(self):
        """Close database connections."""
        if self.aws_conn:
            self.aws_conn.close()
            logger.info("Closed AWS database connection")
        if self.azure_conn:
            self.azure_conn.close()
            logger.info("Closed Azure database connection")


def main():
    """Application entry point."""
    # Validate required environment variables
    required_vars = [
        'AWS_DB_HOST', 'AWS_DB_NAME', 'AWS_DB_USER', 'AWS_DB_PASSWORD',
        'AZURE_DB_HOST', 'AZURE_DB_NAME', 'AZURE_DB_USER', 'AZURE_DB_PASSWORD',
        'TABLE_NAME', 'PRIMARY_KEY'
    ]
    
    missing_vars = [var for var in required_vars if not os.getenv(var)]
    if missing_vars:
        logger.error(f"Missing required environment variables: {', '.join(missing_vars)}")
        sys.exit(1)
    
    # Start sync application
    sync_app = DatabaseSync()
    sync_app.run()


if __name__ == '__main__':
    main()
