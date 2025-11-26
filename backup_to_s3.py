#!/usr/bin/env python3
"""
AWS Postgres Database Backup to S3
Creates database backups and uploads them to AWS S3 bucket.
"""

import os
import sys
import logging
import subprocess
import time
from datetime import datetime, time as dt_time
from pathlib import Path
import boto3
from botocore.exceptions import ClientError
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler('backup.log')
    ]
)
logger = logging.getLogger(__name__)


class DatabaseBackup:
    """Handles PostgreSQL database backup and upload to S3."""
    
    def __init__(self):
        """Initialize backup configuration."""
        # AWS Database Configuration
        self.db_host = os.getenv('AWS_DB_HOST')
        self.db_port = os.getenv('AWS_DB_PORT', '5432')
        self.db_name = os.getenv('AWS_DB_NAME')
        self.db_user = os.getenv('AWS_DB_USER')
        self.db_password = os.getenv('AWS_DB_PASSWORD')
        
        # S3 Configuration
        self.s3_bucket = os.getenv('S3_BUCKET_NAME')
        self.s3_prefix = os.getenv('S3_PREFIX', 'database-backups')
        self.aws_region = os.getenv('AWS_REGION', 'us-east-1')
        
        # Backup Configuration
        self.backup_dir = os.getenv('BACKUP_DIR', './backups')
        self.keep_local = os.getenv('KEEP_LOCAL_BACKUP', 'false').lower() == 'true'
        self.retention_days = int(os.getenv('BACKUP_RETENTION_DAYS', '30'))
        
        # Create backup directory
        Path(self.backup_dir).mkdir(parents=True, exist_ok=True)
        
        # Initialize S3 client with IAM User credentials
        self.s3_client = boto3.client(
            's3',
            region_name=self.aws_region,
            aws_access_key_id=os.getenv('AWS_ACCESS_KEY_ID'),
            aws_secret_access_key=os.getenv('AWS_SECRET_ACCESS_KEY')
        )
    
    def validate_config(self) -> bool:
        """Validate required configuration."""
        required_vars = [
            'AWS_DB_HOST', 'AWS_DB_NAME', 'AWS_DB_USER', 'AWS_DB_PASSWORD',
            'S3_BUCKET_NAME', 'AWS_ACCESS_KEY_ID', 'AWS_SECRET_ACCESS_KEY'
        ]
        
        missing_vars = [var for var in required_vars if not os.getenv(var)]
        if missing_vars:
            logger.error(f"Missing required environment variables: {', '.join(missing_vars)}")
            return False
        
        return True
    
    def create_backup(self) -> str:
        """Create PostgreSQL database backup using pg_dump."""
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        backup_filename = f"{self.db_name}_backup_{timestamp}.sql"
        backup_path = os.path.join(self.backup_dir, backup_filename)
        
        logger.info(f"Creating database backup: {backup_filename}")
        
        try:
            # Set PGPASSWORD environment variable for pg_dump
            env = os.environ.copy()
            env['PGPASSWORD'] = self.db_password
            
            # Build pg_dump command
            pg_dump_cmd = [
                'pg_dump',
                '-h', self.db_host,
                '-p', self.db_port,
                '-U', self.db_user,
                '-d', self.db_name,
                '-F', 'p',  # Plain text SQL format
                '-f', backup_path,
                '--no-owner',
                '--no-acl'
            ]
            
            # Execute pg_dump
            result = subprocess.run(
                pg_dump_cmd,
                env=env,
                capture_output=True,
                text=True,
                check=True
            )
            
            logger.info(f"Backup created successfully: {backup_path}")
            
            # Compress the backup
            compressed_path = self.compress_backup(backup_path)
            
            # Remove uncompressed file
            if compressed_path and os.path.exists(backup_path):
                os.remove(backup_path)
                return compressed_path
            
            return backup_path
            
        except subprocess.CalledProcessError as e:
            logger.error(f"Error creating backup: {e.stderr}")
            raise
        except Exception as e:
            logger.error(f"Error creating backup: {e}")
            raise
    
    def compress_backup(self, backup_path: str) -> str:
        """Compress backup file using gzip."""
        try:
            import gzip
            import shutil
            
            compressed_path = f"{backup_path}.gz"
            logger.info(f"Compressing backup: {compressed_path}")
            
            with open(backup_path, 'rb') as f_in:
                with gzip.open(compressed_path, 'wb') as f_out:
                    shutil.copyfileobj(f_in, f_out)
            
            # Get file sizes
            original_size = os.path.getsize(backup_path) / (1024 * 1024)  # MB
            compressed_size = os.path.getsize(compressed_path) / (1024 * 1024)  # MB
            
            logger.info(f"Compression complete: {original_size:.2f} MB -> {compressed_size:.2f} MB")
            return compressed_path
            
        except Exception as e:
            logger.error(f"Error compressing backup: {e}")
            return backup_path
    
    def upload_to_s3(self, backup_path: str) -> bool:
        """Upload backup file to S3."""
        try:
            filename = os.path.basename(backup_path)
            s3_key = f"{self.s3_prefix}/{filename}"
            
            logger.info(f"Uploading backup to S3: s3://{self.s3_bucket}/{s3_key}")
            
            # Upload file with metadata
            self.s3_client.upload_file(
                backup_path,
                self.s3_bucket,
                s3_key,
                ExtraArgs={
                    'Metadata': {
                        'database': self.db_name,
                        'backup-date': datetime.now().isoformat(),
                        'host': self.db_host
                    }
                }
            )
            
            logger.info(f"Backup uploaded successfully to S3")
            return True
            
        except ClientError as e:
            logger.error(f"Error uploading to S3: {e}")
            return False
        except Exception as e:
            logger.error(f"Error uploading to S3: {e}")
            return False
    
    def cleanup_local_backup(self, backup_path: str):
        """Remove local backup file if not configured to keep."""
        if not self.keep_local and os.path.exists(backup_path):
            try:
                os.remove(backup_path)
                logger.info(f"Removed local backup: {backup_path}")
            except Exception as e:
                logger.error(f"Error removing local backup: {e}")
    
    def cleanup_old_s3_backups(self):
        """Delete old backups from S3 based on retention policy."""
        try:
            logger.info(f"Cleaning up S3 backups older than {self.retention_days} days")
            
            # List objects in the bucket with prefix
            response = self.s3_client.list_objects_v2(
                Bucket=self.s3_bucket,
                Prefix=self.s3_prefix
            )
            
            if 'Contents' not in response:
                logger.info("No backups found in S3")
                return
            
            # Calculate cutoff date
            from datetime import timedelta
            cutoff_date = datetime.now() - timedelta(days=self.retention_days)
            
            deleted_count = 0
            for obj in response['Contents']:
                if obj['LastModified'].replace(tzinfo=None) < cutoff_date:
                    logger.info(f"Deleting old backup: {obj['Key']}")
                    self.s3_client.delete_object(
                        Bucket=self.s3_bucket,
                        Key=obj['Key']
                    )
                    deleted_count += 1
            
            logger.info(f"Deleted {deleted_count} old backup(s) from S3")
            
        except Exception as e:
            logger.error(f"Error cleaning up old S3 backups: {e}")
    
    def run(self):
        """Execute backup process."""
        logger.info("Starting database backup process")
        
        # Validate configuration
        if not self.validate_config():
            logger.error("Invalid configuration, aborting backup")
            sys.exit(1)
        
        try:
            # Create backup
            backup_path = self.create_backup()
            
            # Upload to S3
            if self.upload_to_s3(backup_path):
                logger.info("Backup process completed successfully")
                
                # Cleanup local backup if configured
                self.cleanup_local_backup(backup_path)
                
                # Cleanup old S3 backups
                self.cleanup_old_s3_backups()
            else:
                logger.error("Failed to upload backup to S3")
                sys.exit(1)
                
        except Exception as e:
            logger.error(f"Backup process failed: {e}")
            sys.exit(1)


def main():
    """Application entry point."""
    logger.info("Database Backup Scheduler Started - Configured to run daily at 21:00")
    
    backup = DatabaseBackup()
    
    # Target backup time: 21:00 (9 PM)
    target_hour = 21
    target_minute = 00
    
    while True:
        now = datetime.now()
        current_time = now.time()
        target_time = dt_time(target_hour, target_minute)
        
        # Check if it's time to run backup
        if current_time.hour == target_hour and current_time.minute == target_minute:
            logger.info(f"Backup time reached: {now.strftime('%Y-%m-%d %H:%M:%S')}")
            backup.run()
            
            # Sleep for 60 seconds to avoid running multiple times in the same minute
            time.sleep(60)
        else:
            # Calculate seconds until next backup
            next_backup = datetime.combine(now.date(), target_time)
            if current_time >= target_time:
                # If past target time today, schedule for tomorrow
                from datetime import timedelta
                next_backup += timedelta(days=1)
            
            seconds_until_backup = (next_backup - now).total_seconds()
            logger.info(f"Next backup scheduled at: {next_backup.strftime('%Y-%m-%d %H:%M:%S')} (in {seconds_until_backup/3600:.2f} hours)")
            
            # Sleep for 60 seconds before checking again
            time.sleep(60)


if __name__ == '__main__':
    main()
