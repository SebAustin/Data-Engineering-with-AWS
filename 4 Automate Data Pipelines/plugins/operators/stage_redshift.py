from airflow.hooks.postgres_hook import PostgresHook
from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults
from airflow.contrib.hooks.aws_hook import AwsHook

class StageToRedshiftOperator(BaseOperator):
    ui_color = '#358140'
    
    template_fields = ("s3_key",)

    @apply_defaults
    def __init__(self,
                 redshift_conn_id="",
                 aws_credentials_id="",
                 table="",
                 s3_bucket="",
                 s3_key="",
                 json_path="auto",
                 s3_region="us-west-2",
                 *args, **kwargs):

        super(StageToRedshiftOperator, self).__init__(*args, **kwargs)
        self.redshift_conn_id = redshift_conn_id
        self.aws_credentials_id = aws_credentials_id
        self.table = table
        self.s3_bucket = s3_bucket
        self.s3_key = s3_key
        self.json_path = json_path
        self.s3_region = s3_region

    def execute(self, context):
        try:
            aws_hook = AwsHook(self.aws_credentials_id)
            credentials = aws_hook.get_credentials()
            redshift = PostgresHook(postgres_conn_id=self.redshift_conn_id)
            
            self.log.info("Clearing data from destination Redshift table: {}".format(self.table))
            redshift.run("DELETE FROM {}".format(self.table))
            
            self.log.info("Copying data from S3 to Redshift")
            rendered_key = self.s3_key.format(**context)
            s3_path = "s3://{}/{}".format(self.s3_bucket, rendered_key)
            self.log.info("S3 path: {}".format(s3_path))
            
            copy_sql = """
                COPY {}
                FROM '{}'
                ACCESS_KEY_ID '{}'
                SECRET_ACCESS_KEY '{}'
                REGION '{}'
                JSON '{}'
                COMPUPDATE OFF
                STATUPDATE OFF
            """.format(self.table, s3_path, credentials.access_key, credentials.secret_key, self.s3_region, self.json_path)
            
            self.log.info("Executing COPY command for table: {}".format(self.table))
            self.log.info("COPY SQL: {}".format(copy_sql))
            redshift.run(copy_sql)
            
            # Verify the data was loaded
            records = redshift.get_records("SELECT COUNT(*) FROM {}".format(self.table))
            if records and len(records) > 0:
                num_records = records[0][0]
                self.log.info("Successfully loaded {} records into {}".format(num_records, self.table))
            else:
                self.log.warning("Could not verify record count for table: {}".format(self.table))
                
        except Exception as e:
            self.log.error("Error in StageToRedshiftOperator: {}".format(str(e)))
            raise





