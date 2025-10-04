from airflow.hooks.postgres_hook import PostgresHook
from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults

class LoadFactOperator(BaseOperator):

    ui_color = '#F98866'

    @apply_defaults
    def __init__(self,
                 redshift_conn_id="",
                 table="",
                 sql_query="",
                 *args, **kwargs):

        super(LoadFactOperator, self).__init__(*args, **kwargs)
        self.redshift_conn_id = redshift_conn_id
        self.table = table
        self.sql_query = sql_query

    def execute(self, context):
        try:
            redshift = PostgresHook(postgres_conn_id=self.redshift_conn_id)
            
            self.log.info("Loading fact table: {}".format(self.table))
            redshift.run(self.sql_query)
            
            # Verify the data was loaded
            records = redshift.get_records("SELECT COUNT(*) FROM {}".format(self.table))
            if records and len(records) > 0:
                num_records = records[0][0]
                self.log.info("Successfully loaded {} records into fact table: {}".format(num_records, self.table))
            else:
                self.log.warning("Could not verify record count for fact table: {}".format(self.table))
                
        except Exception as e:
            self.log.error("Error in LoadFactOperator: {}".format(str(e)))
            raise
