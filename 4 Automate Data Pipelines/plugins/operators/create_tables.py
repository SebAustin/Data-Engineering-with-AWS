from airflow.hooks.postgres_hook import PostgresHook
from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults
import os

class CreateTablesOperator(BaseOperator):
    ui_color = '#F98866'
    
    @apply_defaults
    def __init__(self,
                 redshift_conn_id="",
                 sql_file_path="",
                 *args, **kwargs):

        super(CreateTablesOperator, self).__init__(*args, **kwargs)
        self.redshift_conn_id = redshift_conn_id
        self.sql_file_path = sql_file_path

    def execute(self, context):
        try:
            redshift = PostgresHook(postgres_conn_id=self.redshift_conn_id)
            
            self.log.info("Creating tables in Redshift")
            
            # Read the SQL file
            with open(self.sql_file_path, 'r') as f:
                sql_commands = f.read()
            
            # Split by semicolon and execute each command
            commands = [cmd.strip() for cmd in sql_commands.split(';') if cmd.strip()]
            
            for command in commands:
                if command.upper().startswith('DROP') or command.upper().startswith('CREATE'):
                    self.log.info("Executing: {}".format(command[:50] + "..." if len(command) > 50 else command))
                    redshift.run(command)
            
            self.log.info("Successfully created all tables")
                
        except Exception as e:
            self.log.error("Error in CreateTablesOperator: {}".format(str(e)))
            raise
