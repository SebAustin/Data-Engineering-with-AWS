"""
Data Pipeline DAG for Udacity Data Engineering Project

This DAG implements an ETL pipeline that:
1. Stages log and song data from S3 to Redshift
2. Transforms and loads data into fact and dimension tables
3. Performs data quality checks
4. Handles errors and retries appropriately

The pipeline follows a star schema design with:
- Fact table: songplays
- Dimension tables: users, songs, artists, time
"""

from datetime import datetime, timedelta
import pendulum
import os
from airflow.decorators import dag
from airflow.operators.dummy import DummyOperator
from operators import (StageToRedshiftOperator, LoadFactOperator,
                       LoadDimensionOperator, DataQualityOperator, CreateTablesOperator)
from helpers import SqlQueries

default_args = {
    'owner': 'udacity',
    'start_date': pendulum.now(),
    'depends_on_past': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'catchup': False,
    'email_on_retry': False
}

@dag(
    default_args=default_args,
    description='Load and transform data in Redshift with Airflow',
    schedule_interval='0 * * * *'
)
def final_project():

    start_operator = DummyOperator(task_id='Begin_execution')

    create_tables = CreateTablesOperator(
        task_id='Create_tables',
        redshift_conn_id="redshift",
        sql_file_path="/opt/airflow/dags/create_tables.sql"
    )

    stage_events_to_redshift = StageToRedshiftOperator(
        task_id='Stage_events',
        redshift_conn_id="redshift",
        aws_credentials_id="aws_credentials",
        table="staging_events",
        s3_bucket="awsdeudacitysebh",
        s3_key="log-data",
        json_path="s3://awsdeudacitysebh/log_json_path.json",
        s3_region="us-west-2"
    )

    stage_songs_to_redshift = StageToRedshiftOperator(
        task_id='Stage_songs',
        redshift_conn_id="redshift",
        aws_credentials_id="aws_credentials",
        table="staging_songs",
        s3_bucket="awsdeudacitysebh",
        s3_key="song-data",
        json_path="auto",
        s3_region="us-west-2"
    )

    load_songplays_table = LoadFactOperator(
        task_id='Load_songplays_fact_table',
        redshift_conn_id="redshift",
        table="songplays",
        sql_query=SqlQueries.songplay_table_insert
    )

    load_user_dimension_table = LoadDimensionOperator(
        task_id='Load_user_dim_table',
        redshift_conn_id="redshift",
        table="users",
        sql_query=SqlQueries.user_table_insert,
        truncate_table=True
    )

    load_song_dimension_table = LoadDimensionOperator(
        task_id='Load_song_dim_table',
        redshift_conn_id="redshift",
        table="songs",
        sql_query=SqlQueries.song_table_insert,
        truncate_table=True
    )

    load_artist_dimension_table = LoadDimensionOperator(
        task_id='Load_artist_dim_table',
        redshift_conn_id="redshift",
        table="artists",
        sql_query=SqlQueries.artist_table_insert,
        truncate_table=True
    )

    load_time_dimension_table = LoadDimensionOperator(
        task_id='Load_time_dim_table',
        redshift_conn_id="redshift",
        table="time",
        sql_query=SqlQueries.time_table_insert,
        truncate_table=True
    )

    run_quality_checks = DataQualityOperator(
        task_id='Run_data_quality_checks',
        redshift_conn_id="redshift",
        tables=["songplays", "users", "songs", "artists", "time"],
        dq_checks=[
            {
                'test_sql': 'SELECT COUNT(*) FROM songplays WHERE playid IS NULL',
                'expected_result': 0
            },
            {
                'test_sql': 'SELECT COUNT(*) FROM songplays WHERE start_time IS NULL',
                'expected_result': 0
            },
            {
                'test_sql': 'SELECT COUNT(*) FROM songplays WHERE userid IS NULL',
                'expected_result': 0
            },
            {
                'test_sql': 'SELECT COUNT(*) FROM users WHERE userid IS NULL',
                'expected_result': 0
            },
            {
                'test_sql': 'SELECT COUNT(*) FROM songs WHERE songid IS NULL',
                'expected_result': 0
            },
            {
                'test_sql': 'SELECT COUNT(*) FROM artists WHERE artistid IS NULL',
                'expected_result': 0
            },
            {
                'test_sql': 'SELECT COUNT(*) FROM time WHERE start_time IS NULL',
                'expected_result': 0
            }
        ]
    )

    end_operator = DummyOperator(task_id='Stop_execution')

    # Define task dependencies
    start_operator >> create_tables
    create_tables >> [stage_events_to_redshift, stage_songs_to_redshift]
    [stage_events_to_redshift, stage_songs_to_redshift] >> load_songplays_table
    load_songplays_table >> [load_user_dimension_table, load_song_dimension_table, 
                            load_artist_dimension_table, load_time_dimension_table]
    [load_user_dimension_table, load_song_dimension_table, 
     load_artist_dimension_table, load_time_dimension_table] >> run_quality_checks
    run_quality_checks >> end_operator

final_project_dag = final_project()
