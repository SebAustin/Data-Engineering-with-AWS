from __future__ import division, absolute_import, print_function

from airflow.plugins_manager import AirflowPlugin

# Import operators directly from their files
import sys
import os

# Add the subdirectories to the Python path
current_dir = os.path.dirname(os.path.abspath(__file__))
operators_dir = os.path.join(current_dir, 'operators')
helpers_dir = os.path.join(current_dir, 'helpers')

if operators_dir not in sys.path:
    sys.path.insert(0, operators_dir)
if helpers_dir not in sys.path:
    sys.path.insert(0, helpers_dir)

# Now import the classes
from stage_redshift import StageToRedshiftOperator
from load_fact import LoadFactOperator
from load_dimension import LoadDimensionOperator
from data_quality import DataQualityOperator
from sql_queries import SqlQueries

# Defining the plugin class
class UdacityPlugin(AirflowPlugin):
    name = "udacity_plugin"
    operators = [
        StageToRedshiftOperator,
        LoadFactOperator,
        LoadDimensionOperator,
        DataQualityOperator
    ]
    helpers = [
        SqlQueries
    ]
