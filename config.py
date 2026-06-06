from pathlib import Path

# Paths
OUTPUT_DIR = Path('outputs')
PLOTS_DIR = Path('plots')

# Databricks paths (used in Databricks notebooks — not local)
DATABRICKS_INPUT_PATH = '/databricks-datasets/nyctaxi/tripdata/yellow/'
DATABRICKS_DELTA_PATH = '/tmp/nyctaxi_delta'
DATABRICKS_RESULTS_PATH = '/tmp/nyctaxi_results'

# Data cleaning thresholds
MIN_TRIP_DISTANCE = 0.1       # miles — filter out GPS errors
MAX_TRIP_DISTANCE = 100.0     # miles — filter out outliers
MIN_FARE_AMOUNT = 2.50        # USD — minimum NYC taxi fare
MAX_FARE_AMOUNT = 500.0       # USD — filter out data entry errors
MIN_TRIP_DURATION_MINUTES = 1
MAX_TRIP_DURATION_MINUTES = 180
MIN_PASSENGER_COUNT = 1
MAX_PASSENGER_COUNT = 6

# Business metrics
PAYMENT_TYPE_MAP = {
    1: 'Credit card', 2: 'Cash',
    3: 'No charge', 4: 'Dispute',
    5: 'Unknown', 6: 'Voided trip'
}
RATE_CODE_MAP = {
    1: 'Standard', 2: 'JFK Airport',
    3: 'Newark', 4: 'Nassau/Westchester',
    5: 'Negotiated', 6: 'Group ride'
}

# Azure
AZURE_APP_NAME = 'databricks-etl-xoc'
AZURE_RESOURCE_GROUP = 'databricks-etl-rg'
AZURE_LOCATION = 'westeurope'
