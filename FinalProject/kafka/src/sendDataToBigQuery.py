from kafka import KafkaConsumer
import json
import pandas as pd
from datetime import datetime
import pandas_gbq as pd_gbq
from google.oauth2 import service_account
rawDataConsumer = KafkaConsumer(
    'rawData',
    bootstrap_servers='localhost:9092',
    value_deserializer=lambda v: json.loads(v.decode('utf-8')),
    auto_offset_reset='earliest',  # start from earliest messages
    enable_auto_commit=True,
    group_id='temperature_group'
)
credentials = service_account.Credentials.from_service_account_file(
    '/home/antti/Code/School/Code/.env/dataanalysisproject-516017-51d885073c39.json',
)
tableName = "rawData"
dataset = "finalProject"
destination = dataset + "." + tableName
projectId = "dataanalysisproject-516017"


rawDatarecords = []
BASE_SCHEMA = [
    {"name": "fmisid", "type": "INT64", "mode": "NULLABLE"},
    {"name": "place", "type": "STRING", "mode": "NULLABLE"},
    {"name": "lat", "type": "FLOAT64", "mode": "NULLABLE"},
    {"name": "lon", "type": "FLOAT64", "mode": "NULLABLE"},
    {"name": "time", "type": "TIMESTAMP", "mode": "NULLABLE"},
]

base_columns = {"fmisid","place", "lat", "lon", "time"}

def as_record(value):
    value_number = value["value"]
    if value_number is not None:
        try:
            value_number = float(value_number)
        except (TypeError, ValueError):
            value_number = None
    return {
        "value": value_number,
        "unit": str(value["unit"]) if value["unit"] is not None else None,
    }
try:
    for msg in rawDataConsumer:
        try:
            data = msg.value
            toBigQuery = pd.DataFrame(data["data"])


            for column in toBigQuery.columns:
                if column not in base_columns:
                    toBigQuery[column] = toBigQuery[column].map(as_record)

            toBigQuery["time"] = pd.to_datetime(
                toBigQuery["time"],
                utc=True,
                errors="coerce",
            )

            # Generate one explicit nested RECORD field for every measurement.
            measurement_columns = [
                column
                for column in toBigQuery.columns
                if column not in base_columns
            ]

            table_schema = BASE_SCHEMA + [
                {
                    "name": column,
                    "type": "RECORD",
                    "mode": "NULLABLE",
                    "fields": [
                        {
                            "name": "value",
                            "type": "FLOAT64",
                            "mode": "NULLABLE",
                        },
                        {
                            "name": "unit",
                            "type": "STRING",
                            "mode": "NULLABLE",
                        },
                    ],
                }
                for column in measurement_columns
            ]
            pd_gbq.to_gbq(
                toBigQuery,
                destination,
                project_id=projectId,
                if_exists="replace",
                credentials=credentials,
                table_schema=table_schema,
            )

            print("upload done")

        except Exception as ex:
            print(f"error in up {ex}")
except Exception as ex:
    print(f"Errror: {ex}")
except KeyboardInterrupt:
    print("\nStopped by user.")

