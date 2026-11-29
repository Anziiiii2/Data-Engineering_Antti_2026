import pandas as pd
from datetime import datetime
import pandas_gbq as pd_gbq
from airflow import DAG
from airflow.decorators import task
from google.cloud import bigquery
from google.oauth2 import service_account

#BRIEF To teacher: The kafka steps were originally oustide of this dag script, 
# running the data trough kafka when running all from the same script might not be the best idea,
#  but this felt the easiest way to orchestrate the daily run for this task, 
# orignally kafka steps were ran with cron, also a lot of unnessessary/bad practise of config in codefile(Long term data,etc)

LongTermDataStations = [101194,101976,100968,101586,102033]

RawtableName = "rawData"
dataset = "finalProject"
source = dataset + "." + RawtableName
rawDestination = source
projectId = "dataanalysisproject-516017"
credentials = service_account.Credentials.from_service_account_file(
    '/opt/airflow/config/dataanalysisproject-516017-51d885073c39.json',
    # '/home/antti/Code/School/Code/.env/dataanalysisproject-516017-51d885073c39.json',
)
BASE_SCHEMA = [
    {"name": "fmisid", "type": "STRING", "mode": "NULLABLE"},
    {"name": "place", "type": "STRING", "mode": "NULLABLE"},
    {"name": "lat", "type": "FLOAT64", "mode": "NULLABLE"},
    {"name": "lon", "type": "FLOAT64", "mode": "NULLABLE"},
    {"name": "time", "type": "TIMESTAMP", "mode": "NULLABLE"},
]
base_columns = {"fmisid","place", "lat", "lon", "time"}

with DAG(
    dag_id="bq_python_etl",
    start_date=datetime(2026, 11, 11),
    schedule='@daily',        # Airflow ≥ 2.7 uses `schedule` instead of schedule_interval
    catchup=False,
    tags=["bigquery"],
):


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
    def DropDuplicatesSql(tableName:str,columnsToCheck:list,CompareOn:str): #NOTE: NOT ABLE TO RUN ON FREEE TIER; WOULD WORK IN PRODUCTION
        client = bigquery.Client(
            project=projectId,
            credentials=credentials,
        )

        Compare = ""
        for item in columnsToCheck:
            Compare = Compare + f"c1.{item} = c2.{item} AND "
        Compare = Compare+ f" c1.{CompareOn} > c2.{CompareOn}"

        print("compare command", Compare)
        query = f'''DELETE FROM {tableName} c1 USING {tableName} AS c2 WHERE  {Compare}'''
        print(query)
        job = client.query(query)
        job.result()

    def DropOlderThanWeekSql(tableName:str,CompareOn:str): #NOTE: NOT ABLE TO RUN ON FREEE TIER; WOULD WORK IN PRODUCTION
        query = f'''DELETE FROM {tableName} WHERE {CompareOn} <  TIMESTAMP_SUB(CURRENT_TIMESTAMP(),INTERVAL 7 DAY);'''
        print(query)
        client = bigquery.Client(
            project=projectId,
            credentials=credentials,
        )
        job = client.query(query)
        job.result()

    @task
    def Runner():
        rawDf = ReadRaw()
        # print("Raw df is ",rawDf)
        ProcessDailyTables(rawDf)
        ProcessLongTermData(rawDf)
    def ReadRaw():
        query = f''' SELECT * FROM {projectId}.{source} '''
        rawDf = pd_gbq.read_gbq(query,credentials=credentials)
        return rawDf

    def ProcessDailyTables(inputDf:pd.DataFrame):
        #One row = one location = one table in bigQuery, process on table at a time
        for index,row in inputDf.iterrows():
                # Convert all measurement columns to RECORD objects.
                row_df = row.to_frame().T
                if len(row_df) == 0:continue

                for column in row_df.columns:
                    if column not in base_columns:
                        row_df[column] = row_df[column].map(as_record)

                row_df["time"] = pd.to_datetime(
                    row_df["time"],
                    utc=True,
                    errors="coerce",
                )

                # Generate one explicit nested RECORD field for every measurement.
                measurement_columns = [
                    column
                    for column in row_df.columns
                    if column not in base_columns
                ]
                #TODO: PROCESS DATA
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
                table = str(row["fmisid"])
                destination = dataset + "." + table
                finalDestination = projectId+"."+destination

                print(f"finadestination is: {finalDestination}")
                #TODO: how to habdle missing values?
                pd_gbq.to_gbq(
                    row_df,
                    destination,
                    project_id=projectId,
                    if_exists="append",
                    credentials=credentials,
                    table_schema=table_schema,
                )
                # DropDuplicatesSql(finalDestination,["fmisid","time"],"time")
                # DropOlderThanWeekSql(finalDestination,"time")


    def ProcessLongTermData(inputDf:pd.DataFrame):
        dataColumnsToUpload = ["temperature","humidity"]
        for LongTermStation in LongTermDataStations:
            # print(inputDf["fmisid"],LongTermStation)
            row_df = inputDf.loc[inputDf["fmisid"] == str(LongTermStation)]
            if len(row_df) == 0:continue
            # print(row_df,LongTermStation)
            row_df = row_df[list(base_columns)+dataColumnsToUpload]
            print(row_df)
            for column in row_df.columns:
                if column not in base_columns:
                    row_df[column] = row_df[column].map(as_record)

            row_df["time"] = pd.to_datetime(
                row_df["time"],
                utc=True,
                errors="coerce",
            )

            # Generate one explicit nested RECORD field for every measurement.
            measurement_columns = [
                column
                for column in row_df.columns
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
            table = str(LongTermStation)+"LongTerm"
            destination = dataset + "." + table
            finalDestination = projectId+"."+destination
            print(f"finaldestination is: {finalDestination}")
            #TODO: how to habdle missing values?
            pd_gbq.to_gbq(
                row_df,
                destination,
                project_id=projectId,
                if_exists="append",
                credentials=credentials,
                table_schema=table_schema,
            )
            # DropDuplicatesSql(destination,["fmisid","time"],"time")
            # DropOlderThanWeekSql(destination,"time")
    @task
    def GetDataFromStations():
        from kafka import KafkaProducer
        import json
        import time
        import requests
        import xml.etree.ElementTree as ET
        import fmi_weather_client as fmi
        import pandas as pd
        import datetime as dt
        import math
        from fmi_weather_client.models import Value
        import numpy as np
        producer = KafkaProducer(bootstrap_servers="kafka:29092",value_serializer=lambda v: json.dumps(v).encode("utf-8"))
        FMIStations = pd.read_csv("/opt/airflow/data/FMI_stations.csv",delimiter=",")
        AllStations = pd.DataFrame()
        def normalize(value):
            if isinstance(value, Value):
                try:
                    if math.isfinite(value.value):
                        pass
                    else:
                        toReturn = {"value":"None","unit":str(value.unit)}
                        return toReturn
                except:
                    toReturn = {"value":"None","unit":str(value.unit)}
                    return toReturn
            try:
                return {"value":float(value.value),"unit":str(value.unit)}

            except:
                return value
        for index,row in FMIStations.iterrows(): #150
            if row["finish"] > 0: #Verify station is active, TODO:Delete previously active stations?????
                continue 
            FMISID = int(row['FMISID'])
            print(f"starting to do {FMISID}, progress: {index}/{len(FMIStations)}")
            try:
                weather = fmi.observation_by_station_id(FMISID)
                if weather is not None:
                    tmpDf = pd.DataFrame(data=[FMISID,weather.place,weather.lat,weather.lon,str(weather.data.time),*weather.data[1:]]).transpose()
                    cols = ["fmisid"] + list(weather._fields)[:-1] + list(weather.data._fields) 
                    tmpDf.columns = cols
                    AllStations = pd.concat([AllStations,tmpDf], ignore_index=True).reset_index(drop=True)
            except Exception as ex: pass#print(f"exception: {ex}")
        AllStations = AllStations.where(pd.notna(AllStations), None)
        for column in AllStations.columns:
            AllStations[column] = AllStations[column].map(normalize)
        message = {
        "timestamp": str(pd.to_datetime(dt.datetime.now())),
        "source": "FMI",
        "data": AllStations.to_dict(orient="records")
        }
        future = producer.send("rawData", value=message)
        future.get(timeout=10)
        producer.flush()
        producer.close()
    @task
    def SendDataToBigQuery():
        from kafka import KafkaConsumer
        import json
        import pandas as pd
        from datetime import datetime
        import pandas_gbq as pd_gbq
        rawDataConsumer = KafkaConsumer(
            'rawData',
            bootstrap_servers='kafka:29092',
            value_deserializer=lambda v: json.loads(v.decode('utf-8')),
            auto_offset_reset='earliest',  # start from earliest messages
            enable_auto_commit=True,
            group_id='temperature_group'
        )
        rawDatarecords = []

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
                        rawDestination,
                        project_id=projectId,
                        if_exists="replace",
                        credentials=credentials,
                        table_schema=table_schema,
                    )

                    print("upload done")
                    rawDataConsumer.close()
                except Exception as ex:
                    print(f"error in up {ex}")
                    rawDataConsumer.close()
        except Exception as ex:
            rawDataConsumer.close()
            print(f"Errror: {ex}")



    runTask = Runner()
    dataGetter = GetDataFromStations()
    dataSetter = SendDataToBigQuery()
    # runTask
    dataGetter >> dataSetter >> runTask