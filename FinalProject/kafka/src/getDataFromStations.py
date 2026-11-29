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
# producer = KafkaProducer(bootstrap_servers="localhost:9092")
producer = KafkaProducer(bootstrap_servers="localhost:9091",value_serializer=lambda v: json.dumps(v).encode("utf-8"))

# FMIStations = pd.read_csv("../data/FMI_stationsorig.csv",encoding="latin-1",delimiter=",")
# FMIStations.to_csv("../data/FMI_stations.csv", index=False, encoding="utf-8")
FMIStations = pd.read_csv("../data/FMI_stations.csv",delimiter=",")
print(FMIStations)
# while True:
AllStations = pd.DataFrame()
def normalize(value):
    if isinstance(value, Value):
        try:
            if math.isfinite(value.value):
                pass
            else:
                toReturn = {"value":"None","unit":str(value.unit)}
                # toReturn = Value(value=None,unit=value.unit)
                return toReturn
        except:
            toReturn = {"value":"None","unit":str(value.unit)}
            # toReturn = Value(value=None,unit=value.unit)
            return toReturn
    try:
        return {"value":float(value.value),"unit":str(value.unit)}

        # return [float(value.value),str(value.unit)] #value
    except:
        # print(value)
        return value
for index,row in FMIStations.iterrows(): #150
    if row["finish"] > 0: #Verify station is active, TODO:Delete previously active stations?????
        continue 
    FMISID = int(row['FMISID'])
    try:
        weather = fmi.observation_by_station_id(FMISID)
        if weather is not None:
            tmpDf = pd.DataFrame(data=[FMISID,weather.place,weather.lat,weather.lon,str(weather.data.time),*weather.data[1:]]).transpose()
            cols = ["fmisid"] + list(weather._fields)[:-1] + list(weather.data._fields) 
            tmpDf.columns = cols
            AllStations = pd.concat([AllStations,tmpDf], ignore_index=True).reset_index(drop=True)
            # print("All stations", AllStations)
    except Exception as ex:continue
AllStations = AllStations.where(pd.notna(AllStations), None)
for column in AllStations.columns:
    AllStations[column] = AllStations[column].map(normalize)
print(len(AllStations))
message = {
"timestamp": str(pd.to_datetime(dt.datetime.now())),
"source": "FMI",
"data": AllStations.to_dict(orient="records")
}

print("Messaee",message)
producer.send("rawData", value=message)
print("Sent:", message)




            # #TODO: MOVE TO DAG
            # if FMISID in LongTermDataStations:
            #     message = {
            #     "timestamp": str(pd.to_datetime(weather.data.time)),
            #     "location": weather.place,
            #     "source": "FMI",
            #     'latitude': weather.lat,
            #     'longitude': weather.lon,
            #     "temperature": weather.data.temperature.value,
            #     "humidity": weather.data.humidity.value
            #     }
            #     print(weather)
            #     print(message)
            #     print(weather.data)
            # message = {
            # "timestamp": str(pd.to_datetime(weather.data.time)),
            # "location": weather.place,
            # "source": "FMI",
            # 'latitude': weather.lat,
            # 'longitude': weather.lon,
            # "temperature": weather.data.temperature.value,
            # "humidity": weather.data.humidity.value,
            # "cloudCoverage": weather.data.cloud_cover.value,
            # "dewPoint": weather.data.dew_point.value,
            # "windSpeed": weather.data.wind_speed.value,
            # "windGust": weather.data.wind_gust.value,
            # "windDirection": weather.data.wind_direction.value,
            # "feelsLike": weather.data.feels_like.value
            # }
            # print(weather)
            # print(message)
            # print(weather.data)
            # producer.send("dailyObservation", value=message)
            # print("Sent:", message)




