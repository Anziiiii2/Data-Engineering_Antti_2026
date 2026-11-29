import pandas as pd
import streamlit as st
from datetime import datetime
import altair as alt
import pydeck as pdk
import pandas_gbq as pd_gbq

from google.cloud import bigquery
from google.oauth2 import service_account

LongTermDataStations = [101194,101976,100968,101586,102033]

StationsCsv = pd.read_csv("../data/FMI_stations.csv")

dataset = "finalProject"
projectId = "dataanalysisproject-516017"
credentials = service_account.Credentials.from_service_account_file(
    '/home/antti/Code/School/Code/.env/dataanalysisproject-516017-51d885073c39.json',
)
# client = bigquery.Client(project=projectId,credentials=credentials)


# AllTables = client.list_tables(dataset=dataset)
# st.set_page_config(
#     page_title="Data engineering",
#     layout="wide",
# )
# AllTableNames = []
# TableInfos = pd.DataFrame()
# for table in AllTables:
#     # st.write("{}.{}.{}".format(table.project, table.dataset_id, table.table_id))
#     if "rawData" in table.table_id:continue
#     AllTableNames.append("{}.{}.{}".format(table.project, table.dataset_id, table.table_id))
#     # query = client.query(f"Select place from {fullName} LIMIT 1")
#     # TableReadableName = query.result()
#     # for row in TableReadableName:
#     #     st.write("row", row[0])
#     # break
# for name in AllTableNames:
#     tmpPd = pd.DataFrame(StationsCsv.loc[StationsCsv['FMISID'] == int(name.split(".")[-1])])
#     TableInfos = pd.concat([TableInfos,tmpPd])

credentials = service_account.Credentials.from_service_account_file(
    "/home/antti/Code/School/Code/.env/dataanalysisproject-516017-51d885073c39.json"
)

@st.cache_resource
def get_bigquery_client():
    return bigquery.Client(project=projectId, credentials=credentials)


@st.cache_data(ttl=300)
def get_table_stations():
    names = []
    for table in client.list_tables(dataset=dataset):
        if "rawData" not in table.table_id:
            #names.append(table.table_id)
            names.append("{}.{}.{}".format(table.project, table.dataset_id, table.table_id))

    result = pd.DataFrame()

    for name in names:
        try:
            rows = StationsCsv.loc[
                StationsCsv["FMISID"].astype(int) == int(name.split(".")[-1])
            ]
        except:continue
        rows["FullTableName"] = name
        result = pd.concat([result, rows])

    return result
@st.cache_data(ttl=300)
def load_historical_data(full_table_name):
    return pd_gbq.read_gbq(
        full_table_name,
        project_id=projectId,
        credentials=credentials,
    )

client = get_bigquery_client()
TableInfos = get_table_stations()
stations = TableInfos.copy()
stations["lat"] = pd.to_numeric(stations["lat"], errors="coerce")
stations["lon"] = pd.to_numeric(stations["lon"], errors="coerce")
stations = stations.dropna(subset=["lat", "lon"])

# Reset the selection if there are no stations.
if stations.empty:
    st.warning("No stations are available.")
    st.stop()

st.subheader("Weather stations")

view = pdk.ViewState(
    latitude=float(stations["lat"].mean()),
    longitude=float(stations["lon"].mean()),
    zoom=5,
    pitch=30,
)


tooltip = {
    "html": """
        <b>{Name}</b><br/>
        FMI station: {FMISID}<br/>
        Latitude: {lat}<br/>
        Longitude: {lon}<br/>
        Active since: {start}<br/>
        Finished: {finish}
    """,
    "style": {
        "backgroundColor": "#1f2937",
        "color": "white",
        "borderRadius": "6px",
    },
}

station_layer = pdk.Layer(
    "ScatterplotLayer",
    id="stations",
    data=stations,
    get_position="[lon, lat]",
    get_radius=5000,
    get_fill_color="[0, 120, 255, 180]",
    pickable=True,
)

map_event = st.pydeck_chart(
    pdk.Deck(
        layers=[station_layer],
        initial_view_state=view,
        tooltip=tooltip,
    ),
    key="station_map",
    on_select="rerun",
    selection_mode="single-object",
)


# Streamlit stores the selected map objects in session state.
selected = None
selection = getattr(map_event, "selection", None)

if selection is not None:
    objects = getattr(selection, "objects", None)

    if isinstance(selection, dict):
        objects = selection.get("objects", {})

    if isinstance(objects, dict):
        station_objects = objects.get("stations", [])
    else:
        station_objects = []

    if station_objects:
        selected = station_objects[0]
else:
    state = st.session_state.get("station_map")

    if hasattr(state, "selection"):
        objects = state.selection.get("objects", {})
        station_objects = objects.get("stations", [])

        if station_objects:
            selected = station_objects[0]

if selected:
    st.session_state.selected_station = selected

st.divider()
st.subheader("Historical weather data")

selected_station = st.session_state.get("selected_station")
if not selected_station:
    st.info("Click a station dot to view its historical data.")
else:
    st.markdown(
        f"### {selected_station.get('Name', 'Unknown station')}"
        f" ({selected_station.get('FMISID')})"
    )
    historical_data = load_historical_data(selected_station["FullTableName"])#= pd_gbq.read_gbq(selected_station.get("FullTableName"),project_id=projectId,credentials=credentials)
    print(type(historical_data['temperature'].iloc[0]))
    dict_columns = [
        column
        for column in historical_data.columns
        if historical_data[column].dropna().map(
            lambda record: (
                isinstance(record, dict)
                and record.get("value") is not None
                and not pd.isna(record.get("value"))
            )
            or (
                isinstance(record, (list, tuple))
                and len(record) >= 1
                and record[0] is not None
                and not pd.isna(record[0])
            )
        ).fillna(False).any()
    ]

    st.subheader("Select measurements")

    if not dict_columns:
        st.info("No measurements contain data.")
        st.stop()
    col_count = 3
    checkbox_columns = st.columns(col_count)

    selected_columns = []
    for index, column in enumerate(dict_columns):
        with checkbox_columns[index % col_count]:
            if st.checkbox(
                column,
                value=(column == "temperature"),
                key=f"show_{column}",
            ):
                selected_columns.append(column)

    if not selected_columns:
        st.info("Select at least one measurement.")
    else:
        plot_frames = []

        for column in selected_columns:
            values = []
            units = []

            for record in historical_data[column]:
                if isinstance(record, dict):
                    values.append(record.get("value"))
                    units.append(record.get("unit"))
                elif isinstance(record, (list, tuple)) and len(record) >= 2:
                    values.append(record[0])
                    units.append(record[1])
                else:
                    values.append(record)
                    units.append(None)

            # Use the first available unit for this measurement.
            unit = next(
                (str(item).strip() for item in units if item not in (None, "")),
                "",
            )
            measurement_label = f"{column} ({unit})" if unit else column

            plot_frames.append(
                pd.DataFrame({
                    "time": pd.to_datetime(
                        historical_data["time"],
                        utc=True,
                        errors="coerce",
                    ),
                    "measurement": measurement_label,
                    "value": pd.to_numeric(values, errors="coerce"),
                })
            )

        plot_data = pd.concat(plot_frames, ignore_index=True)
        plot_data = plot_data.dropna(subset=["time", "value"])

        chart = (
            alt.Chart(plot_data)
            .mark_line(point=True)
            .encode(
                x=alt.X("time:T", title="Time"),
                y=alt.Y("value:Q", title="Value"),
                color=alt.Color(
                    "measurement:N",
                    title="Measurement",
                ),
                tooltip=[
                    alt.Tooltip("time:T", title="Time"),
                    alt.Tooltip("measurement:N", title="Measurement"),
                    alt.Tooltip("value:Q", title="Value"),
                ],
            )
            .interactive()
        )

        st.altair_chart(chart, use_container_width=True)
st.divider()
st.subheader("Long-term station data")


@st.cache_data(ttl=300)
def load_all_long_term_data(table_names):
    frames = {}

    for table_name in table_names:
        try:
            frames[table_name] = pd_gbq.read_gbq(
                table_name,
                project_id=projectId,
                credentials=credentials,
            )
        except Exception as error:
            st.warning(f"Could not load {table_name}: {error}")

    return frames


long_term_tables = tuple(
    f"{projectId}.{dataset}.{station_id}LongTerm"
    for station_id in LongTermDataStations
)

with st.spinner("Loading all long-term station data..."):
    long_term_frames = load_all_long_term_data(long_term_tables)

station_options = []
for station_id in LongTermDataStations:
    station_row = StationsCsv[
        StationsCsv["FMISID"].astype(str) == str(station_id)
    ]

    name = (
        station_row.iloc[0]["Name"]
        if not station_row.empty
        else f"Station {station_id}"
    )
    station_options.append(
        (f"{name} ({station_id})", station_id)
    )

selected_label = st.selectbox(
    "Long-term station",
    options=[item[0] for item in station_options],
)

selected_station_id = dict(station_options)[selected_label]
table_name = (
    f"{projectId}.{dataset}.{selected_station_id}LongTerm"
)
long_term_data = long_term_frames.get(table_name)

if long_term_data is None or long_term_data.empty:
    st.info("No long-term data is available for this station.")
    st.stop()

long_term_data = long_term_data.copy()
long_term_data["time"] = pd.to_datetime(
    long_term_data["time"],
    utc=True,
    errors="coerce",
)
long_term_data = long_term_data.dropna(subset=["time"])

if long_term_data.empty:
    st.warning("The long-term data does not contain valid timestamps.")
    st.stop()

minimum_date = long_term_data["time"].min().date()
maximum_date = long_term_data["time"].max().date()

date_range = st.date_input(
    "Select date range",
    value=(minimum_date, maximum_date),
    min_value=minimum_date,
    max_value=maximum_date,
)

if len(date_range) == 2:
    start_date, end_date = date_range
else:
    st.info("Select both a start and end date.")
    st.stop()

start_time = pd.Timestamp(start_date, tz="UTC")
end_time = pd.Timestamp(end_date, tz="UTC") + pd.Timedelta(days=1)

filtered_data = long_term_data[
    (long_term_data["time"] >= start_time)
    & (long_term_data["time"] < end_time)
]

dict_columns = [
    column
    for column in filtered_data.columns
    if column != "time"
    and filtered_data[column].dropna().map(
        lambda record: (
            isinstance(record, dict)
            and record.get("value") is not None
            and not pd.isna(record.get("value"))
        )
        or (
            isinstance(record, (list, tuple))
            and len(record) >= 1
            and record[0] is not None
            and not pd.isna(record[0])
        )
    ).fillna(False).any()
]

if not dict_columns:
    st.info("No measurement columns contain data in this date range.")
    st.stop()

selected_measurements = st.multiselect(
    "Measurements",
    options=dict_columns,
    default=dict_columns,
)

if not selected_measurements:
    st.info("Select at least one measurement.")
else:
    plot_frames = []

    for column in selected_measurements:
        values = []
        units = []

        for record in filtered_data[column]:
            if isinstance(record, dict):
                values.append(record.get("value"))
                units.append(record.get("unit"))
            elif isinstance(record, (list, tuple)) and len(record) >= 2:
                values.append(record[0])
                units.append(record[1])
            else:
                values.append(record)
                units.append(None)

        unit = next(
            (
                str(item).strip()
                for item in units
                if item not in (None, "")
            ),
            "",
        )
        measurement_label = (
            f"{column} ({unit})"
            if unit
            else column
        )

        plot_frames.append(
            pd.DataFrame({
                "time": filtered_data["time"].values,
                "measurement": measurement_label,
                "value": pd.to_numeric(values, errors="coerce"),
            })
        )

    plot_data = pd.concat(plot_frames, ignore_index=True)
    plot_data = plot_data.dropna(subset=["time", "value"])

    if plot_data.empty:
        st.info("No plottable values were found.")
    else:
        chart = (
            alt.Chart(plot_data)
            .mark_line(point=True)
            .encode(
                x=alt.X("time:T", title="Time"),
                y=alt.Y("value:Q", title="Value"),
                color=alt.Color(
                    "measurement:N",
                    title="Measurement",
                ),
                tooltip=[
                    alt.Tooltip("time:T", title="Time"),
                    alt.Tooltip("measurement:N", title="Measurement"),
                    alt.Tooltip("value:Q", title="Value"),
                ],
            )
            .interactive()
        )

        st.altair_chart(chart, use_container_width=True)