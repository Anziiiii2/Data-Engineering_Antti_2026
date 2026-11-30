import pandas as pd

df_visu = pd.read_json("../data/combined.json")
import streamlit as st
st.title('TrainingData')
#Select the column we wish to plot
columns = st.multiselect('Name',(df_visu).columns, key = 'line_selector')

#Plot the line chart
st.line_chart(df_visu, x = columns[0],y = columns[1:])
