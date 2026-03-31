import os

import pandas as pd
import plotly.express as px
import streamlit as st
from sqlalchemy import create_engine

DB_HOST = os.getenv("POSTGRES_HOST", "postgres")
DB_PORT = os.getenv("POSTGRES_PORT", "5432")
DB_NAME = os.getenv("POSTGRES_DB", "postgres")
DB_USER = os.getenv("POSTGRES_USER", "postgres")
DB_PASSWORD = os.getenv("POSTGRES_PASSWORD", "postgres")

st.set_page_config(
    page_title="Road Accident Analytics Dashboard",
    page_icon=":bar_chart:",
    layout="wide",
)


@st.cache_resource
def get_engine():
    return create_engine(
        f"postgresql+psycopg2://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
    )


@st.cache_data(ttl=30)
def load_data(query: str) -> pd.DataFrame:
    return pd.read_sql(query, get_engine())


st.title("Real-Time Road Accident Analytics Dashboard")
st.caption(
    "Streaming analytics powered by Redpanda, Flink, Postgres, Kestra, and Streamlit."
)

overview_col_1, overview_col_2, overview_col_3 = st.columns(3)

city_totals = load_data(
    """
    SELECT city, accident_count
    FROM accidents_by_city
    ORDER BY accident_count DESC, city ASC
    """
)

severity_totals = load_data(
    """
    SELECT accident_severity, accident_count
    FROM accidents_by_severity
    ORDER BY accident_count DESC, accident_severity ASC
    """
)

daily_city = load_data(
    """
    WITH top_cities AS (
        SELECT city
        FROM accidents_by_city
        ORDER BY accident_count DESC, city ASC
        LIMIT 5
    )
    SELECT
        window_start,
        city,
        accident_count
    FROM accidents_by_city_daily
    WHERE city IN (SELECT city FROM top_cities)
    ORDER BY window_start ASC, city ASC
    """
)

weather_6h = load_data(
    """
    SELECT
        window_start,
        weather,
        accident_count
    FROM accidents_by_weather_6h
    ORDER BY window_start ASC, weather ASC
    """
)

overview_col_1.metric("Cities Covered", int(city_totals.shape[0]))
overview_col_2.metric("Severity Buckets", int(severity_totals.shape[0]))
overview_col_3.metric("Top City Accidents", int(city_totals["accident_count"].max()))

left_col, right_col = st.columns(2)

with left_col:
    st.subheader("Accident Severity Distribution")
    severity_chart = px.bar(
        severity_totals,
        x="accident_severity",
        y="accident_count",
        color="accident_severity",
        labels={
            "accident_severity": "Severity",
            "accident_count": "Accident Count",
        },
        title="Distribution of accidents across severity categories",
    )
    severity_chart.update_layout(showlegend=False)
    st.plotly_chart(severity_chart, use_container_width=True)

with right_col:
    st.subheader("Daily Trend for Top Cities")
    daily_city_chart = px.line(
        daily_city,
        x="window_start",
        y="accident_count",
        color="city",
        markers=True,
        labels={
            "window_start": "Window Start",
            "accident_count": "Accident Count",
            "city": "City",
        },
        title="Accident counts over time for the top 5 cities",
    )
    st.plotly_chart(daily_city_chart, use_container_width=True)

bottom_left, bottom_right = st.columns(2)

with bottom_left:
    st.subheader("Accidents by City")
    city_chart = px.bar(
        city_totals,
        x="accident_count",
        y="city",
        orientation="h",
        labels={"accident_count": "Accident Count", "city": "City"},
        title="Current accident distribution across cities",
    )
    city_chart.update_layout(yaxis={"categoryorder": "total ascending"})
    st.plotly_chart(city_chart, use_container_width=True)

with bottom_right:
    st.subheader("Weather Trend in 6-Hour Windows")
    weather_chart = px.line(
        weather_6h,
        x="window_start",
        y="accident_count",
        color="weather",
        markers=True,
        labels={
            "window_start": "Window Start",
            "accident_count": "Accident Count",
            "weather": "Weather",
        },
        title="Accident counts by weather across 6-hour windows",
    )
    st.plotly_chart(weather_chart, use_container_width=True)
