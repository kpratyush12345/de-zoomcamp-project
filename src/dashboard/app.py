import os
from datetime import date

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
    page_title="Real-Time Accident Analytics Dashboard",
    page_icon="🚗",
    layout="wide",
)


@st.cache_resource
def get_engine():
    """Create a reusable SQLAlchemy engine for the dashboard."""
    return create_engine(
        f"postgresql+psycopg2://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
    )


@st.cache_data(ttl=30)
def load_data(query: str) -> pd.DataFrame:
    """Load a query result into a dataframe and cache it briefly."""
    return pd.read_sql_query(query, get_engine())


@st.cache_data(ttl=30)
def load_table(table_name: str) -> pd.DataFrame:
    """Convenience wrapper for loading full tables."""
    return load_data(f"SELECT * FROM {table_name}")


def apply_city_filter(df: pd.DataFrame, selected_cities: list[str]) -> pd.DataFrame:
    if "city" in df.columns and selected_cities:
        return df[df["city"].isin(selected_cities)].copy()
    return df.copy()


def apply_severity_filter(
    df: pd.DataFrame, selected_severities: list[str]
) -> pd.DataFrame:
    if "accident_severity" in df.columns and selected_severities:
        return df[df["accident_severity"].isin(selected_severities)].copy()
    return df.copy()


def apply_date_filter(df: pd.DataFrame, start_date: date, end_date: date) -> pd.DataFrame:
    if "window_start" not in df.columns:
        return df.copy()

    filtered = df.copy()
    filtered["window_start"] = pd.to_datetime(filtered["window_start"])
    filtered["window_end"] = pd.to_datetime(filtered["window_end"])
    return filtered[
        filtered["window_start"].dt.date.between(start_date, end_date)
    ].copy()


def build_filtered_datasets(
    selected_cities: list[str],
    selected_severities: list[str],
    start_date: date,
    end_date: date,
) -> dict[str, pd.DataFrame]:
    """Load source tables once and apply only the filters relevant to each table."""
    data = {
        "city": apply_city_filter(load_table("accidents_by_city"), selected_cities),
        "severity": apply_severity_filter(
            load_table("accidents_by_severity"), selected_severities
        ),
        "cause": load_table("accidents_by_cause"),
        "hour": load_table("accidents_by_hour"),
        "weather": load_table("accidents_by_weather"),
        "state": load_table("accidents_by_state"),
        "city_daily": apply_date_filter(
            apply_city_filter(load_table("accidents_by_city_daily"), selected_cities),
            start_date,
            end_date,
        ),
        "severity_daily": apply_date_filter(
            apply_severity_filter(
                load_table("accidents_by_severity_daily"), selected_severities
            ),
            start_date,
            end_date,
        ),
        "weather_6h": apply_date_filter(
            load_table("accidents_by_weather_6h"), start_date, end_date
        ),
    }
    return data


st.title("🚗 Real-Time Accident Analytics Dashboard")
st.caption(
    "Live dashboard powered by a Redpanda → Flink → Postgres streaming pipeline orchestrated with Kestra."
)

if st.sidebar.button("Refresh data"):
    load_data.clear()
    load_table.clear()
    st.rerun()

st.sidebar.header("Filters")

city_options = load_data(
    """
    SELECT city
    FROM accidents_by_city
    ORDER BY city ASC
    """
)["city"].tolist()

severity_options = load_data(
    """
    SELECT accident_severity
    FROM accidents_by_severity
    ORDER BY accident_severity ASC
    """
)["accident_severity"].tolist()

date_bounds = load_data(
    """
    SELECT
      MIN(window_start)::date AS min_date,
      MAX(window_start)::date AS max_date
    FROM accidents_by_city_daily
    """
)

default_start = date_bounds.loc[0, "min_date"]
default_end = date_bounds.loc[0, "max_date"]


def normalize_date_range(
    selected_value,
    fallback_start: date,
    fallback_end: date,
) -> tuple[date, date]:
    """Normalize Streamlit date_input output into a safe start/end tuple."""
    if isinstance(selected_value, tuple) and len(selected_value) == 2:
        start_value, end_value = selected_value
    else:
        start_value = fallback_start
        end_value = fallback_end

    if start_value > end_value:
        start_value, end_value = end_value, start_value

    return start_value, end_value

selected_cities = st.sidebar.multiselect("City", city_options)
selected_severities = st.sidebar.multiselect("Severity", severity_options)
selected_dates = st.sidebar.date_input(
    "Date range",
    value=(default_start, default_end),
)
start_date, end_date = normalize_date_range(
    selected_dates, default_start, default_end
)

datasets = build_filtered_datasets(
    selected_cities, selected_severities, start_date, end_date
)

city_df = datasets["city"]
severity_df = datasets["severity"]
hour_df = datasets["hour"]
city_daily_df = datasets["city_daily"]
weather_6h_df = datasets["weather_6h"]

# Top-level KPIs
total_accidents = int(city_df["accident_count"].sum()) if not city_df.empty else 0

fatal_accidents = 0
if not severity_df.empty:
    fatal_rows = severity_df[
        severity_df["accident_severity"].str.lower() == "fatal"
    ]
    fatal_accidents = int(fatal_rows["accident_count"].sum()) if not fatal_rows.empty else 0

top_city = "N/A"
if not city_df.empty:
    top_city = city_df.sort_values("accident_count", ascending=False).iloc[0]["city"]

peak_hour = "N/A"
if not hour_df.empty:
    peak_hour = int(hour_df.sort_values("accident_count", ascending=False).iloc[0]["hour"])

col1, col2, col3, col4 = st.columns(4)
col1.metric("Total Accidents", f"{total_accidents:,}")
col2.metric("Fatal Accidents", f"{fatal_accidents:,}")
col3.metric("Top City", str(top_city))
col4.metric("Peak Hour", str(peak_hour))

# Row 2: City + Severity
row2_col1, row2_col2 = st.columns(2)

with row2_col1:
    st.subheader("Accidents by City")
    city_chart_df = city_df.sort_values("accident_count", ascending=False)
    city_chart = px.bar(
        city_chart_df,
        x="city",
        y="accident_count",
        color="accident_count",
        color_continuous_scale="Blues",
        title="Categorical distribution of accident counts by city",
        labels={"city": "City", "accident_count": "Accident Count"},
    )
    city_chart.update_layout(coloraxis_showscale=False)
    st.plotly_chart(city_chart, use_container_width=True)

with row2_col2:
    st.subheader("Severity Distribution")
    severity_chart_df = severity_df.sort_values("accident_count", ascending=False)
    severity_chart = px.pie(
        severity_chart_df,
        names="accident_severity",
        values="accident_count",
        title="Categorical distribution of accident severity",
        hole=0.35,
    )
    st.plotly_chart(severity_chart, use_container_width=True)

# Row 3: Trend + Hour
row3_col1, row3_col2 = st.columns(2)

with row3_col1:
    st.subheader("Daily Trend")
    daily_trend_df = city_daily_df.copy()
    if not daily_trend_df.empty:
        daily_trend_df["window_start"] = pd.to_datetime(daily_trend_df["window_start"])
        daily_trend_df = (
            daily_trend_df.groupby("window_start", as_index=False)["accident_count"]
            .sum()
            .sort_values("window_start")
        )

    daily_trend_chart = px.line(
        daily_trend_df,
        x="window_start",
        y="accident_count",
        markers=True,
        title="Temporal distribution of accidents across daily windows",
        labels={"window_start": "Date", "accident_count": "Accident Count"},
    )
    st.plotly_chart(daily_trend_chart, use_container_width=True)

with row3_col2:
    st.subheader("Peak Hour Analysis")
    peak_hour_chart_df = hour_df.sort_values("hour")
    peak_hour_chart = px.bar(
        peak_hour_chart_df,
        x="hour",
        y="accident_count",
        title="Accident distribution across the day",
        labels={"hour": "Hour of Day", "accident_count": "Accident Count"},
        color="accident_count",
        color_continuous_scale="Oranges",
    )
    peak_hour_chart.update_layout(coloraxis_showscale=False)
    st.plotly_chart(peak_hour_chart, use_container_width=True)

# Row 4: Weather trend
st.subheader("Weather Trend")
weather_chart_df = weather_6h_df.copy()
if not weather_chart_df.empty:
    weather_chart_df["window_start"] = pd.to_datetime(weather_chart_df["window_start"])

weather_chart = px.line(
    weather_chart_df,
    x="window_start",
    y="accident_count",
    color="weather",
    markers=True,
    title="Weather-driven accident counts over 6-hour windows",
    labels={
        "window_start": "Window Start",
        "accident_count": "Accident Count",
        "weather": "Weather",
    },
)
st.plotly_chart(weather_chart, use_container_width=True)
