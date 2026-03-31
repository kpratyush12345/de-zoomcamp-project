import os

from pyflink.table import EnvironmentSettings, TableEnvironment

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "redpanda:9092")
TOPIC = os.getenv("ACCIDENTS_TOPIC", "accidents")
POSTGRES_URL = os.getenv("POSTGRES_URL", "jdbc:postgresql://postgres:5432/postgres")
POSTGRES_USER = os.getenv("POSTGRES_USER", "postgres")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "postgres")

env_settings = EnvironmentSettings.in_streaming_mode()
t_env = TableEnvironment.create(env_settings)

# Kafka source table
t_env.execute_sql(f"""
CREATE TABLE accidents_source (
    accident_id INT,
    city STRING,
    state STRING,
    `date` STRING,
    `time` STRING,
    `hour` INT,
    `weather` STRING,
    `cause` STRING,
    accident_severity STRING,
    event_ts AS TO_TIMESTAMP(CONCAT(`date`, ' ', `time`), 'yyyy-MM-dd H:mm'),
    WATERMARK FOR event_ts AS event_ts - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = '{TOPIC}',
    'properties.bootstrap.servers' = '{KAFKA_BROKER}',
    'properties.group.id' = 'flink-group',
    'format' = 'json',
    'scan.startup.mode' = 'earliest-offset'
)
""")

# Postgres sink
t_env.execute_sql(f"""
CREATE TABLE accidents_by_city (
    `city` STRING,
    accident_count BIGINT,
    PRIMARY KEY (`city`) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = '{POSTGRES_URL}',
    'table-name' = 'accidents_by_city',
    'username' = '{POSTGRES_USER}',
    'password' = '{POSTGRES_PASSWORD}'
)
""")

t_env.execute_sql(f"""
CREATE TABLE accidents_by_severity (
    `accident_severity` STRING,
    accident_count BIGINT,
    PRIMARY KEY (`accident_severity`) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = '{POSTGRES_URL}',
    'table-name' = 'accidents_by_severity',
    'username' = '{POSTGRES_USER}',
    'password' = '{POSTGRES_PASSWORD}'
)
""")

t_env.execute_sql(f"""
CREATE TABLE accidents_by_cause (
    `cause` STRING,
    accident_count BIGINT,
    PRIMARY KEY (`cause`) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = '{POSTGRES_URL}',
    'table-name' = 'accidents_by_cause',
    'username' = '{POSTGRES_USER}',
    'password' = '{POSTGRES_PASSWORD}'
)
""")

t_env.execute_sql(f"""
CREATE TABLE accidents_by_hour (
    `hour` INT,
    accident_count BIGINT,
    PRIMARY KEY (`hour`) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = '{POSTGRES_URL}',
    'table-name' = 'accidents_by_hour',
    'username' = '{POSTGRES_USER}',
    'password' = '{POSTGRES_PASSWORD}'
)
""")

t_env.execute_sql(f"""
CREATE TABLE accidents_by_weather (
    `weather` STRING,
    accident_count BIGINT,
    PRIMARY KEY (`weather`) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = '{POSTGRES_URL}',
    'table-name' = 'accidents_by_weather',
    'username' = '{POSTGRES_USER}',
    'password' = '{POSTGRES_PASSWORD}'
)
""")

t_env.execute_sql(f"""
CREATE TABLE accidents_by_state (
    `state` STRING,
    accident_count BIGINT,
    PRIMARY KEY (`state`) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = '{POSTGRES_URL}',
    'table-name' = 'accidents_by_state',
    'username' = '{POSTGRES_USER}',
    'password' = '{POSTGRES_PASSWORD}'
)
""")

t_env.execute_sql(f"""
CREATE TABLE accidents_by_city_daily (
    window_start TIMESTAMP(3),
    window_end TIMESTAMP(3),
    `city` STRING,
    accident_count BIGINT,
    PRIMARY KEY (window_start, `city`) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = '{POSTGRES_URL}',
    'table-name' = 'accidents_by_city_daily',
    'username' = '{POSTGRES_USER}',
    'password' = '{POSTGRES_PASSWORD}'
)
""")

t_env.execute_sql(f"""
CREATE TABLE accidents_by_severity_daily (
    window_start TIMESTAMP(3),
    window_end TIMESTAMP(3),
    `accident_severity` STRING,
    accident_count BIGINT,
    PRIMARY KEY (window_start, `accident_severity`) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = '{POSTGRES_URL}',
    'table-name' = 'accidents_by_severity_daily',
    'username' = '{POSTGRES_USER}',
    'password' = '{POSTGRES_PASSWORD}'
)
""")

t_env.execute_sql(f"""
CREATE TABLE accidents_by_weather_6h (
    window_start TIMESTAMP(3),
    window_end TIMESTAMP(3),
    `weather` STRING,
    accident_count BIGINT,
    PRIMARY KEY (window_start, `weather`) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = '{POSTGRES_URL}',
    'table-name' = 'accidents_by_weather_6h',
    'username' = '{POSTGRES_USER}',
    'password' = '{POSTGRES_PASSWORD}'
)
""")

statement_set = t_env.create_statement_set()

statement_set.add_insert_sql("""
INSERT INTO accidents_by_city
SELECT
    `city`,
    COUNT(*) as accident_count
FROM accidents_source
GROUP BY `city`
""")

statement_set.add_insert_sql("""
INSERT INTO accidents_by_severity
SELECT
    `accident_severity`,
    COUNT(*) as accident_count
FROM accidents_source
GROUP BY `accident_severity`
""")

statement_set.add_insert_sql("""
INSERT INTO accidents_by_cause
SELECT
    `cause`,
    COUNT(*) as accident_count
FROM accidents_source
GROUP BY `cause`
""")

statement_set.add_insert_sql("""
INSERT INTO accidents_by_hour
SELECT
    `hour`,
    COUNT(*) as accident_count
FROM accidents_source
GROUP BY `hour`
""")

statement_set.add_insert_sql("""
INSERT INTO accidents_by_weather
SELECT
    `weather`,
    COUNT(*) as accident_count
FROM accidents_source
GROUP BY `weather`
""")

statement_set.add_insert_sql("""
INSERT INTO accidents_by_state
SELECT
    `state`,
    COUNT(*) as accident_count
FROM accidents_source
GROUP BY `state`
""")

statement_set.add_insert_sql("""
INSERT INTO accidents_by_city_daily
SELECT
    window_start,
    window_end,
    `city`,
    COUNT(*) as accident_count
FROM TABLE(
    TUMBLE(TABLE accidents_source, DESCRIPTOR(event_ts), INTERVAL '1' DAY)
)
GROUP BY window_start, window_end, `city`
""")

statement_set.add_insert_sql("""
INSERT INTO accidents_by_severity_daily
SELECT
    window_start,
    window_end,
    `accident_severity`,
    COUNT(*) as accident_count
FROM TABLE(
    TUMBLE(TABLE accidents_source, DESCRIPTOR(event_ts), INTERVAL '1' DAY)
)
GROUP BY window_start, window_end, `accident_severity`
""")

statement_set.add_insert_sql("""
INSERT INTO accidents_by_weather_6h
SELECT
    window_start,
    window_end,
    `weather`,
    COUNT(*) as accident_count
FROM TABLE(
    TUMBLE(TABLE accidents_source, DESCRIPTOR(event_ts), INTERVAL '6' HOUR)
)
GROUP BY window_start, window_end, `weather`
""")

statement_set.execute()
