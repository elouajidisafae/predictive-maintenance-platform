CREATE DATABASE IF NOT EXISTS cmapss_raw;

CREATE EXTERNAL TABLE IF NOT EXISTS cmapss_raw.fd001_train (
    engine_id INT,
    cycle INT,
    operational_setting_1 DOUBLE,
    operational_setting_2 DOUBLE,
    operational_setting_3 DOUBLE,
    sensor_1 DOUBLE,
    sensor_2 DOUBLE,
    sensor_3 DOUBLE,
    sensor_4 DOUBLE,
    sensor_5 DOUBLE,
    sensor_6 DOUBLE,
    sensor_7 DOUBLE,
    sensor_8 DOUBLE,
    sensor_9 DOUBLE,
    sensor_10 DOUBLE,
    sensor_11 DOUBLE,
    sensor_12 DOUBLE,
    sensor_13 DOUBLE,
    sensor_14 DOUBLE,
    sensor_15 DOUBLE,
    sensor_16 DOUBLE,
    sensor_17 DOUBLE,
    sensor_18 DOUBLE,
    sensor_19 DOUBLE,
    sensor_20 DOUBLE,
    sensor_21 DOUBLE
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION 'hdfs://namenode:8020/data/raw/cmapss/fd001/train';

CREATE EXTERNAL TABLE IF NOT EXISTS cmapss_raw.fd001_test (
    engine_id INT,
    cycle INT,
    operational_setting_1 DOUBLE,
    operational_setting_2 DOUBLE,
    operational_setting_3 DOUBLE,
    sensor_1 DOUBLE,
    sensor_2 DOUBLE,
    sensor_3 DOUBLE,
    sensor_4 DOUBLE,
    sensor_5 DOUBLE,
    sensor_6 DOUBLE,
    sensor_7 DOUBLE,
    sensor_8 DOUBLE,
    sensor_9 DOUBLE,
    sensor_10 DOUBLE,
    sensor_11 DOUBLE,
    sensor_12 DOUBLE,
    sensor_13 DOUBLE,
    sensor_14 DOUBLE,
    sensor_15 DOUBLE,
    sensor_16 DOUBLE,
    sensor_17 DOUBLE,
    sensor_18 DOUBLE,
    sensor_19 DOUBLE,
    sensor_20 DOUBLE,
    sensor_21 DOUBLE
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION 'hdfs://namenode:8020/data/raw/cmapss/fd001/test';

CREATE EXTERNAL TABLE IF NOT EXISTS cmapss_raw.fd001_rul (
    engine_id INT,
    rul INT
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION 'hdfs://namenode:8020/data/raw/cmapss/fd001/rul';
