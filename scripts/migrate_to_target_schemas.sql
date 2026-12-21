-- One-time move from workspace.default.<target>_* to workspace.<target>.*
-- Run in the Databricks SQL editor. Nothing here drops or changes the old tables.
-- Do NOT "Run all": select and run each step at its own time.
--
-- Clones do not copy table grants. If anyone other than you runs the jobs or reads
-- the dashboards, compare SHOW GRANTS ON SCHEMA workspace.default with the new
-- schemas and grant what is missing.

-- STEP 1: run before the first dev deploy and before merging. If a job creates a
-- new table first, CREATE TABLE IF NOT EXISTS skips the copy without an error.
CREATE SCHEMA IF NOT EXISTS workspace.dev;
CREATE SCHEMA IF NOT EXISTS workspace.prod;

CREATE TABLE IF NOT EXISTS workspace.prod.hourly_weather_report DEEP CLONE workspace.default.prod_hourly_weather_report;
CREATE TABLE IF NOT EXISTS workspace.prod.reddit_data DEEP CLONE workspace.default.prod_reddit_data;
CREATE TABLE IF NOT EXISTS workspace.prod.reddit_data_comments DEEP CLONE workspace.default.prod_reddit_data_comments;

-- Optional dev history. workspace.default.dev_reddit_data_comments does not exist,
-- so its line stays commented out; the dev job creates that table.
CREATE TABLE IF NOT EXISTS workspace.dev.hourly_weather_report DEEP CLONE workspace.default.dev_hourly_weather_report;
CREATE TABLE IF NOT EXISTS workspace.dev.reddit_data DEEP CLONE workspace.default.dev_reddit_data;
-- CREATE TABLE IF NOT EXISTS workspace.dev.reddit_data_comments DEEP CLONE workspace.default.dev_reddit_data_comments;

-- STEP 2: run ONLY after the prod deploy has finished, to copy weather rows that the
-- old job wrote after step 1. It only inserts missing rows, so it is safe to rerun.
MERGE INTO workspace.prod.hourly_weather_report AS target
USING (
  SELECT * FROM workspace.default.prod_hourly_weather_report
  QUALIFY row_number() OVER (PARTITION BY station_id, observation_timestamp ORDER BY ingested_at DESC) = 1
) AS source
ON target.station_id = source.station_id AND target.observation_timestamp = source.observation_timestamp
WHEN NOT MATCHED THEN INSERT *;

-- Check: missing_rows must be 0.
SELECT count(*) AS missing_rows
FROM workspace.default.prod_hourly_weather_report AS o
LEFT ANTI JOIN workspace.prod.hourly_weather_report AS n
  ON o.station_id = n.station_id AND o.observation_timestamp = n.observation_timestamp;
