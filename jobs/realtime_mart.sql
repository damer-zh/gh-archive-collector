-- Create lake_ice using the DataLakeCatalog connection from the course stand.
CREATE DATABASE IF NOT EXISTS mart;
CREATE OR REPLACE VIEW mart.events_rt AS
SELECT window_start, window_end, event_type, events, unique_repositories, avg_repo_id
FROM lake_ice.`clean.events_rt`;
