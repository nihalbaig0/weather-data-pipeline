-- Runs in postgres (db) container on first init only (when data dir is empty).
-- If postgres/data already exists, run this manually once as db_user.
CREATE USER airflow WITH PASSWORD 'airflow';
CREATE DATABASE airflow_db OWNER airflow; 