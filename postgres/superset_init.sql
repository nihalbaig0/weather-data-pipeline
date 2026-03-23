-- Runs in postgres (db) container on first init only (when data dir is empty).
-- If postgres/data already exists, run this manually once as db_user.
CREATE USER superset WITH PASSWORD 'superset';
CREATE DATABASE superset_db OWNER superset; 

CREATE USER example WITH PASSWORD 'example';
CREATE DATABASE example_db OWNER example; 