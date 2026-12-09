-- Run once during initialization of a fresh container volume.
-- PG mode preserves explicit null versus empty string from the handoff contract.
CREATE DATABASE movie_warehouse WITH OWNER gaussdb ENCODING 'UTF8' DBCOMPATIBILITY 'PG';
