-- =============================================================================
-- Unity Catalog bootstrap - Databricks Free Edition
-- Run once in: Databricks UI -> SQL Editor (Serverless Starter Warehouse)
--
-- Creates:  catalog erp_lakehouse
--           schemas landing | bronze | silver | gold
--           managed volume  erp_lakehouse.landing.raw_files
--           -> /Volumes/erp_lakehouse/landing/raw_files/<source>/<entity>/ref_date=YYYY-MM-DD/
--
-- If CREATE CATALOG fails with a permission error, skip step 1, replace
-- `erp_lakehouse` with the built-in `workspace` catalog everywhere below, and
-- set DATABRICKS_CATALOG=workspace in .env.
-- =============================================================================

-- 1) Catalog --------------------------------------------------------------------
CREATE CATALOG IF NOT EXISTS erp_lakehouse
  COMMENT 'ERP & Supply Chain Medallion Lakehouse (portfolio project)';

USE CATALOG erp_lakehouse;

-- 2) Medallion schemas ----------------------------------------------------------
CREATE SCHEMA IF NOT EXISTS landing COMMENT 'Raw daily files uploaded by Airflow (UC Volume)';
CREATE SCHEMA IF NOT EXISTS bronze  COMMENT 'Raw Delta tables + audit metadata, partitioned by _ref_date';
CREATE SCHEMA IF NOT EXISTS silver  COMMENT 'Cleaned/conformed tables, SCD2 dimensions and DQ quarantine';
CREATE SCHEMA IF NOT EXISTS gold    COMMENT 'Star schema facts/dimensions and business marts';

-- 3) Landing volume (file drop target for databricks-sdk files.upload) -----------
CREATE VOLUME IF NOT EXISTS landing.raw_files
  COMMENT 'Daily Parquet batches: <source>/<entity>/ref_date=YYYY-MM-DD/';

-- 4) Sanity checks ----------------------------------------------------------------
SHOW SCHEMAS IN erp_lakehouse;
SHOW VOLUMES IN erp_lakehouse.landing;
