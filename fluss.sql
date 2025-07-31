-- Fluss demo SQL script
-- This script creates Fluss tables, sets up CDC ingestion from MySQL,
-- and implements streaming computations for bill_count features

-- First, create MySQL CDC source tables in default catalog
-- Default catalog supports all connector types

-- Drop existing tables if they exist (for clean re-runs)
DROP TABLE IF EXISTS mysql_loan;
DROP TABLE IF EXISTS mysql_bill;
DROP TABLE IF EXISTS mysql_bill_count_sink;

-- Create MySQL CDC source table for loan
CREATE TABLE mysql_loan (
    id BIGINT,
    loan_id STRING,
    loan_principal DECIMAL(20, 2),
    refunded_principal DECIMAL(20, 2),
    loan_status STRING,
    created_at TIMESTAMP(3),
    updated_at TIMESTAMP(3),
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'connector' = 'mysql-cdc',
    'hostname' = 'mysql',
    'port' = '3306',
    'username' = 'root',
    'password' = 'fluss_demo',
    'database-name' = 'trading',
    'table-name' = 'loan',
    'server-time-zone' = 'UTC'
);

-- Create MySQL CDC source table for bill
CREATE TABLE mysql_bill (
    id BIGINT,
    bill_id STRING,
    user_id STRING,
    loan_id STRING,
    repaid_time TIMESTAMP(3),
    project_id STRING,
    created_at TIMESTAMP(3),
    updated_at TIMESTAMP(3),
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'connector' = 'mysql-cdc',
    'hostname' = 'mysql', 
    'port' = '3306',
    'username' = 'root',
    'password' = 'fluss_demo',
    'database-name' = 'trading',
    'table-name' = 'bill',
    'server-time-zone' = 'UTC'
);

-- Create MySQL sink table for bill_count features
CREATE TABLE mysql_bill_count_sink (
    user_id STRING,
    project_id STRING,
    total_bills INT,
    current_bills INT,
    late_bills INT,
    completed_bills INT,
    last_repaid_time TIMESTAMP(3),
    updated_at TIMESTAMP(3),
    PRIMARY KEY (user_id, project_id) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:mysql://mysql:3306/feature',
    'table-name' = 'bill_count',
    'username' = 'root',
    'password' = 'fluss_demo',
    'sink.buffer-flush.max-rows' = '100',
    'sink.buffer-flush.interval' = '1s'
);

-- Now create Fluss catalog and switch to it
CREATE CATALOG fluss_catalog WITH (
    'type' = 'fluss',
    'bootstrap.servers' = 'coordinator-server:9123'
);

USE CATALOG fluss_catalog;

-- Create database for our demo
CREATE DATABASE IF NOT EXISTS risk_control;
USE risk_control;

-- Drop existing Fluss tables if they exist (for clean re-runs)
DROP TABLE IF EXISTS fluss_loan;
DROP TABLE IF EXISTS fluss_bill;

-- Create Fluss PrimaryKey table for loan data
-- This table will receive CDC updates from MySQL
CREATE TABLE fluss_loan (
    id BIGINT,
    loan_id STRING,
    loan_principal DECIMAL(20, 2),
    refunded_principal DECIMAL(20, 2),
    loan_status STRING,
    created_at TIMESTAMP(3),
    updated_at TIMESTAMP(3),
    PRIMARY KEY (loan_id) NOT ENFORCED
) WITH (
    'bucket.num' = '4',
    'table.exec.sink.upsert-materialize' = 'NONE'
);

-- Create Fluss PrimaryKey table for bill data  
-- This table will receive CDC updates from MySQL
CREATE TABLE fluss_bill (
    id BIGINT,
    bill_id STRING,
    user_id STRING,
    loan_id STRING,
    repaid_time TIMESTAMP(3),
    project_id STRING,
    created_at TIMESTAMP(3),
    updated_at TIMESTAMP(3),
    PRIMARY KEY (bill_id) NOT ENFORCED
) WITH (
    'bucket.num' = '4',
    'table.exec.sink.upsert-materialize' = 'NONE'
);

-- Stream data from MySQL CDC to Fluss tables (using fully qualified names)
INSERT INTO fluss_loan 
SELECT id, loan_id, loan_principal, refunded_principal, loan_status, created_at, updated_at
FROM default_catalog.default_database.mysql_loan;

INSERT INTO fluss_bill
SELECT id, bill_id, user_id, loan_id, repaid_time, project_id, created_at, updated_at  
FROM default_catalog.default_database.mysql_bill;

-- Create streaming computation for bill_count features
-- This performs real-time join and aggregation using cross-catalog references
INSERT INTO default_catalog.default_database.mysql_bill_count_sink
SELECT 
    b.user_id,
    b.project_id,
    CAST(COUNT(b.bill_id) AS INT) as total_bills,
    SUM(CASE WHEN l.loan_status = 'CURRENT' THEN 1 ELSE 0 END) as current_bills,
    SUM(CASE WHEN l.loan_status = 'LATE' THEN 1 ELSE 0 END) as late_bills,
    SUM(CASE WHEN l.loan_status = 'COMPLETED' THEN 1 ELSE 0 END) as completed_bills,
    MAX(b.repaid_time) as last_repaid_time,
    CAST(CURRENT_TIMESTAMP AS TIMESTAMP(3)) as updated_at
FROM fluss_bill b
LEFT JOIN fluss_loan l ON l.loan_id = b.loan_id
WHERE 
    b.repaid_time IS NOT NULL
    AND l.loan_principal <> l.refunded_principal
    AND l.loan_status <> 'CANCELED'
GROUP BY b.user_id, b.project_id;