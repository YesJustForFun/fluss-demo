-- Initialize database schemas for Fluss demo
CREATE SCHEMA IF NOT EXISTS trading;
CREATE SCHEMA IF NOT EXISTS feature;

-- Use trading schema and create tables
USE trading;
SOURCE /schema/simple_loan.sql;
SOURCE /schema/simple_bill.sql;

-- Use feature schema and create feature tables
USE feature;
SOURCE /schema/bill_count.sql;