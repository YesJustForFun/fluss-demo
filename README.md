# Apache Fluss Risk Control Demo

This project demonstrates how to use Apache Fluss with Apache Flink to compute risk control features in real-time. It showcases streaming data processing, CDC (Change Data Capture) integration, and real-time analytics using modern streaming technologies.

## Architecture Overview

The demo implements a real-time risk control system with the following components:

- **Apache Fluss**: Streaming storage layer for real-time data
- **Apache Flink**: Stream processing engine for computations  
- **MySQL**: Source database with CDC enabled and sink for results
- **Python Scripts**: Data generation and database management tools

## Prerequisites

- Docker and Docker Compose
- Python 3.7+
- MySQL client (optional, for verification)

## Quick Start

### 1. Start the Infrastructure

Clone this repository and start all services:

```bash
# Start Fluss cluster, Flink cluster, and MySQL database
docker-compose up -d

# Wait for all services to be ready (may take 1-2 minutes)
docker-compose logs -f
```

### 2. Verify Services

Check that all services are running:

```bash
# Check service status
docker-compose ps

# Access Flink Web UI
open http://localhost:8081

# Check MySQL connection
docker-compose exec mysql mysql -u root -pfluss_demo -D trading -e "SHOW TABLES;"
```

### 3. Generate Sample Data

Install Python dependencies and generate sample data:

```bash
# Install Python dependencies
pip install -r requirements.txt

# Generate sample data (10 users, max 3 loans per user)
python gen_data.py 10 3

# This creates sample_data.sql with INSERT/UPDATE statements
```

### 4. Setup Fluss Tables and Streaming Jobs

Connect to Flink SQL Client and execute Fluss setup:

```bash
# Enter Flink SQL client
docker-compose exec jobmanager /opt/flink/bin/sql-client.sh

# In SQL client, execute the Fluss setup script
SOURCE '/opt/fluss-demo/fluss.sql';
```

Or alternatively, execute the SQL file directly:

```bash
# Copy SQL file to container and execute
docker cp fluss.sql $(docker-compose ps -q jobmanager):/tmp/fluss.sql
docker-compose exec jobmanager /opt/flink/bin/sql-client.sh -f /tmp/fluss.sql
```

### 5. Load Data into MySQL

Use the interactive data loading script:

```bash
# Run the database update script
python update_db.py

# Follow prompts:
# - Enter number of statements to execute (e.g., 50)
# - Monitor progress and database status
# - Use 's' to check status, '0' to reset, 'q' to quit
```

### 6. Verify Real-time Processing

Check that data is flowing through the system:

```bash
# Check Flink jobs are running
# Visit http://localhost:8081 to see job status

# Check MySQL source data
docker-compose exec mysql mysql -u root -pfluss_demo -D trading -e "
SELECT COUNT(*) as loan_count FROM loan;
SELECT COUNT(*) as bill_count FROM bill;"

# Check computed features in MySQL
docker-compose exec mysql mysql -u root -pfluss_demo -D feature -e "
SELECT * FROM bill_count ORDER BY user_id LIMIT 10;"
```

## Project Structure

```
fluss-demo/
├── docker-compose.yml          # Infrastructure setup
├── fluss.sql                   # Fluss table definitions and streaming jobs
├── schema/                     # MySQL schema definitions
│   ├── init.sql               # Database initialization
│   ├── simple_loan.sql        # Loan table schema  
│   ├── simple_bill.sql        # Bill table schema
│   └── bill_count.sql         # Feature table schema
├── gen_data.py                # Sample data generation
├── update_db.py               # Interactive data loading
├── requirements.txt           # Python dependencies
└── README.md                  # This file
```

## Data Model

### Source Tables (MySQL)

**trading.loan**
- Loan information with principal amounts and status
- Supports CDC to track loan status changes
- Statuses: CURRENT, LATE, COMPLETED, CLOSED, RESTRUCTURED, CANCELED

**trading.bill**  
- Bill records linked to loans via loan_id
- Contains repayment information and project classification
- Project IDs: A, B, C, D

### Feature Table (MySQL)

**feature.bill_count**
- Real-time aggregated features per user and project
- Computed from streaming joins and aggregations
- Updated automatically as source data changes

## Streaming Processing Logic

The core streaming computation implements this business logic:

```sql
-- Count bills by user and project with loan status breakdown
SELECT 
    user_id, project_id,
    COUNT(*) as total_bills,
    SUM(CASE WHEN loan_status = 'CURRENT' THEN 1 END) as current_bills,
    SUM(CASE WHEN loan_status = 'LATE' THEN 1 END) as late_bills,
    SUM(CASE WHEN loan_status = 'COMPLETED' THEN 1 END) as completed_bills,
    MAX(repaid_time) as last_repaid_time  
FROM bills b JOIN loans l ON b.loan_id = l.loan_id
WHERE repaid_time IS NOT NULL 
  AND loan_principal != refunded_principal
  AND loan_status != 'CANCELED'
GROUP BY user_id, project_id
```

## Advanced Usage

### Custom Data Generation

Generate larger datasets:

```bash
# Generate data for 100 users, max 5 loans each
python gen_data.py 100 5 --seed 12345

# This creates more realistic load testing data
```

### Monitoring and Debugging

Monitor the streaming jobs:

```bash
# Check Flink job status
curl -s http://localhost:8081/jobs | jq .

# View Flink logs
docker-compose logs flink-jobmanager
docker-compose logs flink-taskmanager

# Check Fluss cluster status  
docker-compose logs coordinator-server
docker-compose logs tablet-server
```

### Schema Evolution

To modify table schemas:

1. Update schema files in `schema/` directory
2. Restart MySQL container to apply changes
3. Update Fluss table definitions in `fluss.sql`
4. Restart streaming jobs

## Comparison with RisingWave

This Fluss implementation provides several advantages over the original RisingWave demo:

| Aspect | RisingWave | Apache Fluss |
|--------|------------|--------------|
| **Architecture** | Integrated streaming database | Separated storage + compute (Fluss + Flink) |
| **Storage Format** | Row-based | Columnar (10x better read performance) |
| **SQL Interface** | PostgreSQL-compatible | Flink SQL (standard streaming SQL) |
| **Ecosystem** | Built-in serving layer | Integrates with broader Flink ecosystem |
| **Maturity** | Production-ready | Apache Incubator (emerging) |
| **Use Case** | All-in-one streaming database | Lakehouse + real-time analytics |

### When to Choose Fluss

- Heavy analytical workloads benefiting from columnar storage
- Existing Flink infrastructure and expertise  
- Need for Lakehouse integration (Paimon, Iceberg)
- Separation of storage and compute concerns

### When to Choose RisingWave

- PostgreSQL ecosystem compatibility required
- Prefer integrated, simpler architecture
- Need mature, production-ready system
- Built-in serving capabilities important

## Troubleshooting

### Common Issues

**Services not starting:**
```bash
# Check Docker resources and restart
docker-compose down -v
docker-compose up -d
```

**MySQL connection errors:**
```bash
# Wait for MySQL to fully initialize
docker-compose logs mysql
# Look for "ready for connections" message
```

**Flink jobs failing:**
```bash
# Check Flink web UI for error details
open http://localhost:8081
# Review job exceptions and checkpoint status
```

**CDC not working:**
```bash
# Verify MySQL binlog is enabled
docker-compose exec mysql mysql -u root -pfluss_demo -e "SHOW VARIABLES LIKE 'log_bin';"
```

### Getting Help

For issues specific to:
- **Apache Fluss**: Visit [Fluss Documentation](https://fluss.apache.org/docs/)
- **Apache Flink**: Visit [Flink Documentation](https://flink.apache.org/docs/)
- **This Demo**: Check logs and verify configuration

## Cleanup

Remove all containers and volumes:

```bash
# Stop and remove everything
docker-compose down -v

# Remove generated files (optional)
rm -f sample_data.sql
```

## Next Steps

- Explore Fluss integration with Apache Paimon for Lakehouse scenarios
- Implement custom Flink streaming applications 
- Scale the system with multiple Fluss tablet servers
- Add monitoring with metrics and alerting
- Integrate with real-time serving systems