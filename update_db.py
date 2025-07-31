import mysql.connector
import time
import sys
from pathlib import Path

def connect_to_db():
    """Connect to MySQL database with retry logic"""
    max_retries = 5
    retry_delay = 2
    
    for attempt in range(max_retries):
        try:
            conn = mysql.connector.connect(
                host="localhost",
                port=3306,
                user="root",
                password="fluss_demo",
                database="trading",
                autocommit=False
            )
            print("Successfully connected to MySQL database")
            return conn
        except mysql.connector.Error as err:
            print(f"Attempt {attempt + 1}/{max_retries} failed: {err}")
            if attempt < max_retries - 1:
                print(f"Retrying in {retry_delay} seconds...")
                time.sleep(retry_delay)
            else:
                print("Failed to connect to database after all retries")
                sys.exit(1)

def execute_sql(cursor, sql):
    """Execute SQL statement with error handling"""
    try:
        cursor.execute(sql)
        return True
    except mysql.connector.Error as err:
        print(f"Error executing SQL: {err}")
        print(f"SQL: {sql}")
        return False

def reset_database(cursor, conn):
    """Reset database by deleting all data"""
    try:
        print("Resetting database...")
        cursor.execute("SET FOREIGN_KEY_CHECKS = 0")
        cursor.execute("DELETE FROM trading.bill")
        cursor.execute("DELETE FROM trading.loan")  
        cursor.execute("DELETE FROM feature.bill_count")
        cursor.execute("SET FOREIGN_KEY_CHECKS = 1")
        conn.commit()
        print("Database reset completed")
        return True
    except mysql.connector.Error as err:
        print(f"Error resetting database: {err}")
        conn.rollback()
        return False

def show_database_status(cursor):
    """Show current database status"""
    try:
        cursor.execute("SELECT COUNT(*) FROM trading.loan")
        loan_count = cursor.fetchone()[0]
        
        cursor.execute("SELECT COUNT(*) FROM trading.bill")  
        bill_count = cursor.fetchone()[0]
        
        cursor.execute("SELECT COUNT(*) FROM feature.bill_count")
        feature_count = cursor.fetchone()[0]
        
        print(f"\nDatabase Status:")
        print(f"  Loans: {loan_count}")
        print(f"  Bills: {bill_count}")
        print(f"  Features: {feature_count}")
        
    except mysql.connector.Error as err:
        print(f"Error checking database status: {err}")

def main():
    """Main interactive loop for database updates"""
    # Check if sample data file exists
    sample_file = Path('sample_data.sql')
    if not sample_file.exists():
        print("Error: sample_data.sql file not found!")
        print("Please run 'python gen_data.py <user_count> <max_loans>' first")
        sys.exit(1)
    
    # Connect to database
    conn = connect_to_db()
    cursor = conn.cursor()
    
    # Show initial status
    show_database_status(cursor)
    
    # Read SQL statements
    with open('sample_data.sql', 'r') as f:
        sql_statements = [line.strip() for line in f.readlines() 
                         if line.strip() and not line.strip().startswith('--')]
    
    print(f"\nLoaded {len(sql_statements)} SQL statements from sample_data.sql")
    
    current_line = 0
    while True:
        print(f"\nCurrent position: {current_line}/{len(sql_statements)}")
        
        if current_line >= len(sql_statements):
            print("✅ Reached the end of the SQL file!")
            break
            
        user_input = input(
            f"Enter number of statements to execute (0 to reset, 's' for status, 'q' to quit): "
        ).strip().lower()
        
        if user_input == 'q':
            print("Exiting...")
            break
        elif user_input == 's':
            show_database_status(cursor)
            continue
        elif user_input == '0':
            if reset_database(cursor, conn):
                current_line = 0
                print("✅ Database reset. Starting from the beginning.")
            continue
        
        try:
            num_statements = int(user_input)
            if num_statements <= 0:
                print("Please enter a positive number")
                continue
        except ValueError:
            print("Invalid input. Please enter a number, 's', '0', or 'q'")
            continue
        
        # Execute statements
        end_line = min(current_line + num_statements, len(sql_statements))
        success_count = 0
        error_count = 0
        
        print(f"Executing statements {current_line + 1} to {end_line}...")
        
        for i in range(current_line, end_line):
            if execute_sql(cursor, sql_statements[i]):
                success_count += 1
            else:
                error_count += 1
        
        try:
            conn.commit()
            current_line = end_line
            print(f"✅ Executed {success_count} statements successfully")
            if error_count > 0:
                print(f"❌ {error_count} statements failed")
        except mysql.connector.Error as err:
            print(f"Error committing transaction: {err}")
            conn.rollback()
        
        # Show updated status
        show_database_status(cursor)
    
    cursor.close()
    conn.close()
    print("Database connection closed")

if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nOperation interrupted by user")
        sys.exit(0)
    except Exception as e:
        print(f"Unexpected error: {e}")
        sys.exit(1)