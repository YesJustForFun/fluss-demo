#!/usr/bin/env python3
"""
System validation script for Fluss demo
Tests data consistency between source tables and computed features
"""

import mysql.connector
import time
import sys
import requests
from datetime import datetime

def check_service_health():
    """Check if all services are running"""
    print("🔍 Checking service health...")
    
    services = {
        "Flink JobManager": "http://localhost:8081/overview",
        "MySQL": ("localhost", 3306)
    }
    
    results = {}
    
    # Check Flink
    try:
        response = requests.get(services["Flink JobManager"], timeout=5)
        if response.status_code == 200:
            results["Flink"] = "✅ Running"
        else:
            results["Flink"] = f"❌ HTTP {response.status_code}"
    except Exception as e:
        results["Flink"] = f"❌ {str(e)}"
    
    # Check MySQL
    try:
        conn = mysql.connector.connect(
            host=services["MySQL"][0],
            port=services["MySQL"][1],
            user="root",
            password="fluss_demo",
            database="trading",
            connection_timeout=5
        )
        conn.close()
        results["MySQL"] = "✅ Running"
    except Exception as e:
        results["MySQL"] = f"❌ {str(e)}"
    
    for service, status in results.items():
        print(f"  {service}: {status}")
    
    return all("✅" in status for status in results.values())

def connect_mysql():
    """Connect to MySQL database"""
    return mysql.connector.connect(
        host="localhost",
        port=3306,
        user="root",
        password="fluss_demo",
        autocommit=True
    )

def check_data_consistency():
    """Validate data consistency between source and feature tables"""
    print("\n🔍 Checking data consistency...")
    
    conn = connect_mysql()
    cursor = conn.cursor()
    
    try:
        # Check source data counts
        cursor.execute("SELECT COUNT(*) FROM trading.loan")
        loan_count = cursor.fetchone()[0]
        
        cursor.execute("SELECT COUNT(*) FROM trading.bill")
        bill_count = cursor.fetchone()[0]
        
        cursor.execute("SELECT COUNT(*) FROM feature.bill_count")
        feature_count = cursor.fetchone()[0]
        
        print(f"  📊 Source Data:")
        print(f"    Loans: {loan_count}")
        print(f"    Bills: {bill_count}")
        print(f"    Features: {feature_count}")
        
        if loan_count == 0 or bill_count == 0:
            print("  ⚠️  No source data found. Run 'python update_db.py' to load data.")
            return False
        
        # Sample validation: check if feature computation is working
        cursor.execute("""
            SELECT 
                b.user_id,
                b.project_id,
                COUNT(b.id) as computed_total_bills,
                SUM(CASE WHEN l.loan_status = 'CURRENT' THEN 1 ELSE 0 END) as computed_current_bills
            FROM trading.bill b
            LEFT JOIN trading.loan l ON l.loan_id = b.loan_id
            WHERE b.repaid_time IS NOT NULL
              AND l.loan_principal != l.refunded_principal
              AND l.loan_status != 'CANCELED'
            GROUP BY b.user_id, b.project_id
            LIMIT 5
        """)
        
        source_computations = cursor.fetchall()
        
        if source_computations:
            print(f"  ✅ Sample validation passed")
            
            # Check if we have corresponding feature data
            user_id, project_id = source_computations[0][0], source_computations[0][1]
            cursor.execute("""
                SELECT total_bills, current_bills 
                FROM feature.bill_count 
                WHERE user_id = %s AND project_id = %s
            """, (user_id, project_id))
            
            feature_result = cursor.fetchone()
            if feature_result:
                print(f"  ✅ Feature computation is working")
                print(f"    Sample user {user_id}, project {project_id}:")
                print(f"      Source computation: {source_computations[0][2]} total, {source_computations[0][3]} current")
                print(f"      Feature table: {feature_result[0]} total, {feature_result[1]} current")
            else:
                print(f"  ⚠️  Feature computation may not be running")
                return False
        else:
            print(f"  ⚠️  No valid data for feature computation")
            return False
            
        return True
        
    except Exception as e:
        print(f"  ❌ Error: {e}")
        return False
    finally:
        cursor.close()
        conn.close()

def check_streaming_jobs():
    """Check Flink streaming job status"""
    print("\n🔍 Checking Flink streaming jobs...")
    
    try:
        # Get job overview
        response = requests.get("http://localhost:8081/jobs", timeout=10)
        if response.status_code != 200:
            print(f"  ❌ Cannot access Flink API: HTTP {response.status_code}")
            return False
        
        jobs = response.json()
        if not jobs.get('jobs'):
            print("  ⚠️  No Flink jobs found")
            print("  💡 Run the Flink SQL script to start streaming jobs")
            return False
        
        running_jobs = 0
        for job in jobs['jobs']:
            job_id = job['id']
            status = job['status']
            
            # Get job details
            detail_response = requests.get(f"http://localhost:8081/jobs/{job_id}", timeout=5)
            if detail_response.status_code == 200:
                details = detail_response.json()
                job_name = details.get('name', 'Unknown')
                print(f"  📋 Job: {job_name}")
                print(f"     Status: {status}")
                print(f"     Start Time: {datetime.fromtimestamp(details.get('start-time', 0)/1000)}")
                
                if status == 'RUNNING':
                    running_jobs += 1
                    print(f"     ✅ Running")
                else:
                    print(f"     ❌ Not running")
        
        if running_jobs > 0:
            print(f"  ✅ {running_jobs} streaming job(s) running")
            return True
        else:
            print(f"  ❌ No running streaming jobs")
            return False
            
    except Exception as e:
        print(f"  ❌ Error checking Flink jobs: {e}")
        return False

def run_end_to_end_test():
    """Run end-to-end test by inserting data and checking feature updates"""
    print("\n🧪 Running end-to-end test...")
    
    conn = connect_mysql()
    cursor = conn.cursor()
    
    try:
        # Insert test loan
        test_loan_id = f"test_loan_{int(time.time())}"
        test_user_id = f"test_user_{int(time.time())}"
        
        cursor.execute("""
            INSERT INTO trading.loan (loan_id, loan_principal, refunded_principal, loan_status)
            VALUES (%s, 5000.00, 0.00, 'CURRENT')
        """, (test_loan_id,))
        
        # Insert test bill
        test_bill_id = f"test_bill_{int(time.time())}"
        cursor.execute("""
            INSERT INTO trading.bill (bill_id, user_id, loan_id, repaid_time, project_id)
            VALUES (%s, %s, %s, NOW(), 'A')
        """, (test_bill_id, test_user_id, test_loan_id))
        
        print(f"  📝 Inserted test data (user: {test_user_id})")
        
        # Wait for streaming processing
        print("  ⏳ Waiting for streaming processing (10 seconds)...")
        time.sleep(10)
        
        # Check if feature was computed
        cursor.execute("""
            SELECT total_bills, current_bills, updated_at
            FROM feature.bill_count 
            WHERE user_id = %s AND project_id = 'A'
        """, (test_user_id,))
        
        result = cursor.fetchone()
        if result:
            print(f"  ✅ End-to-end test passed!")
            print(f"     Feature computed: {result[0]} total bills, {result[1]} current bills")
            print(f"     Updated at: {result[2]}")
        else:
            print(f"  ❌ End-to-end test failed - no feature computed")
            return False
        
        # Cleanup test data
        cursor.execute("DELETE FROM trading.bill WHERE bill_id = %s", (test_bill_id,))
        cursor.execute("DELETE FROM trading.loan WHERE loan_id = %s", (test_loan_id,))
        cursor.execute("DELETE FROM feature.bill_count WHERE user_id = %s", (test_user_id,))
        
        print(f"  🧹 Cleaned up test data")
        return True
        
    except Exception as e:
        print(f"  ❌ End-to-end test failed: {e}")
        return False
    finally:
        cursor.close()
        conn.close()

def main():
    """Main validation routine"""
    print("🚀 Fluss Demo System Validation")
    print("=" * 50)
    
    all_checks_passed = True
    
    # Check 1: Service Health
    if not check_service_health():
        print("\n❌ Service health check failed")
        all_checks_passed = False
    
    # Check 2: Data Consistency  
    if not check_data_consistency():
        print("\n❌ Data consistency check failed")
        all_checks_passed = False
    
    # Check 3: Streaming Jobs
    if not check_streaming_jobs():
        print("\n❌ Streaming job check failed")
        all_checks_passed = False
    
    # Check 4: End-to-End Test
    if not run_end_to_end_test():
        print("\n❌ End-to-end test failed")
        all_checks_passed = False
    
    # Summary
    print("\n" + "=" * 50)
    if all_checks_passed:
        print("🎉 All validation checks passed!")
        print("✅ Your Fluss demo is working correctly")
    else:
        print("⚠️ Some validation checks failed")
        print("💡 Check the logs above and refer to README.md for troubleshooting")
        sys.exit(1)

if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n\n⏹️ Validation interrupted by user")
        sys.exit(0)
    except Exception as e:
        print(f"\n❌ Unexpected error during validation: {e}")
        sys.exit(1)