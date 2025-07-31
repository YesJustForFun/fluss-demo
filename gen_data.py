import random
from datetime import datetime, timedelta
import argparse

def generate_loan(loan_id):
    """Generate a loan insert statement"""
    loan_principal = random.randint(1000, 10000)
    refunded_principal = random.choice([loan_principal, random.randint(100, loan_principal)])
    loan_status = 'CURRENT'
    return f"INSERT INTO trading.loan (loan_id, loan_principal, refunded_principal, loan_status) VALUES ('{loan_id}', {loan_principal}, {refunded_principal}, '{loan_status}');"

def update_loan(loan_id):
    """Generate a loan update statement to change status"""
    loan_status = random.choice(['LATE', 'COMPLETED', 'CLOSED', 'RESTRUCTURED'])
    return f"UPDATE trading.loan SET loan_status='{loan_status}' WHERE loan_id='{loan_id}';"

def generate_bills(user_id, loan_id, bill_count):
    """Generate bill insert statements for a given loan"""
    bills = []
    project_id = random.choice(['A', 'B', 'C', 'D'])
    
    for i in range(bill_count):
        bill_id = f"{loan_id}_{i:03d}"
        # Generate repaid_time with 70% probability
        if random.random() < 0.7:
            repaid_time = datetime.now() - timedelta(days=random.randint(1, 30))
            bills.append(
                f"INSERT INTO trading.bill (bill_id, user_id, loan_id, repaid_time, project_id) "
                f"VALUES ('{bill_id}', '{user_id}', '{loan_id}', '{repaid_time}', '{project_id}');"
            )
        else:
            bills.append(
                f"INSERT INTO trading.bill (bill_id, user_id, loan_id, project_id) "
                f"VALUES ('{bill_id}', '{user_id}', '{loan_id}', '{project_id}');"
            )
    return bills

def generate_bill_update(bill_id):
    """Generate a bill update statement to set repaid_time"""
    repaid_time = datetime.now() - timedelta(days=random.randint(1, 10))
    return f"UPDATE trading.bill SET repaid_time='{repaid_time}' WHERE bill_id='{bill_id}';"

def main(user_count, max_user_loan_count):
    """Generate sample data for the Fluss demo"""
    with open('sample_data.sql', 'w') as f:
        f.write("-- Generated sample data for Fluss demo\n")
        f.write("-- This file contains INSERT and UPDATE statements for loan and bill tables\n\n")
        
        loan_id = 1
        all_bill_ids = []
        
        for user_id in range(1, user_count + 1):
            loan_count = random.randint(1, max_user_loan_count)
            
            for _ in range(loan_count):
                # Generate loan
                f.write(generate_loan(loan_id) + '\n')
                
                # Generate bills for this loan
                bill_count = random.choice([1, 3, 6, 12])
                bills = generate_bills(user_id, loan_id, bill_count)
                
                for bill in bills:
                    f.write(bill + '\n')
                    # Extract bill_id for potential updates
                    bill_id = f"{loan_id}_{len(all_bill_ids) % bill_count:03d}"
                    all_bill_ids.append(bill_id)
                
                # Randomly update loan status (50% chance)
                if random.random() < 0.5:
                    f.write(update_loan(loan_id) + '\n')
                    
                loan_id += 1
        
        # Generate some bill updates (10% of bills get repaid_time updates)
        f.write("\n-- Bill updates to simulate streaming changes\n")
        update_count = max(1, len(all_bill_ids) // 10)
        for _ in range(update_count):
            bill_id = random.choice(all_bill_ids)
            f.write(generate_bill_update(bill_id) + '\n')
    
    print(f"Generated sample_data.sql with data for {user_count} users and {loan_id-1} loans")
    print(f"Each user has 1-{max_user_loan_count} loans, each loan has 1/3/6/12 bills")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Generate sample data for Fluss demo")
    parser.add_argument("user_count", type=int, help="Number of users to generate")
    parser.add_argument("max_user_loan_count", type=int, help="Maximum number of loans per user")
    parser.add_argument("--seed", type=int, default=42, help="Random seed for reproducible data")
    
    args = parser.parse_args()
    
    # Set random seed for reproducible results
    random.seed(args.seed)
    
    main(args.user_count, args.max_user_loan_count)