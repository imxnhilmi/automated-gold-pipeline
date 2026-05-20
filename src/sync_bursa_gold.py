import os
import csv
import re
import subprocess
import json
from datetime import datetime
import pandas as pd
from sqlalchemy import create_engine, types

def ingest_to_db(csv_path):
    """Ingests the updated CSV into the PostgreSQL database."""
    try:
        # Connect to the PostgreSQL instance on the Windows host
        engine = create_engine('postgresql://postgres:1234@100.65.5.2:5432/projects')
        
        # Read the updated CSV
        df = pd.read_csv(csv_path)
        
        # Rename columns to match the target schema
        df = df.rename(columns={
            'price': 'price per g',
            'quantity': 'quantity per g'
        })
        
        # Explicitly define the PostgreSQL data types
        dtype_mapping = {
            'id': types.Integer(),
            'date': types.Date(),
            'price per g': types.Float(),
            'quantity per g': types.Float(),
            'total': types.Float()
        }
        
        # Push to database - replaces the whole table to keep it in sync with the sorted CSV
        df.to_sql('Transactions', engine, schema='projects', if_exists='replace', index=False, dtype=dtype_mapping)
        return True
    except Exception as e:
        print(f"Database Ingestion Error: {e}")
        return False

def sync_bursa_gold() -> str:
    """Executes the full pipeline: fetches emails, extracts gold data, updates CSV, and returns a summary."""
    
    # Absolute path configurations for headless automation
    HIMALAYA_BIN = '/home/imnhilmi/.local/bin/himalaya'
    SECRET_PATH = os.path.expanduser('~/.config/himalaya/secrets/gold_sync.txt')
    file_path = os.path.expanduser('~/.hermes/workspace/output/gold_transactions.csv')
    
    os.makedirs(os.path.dirname(file_path), exist_ok=True)
    
    try:
        # Load the App Password to inject into the headless environment
        if not os.path.exists(SECRET_PATH):
            return f"Pipeline Error: Secret credential file not found at {SECRET_PATH}"
            
        with open(SECRET_PATH, 'r') as f:
            app_password = f.read().strip()
            
        # Bind the password to the environment context for subprocess calls
        cron_env = os.environ.copy()
        cron_env['HIMALAYA_PASSWORD'] = app_password

        # Step 1: Get list of existing IDs to avoid duplicates
        existing_ids = set()
        all_transactions = []
        if os.path.exists(file_path) and os.path.getsize(file_path) > 0:
            with open(file_path, mode='r') as file:
                reader = csv.DictReader(file)
                all_transactions = list(reader)
                for row in all_transactions:
                    if 'id' in row:
                        existing_ids.add(str(row['id']))

        # Step 2: Fetch emails from Himalaya using absolute binary path
        result = subprocess.run(
            [HIMALAYA_BIN, '--output', 'json', 'envelope', 'list', '--page-size', '100', '--', 'subject gold and subject purchase'],
            capture_output=True, text=True, check=True, env=cron_env
        )
        emails = json.loads(result.stdout)
        
        new_transactions_count = 0
        
        # Process emails and add new ones to the list
        for email in emails:
            email_id = str(email['id'])
            if email_id in existing_ids:
                continue
            
            msg_result = subprocess.run(
                [HIMALAYA_BIN, 'message', 'read', email_id],
                capture_output=True, text=True, check=True, env=cron_env
            )
            body = msg_result.stdout
            
            date_match = re.search(r'Date\s*:?\s*(.+)', body)
            price_match = re.search(r'Price per Gram\s*:?\s*RM([\d\.]+)', body, re.IGNORECASE)
            qty_match = re.search(r'Quantity\s*:?\s*([\d\.]+)', body, re.IGNORECASE)
            total_matches = re.findall(r'Total Amount\s*:?\s*RM([\d\.]+)', body, re.IGNORECASE)
            
            if date_match and price_match and qty_match and total_matches:
                # Convert "14 May 2026 12:29:54 PM" -> "2026-05-14"
                date_full = date_match.group(1).strip()
                date_obj = datetime.strptime(' '.join(date_full.split()[:3]), '%d %B %Y')
                date = date_obj.strftime('%Y-%m-%d')
                
                price_val = float(price_match.group(1))
                qty_val = float(qty_match.group(1))
                total_val = float(total_matches[-1])
                
                all_transactions.append({
                    'id': int(email_id),
                    'date': date,
                    'price': price_val,
                    'quantity': qty_val,
                    'total': total_val
                })
                new_transactions_count += 1

        # Step 3: Sort by ID ascending (numeric sort)
        all_transactions.sort(key=lambda x: int(x['id']))

        # Step 4: Overwrite CSV with sorted data
        with open(file_path, mode='w', newline='') as file:
            writer = csv.DictWriter(file, fieldnames=['id', 'date', 'price', 'quantity', 'total'])
            writer.writeheader()
            writer.writerows(all_transactions)

        # Step 5: Calculate All-Time Totals for the summary safely
        total_qty = 0.0
        total_spent = 0.0
        transaction_count = len(all_transactions)
        
        for row in all_transactions:
            total_qty += float(row['quantity'])
            total_spent += float(row['total'])

        # Database Ingestion Step
        db_success = ingest_to_db(file_path)
        
        return f"📈 Totals\n- Total Transactions: {transaction_count}\n- Total Gold Accumulated: ~{total_qty:.4f}g\n- Total Amount Spent: RM{total_spent:.2f}" + \
               f" {'(DB Sync: Success)' if db_success else '(DB Sync: Failed)'}"

    except Exception as e:
        return f"Pipeline Error: {str(e)}"

# Entry point for Hermes
tool = sync_bursa_gold

if __name__ == "__main__":
    print(sync_bursa_gold())
