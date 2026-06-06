import os
import time
import random
from datetime import datetime, timedelta
import uuid

INPUT_DIR = "data/input_stream"
CATEGORIES = ["books", "electronics", "clothing", "home", "sports"]
STATUSES = ["paid", "pending", "failed", "paid", "paid"] # higher chance of paid

def ensure_dir():
    os.makedirs(INPUT_DIR, exist_ok=True)

def generate_batch(batch_num, num_records=5):
    filename = os.path.join(INPUT_DIR, f"batch_{batch_num}_{int(time.time())}.csv")
    
    # We create some events with recent timestamps, and occasionally delayed ones for watermarking testing
    
    with open(filename, "w", encoding="utf-8") as f:
        f.write("event_time,user_id,category,amount,status\n")
        
        for _ in range(num_records):
            # 80% chance of current time, 20% chance of delayed by 5-15 mins
            if random.random() < 0.8:
                dt = datetime.now()
            else:
                dt = datetime.now() - timedelta(minutes=random.randint(5, 15))
                
            event_time = dt.strftime("%Y-%m-%d %H:%M:%S")
            user_id = f"u{random.randint(1, 100):03d}"
            category = random.choice(CATEGORIES)
            amount = round(random.uniform(10.0, 500.0), 2)
            status = random.choice(STATUSES)
            
            f.write(f"{event_time},{user_id},{category},{amount},{status}\n")
            
    print(f"Generated {filename} with {num_records} records.")

def run_generator(max_batches=20, delay_seconds=5):
    ensure_dir()
    print(f"Starting data generator. Generating {max_batches} batches, one every {delay_seconds} seconds.")
    for i in range(1, max_batches + 1):
        generate_batch(i, num_records=random.randint(3, 10))
        if i < max_batches:
            time.sleep(delay_seconds)
    print("Data generation complete.")

if __name__ == "__main__":
    run_generator()
