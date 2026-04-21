import json
import time
import random
from datetime import datetime
import boto3

client = boto3.client('kinesis', region_name='us-east-1')

VEHICLES = [f"VEH-{str(i).zfill(3)}" for i in range(1, 51)]

def generate_telemetry(vehicle_id):
    return {
        "vehicle_id": vehicle_id,
        "timestamp": datetime.utcnow().isoformat() + "Z",
        "location": {
            "lat": random.uniform(40.70, 40.80),
            "lon": random.uniform(-74.00, -73.90)
        },
        "speed_kmh": random.uniform(10, 80),
        "fuel_level": random.uniform(10, 100)
    }

def main():
    print("Starting Vehicle Simulator...")
    while True:
        for vehicle in VEHICLES:
            data = generate_telemetry(vehicle)
            response = client.put_record(
                StreamName='urbanmove-telemetry',
                Data=json.dumps(data),
                PartitionKey=vehicle
            )
        print(f"Sent 50 records. Sequence: {response['SequenceNumber']}")
        time.sleep(2) # 10 events/sec total

if __name__ == "__main__":
    main()