import json
import boto3
from datetime import datetime

dynamodb = boto3.resource('dynamodb')
table = dynamodb.Table('VehiclePositions')

def lambda_handler(event, context):
    for record in event['Records']:
        # Kinesis data is base64 encoded
        payload = json.loads(record['kinesis']['data'])
        
        vehicle_id = payload['vehicle_id']
        speed = payload['speed_kmh']
        lat = payload['location']['lat']
        lon = payload['location']['lon']
        
        # Simple congestion logic: speed < 20 = congested
        is_congested = speed < 20
        
        # Update DynamoDB with TTL of 10 minutes (600 seconds)
        expires_at = int(datetime.now().timestamp()) + 600
        
        table.put_item(Item={
            'vehicle_id': vehicle_id,
            'lat': lat,
            'lon': lon,
            'speed': speed,
            'is_congested': is_congested,
            'expires_at': expires_at
        })
        
    return {'statusCode': 200, 'body': 'Processed successfully'}