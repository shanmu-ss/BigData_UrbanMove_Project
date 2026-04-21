from fastapi import FastAPI
import boto3
import os

app = FastAPI()
dynamodb = boto3.resource('dynamodb')
table = dynamodb.Table('VehiclePositions')

@app.get("/")
def read_root():
    return {"message": "UrbanMove User Service is running"}

@app.get("/api/fleet/live")
def get_live_fleet():
    """Returns all currently active vehicles (unexpired items in DynamoDB)"""
    response = table.scan()
    items = response.get('Items', [])
    return {"vehicles": items, "count": len(items)}

@app.get("/health")
def health_check():
    return {"status": "healthy"}