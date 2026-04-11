FROM python:3.11-slim

LABEL maintainer="UrbanMove Team"
LABEL description="Vehicle telemetry simulator — publishes GPS events to Kafka"

WORKDIR /app

# Install dependencies first (layer cache optimisation)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy simulator source
COPY vehicle_simulator.py .

CMD ["python", "-u", "vehicle_simulator.py"]
