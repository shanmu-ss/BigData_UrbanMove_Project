aws_region  = "us-east-1"
environment = "prod"

vpc_cidr = "10.0.0.0/16"

db_instance_class = "db.t3.micro"
db_name           = "urbanmove_db"
db_username       = "urbanmove"

redis_node_type = "cache.t3.micro"

msk_instance_type = "kafka.t3.small"
msk_broker_count  = 2
kafka_version     = "3.6.0"

worker_cpu    = 512
worker_memory = 1024

api_cpu    = 512
api_memory = 1024

connect_cpu    = 1024
connect_memory = 2048

flink_jm_cpu    = 1024
flink_jm_memory = 2048

flink_tm_cpu    = 1024
flink_tm_memory = 2048

simulator_vehicles       = 50
simulator_events_per_sec = 10
city_lat                 = "40.7128"
city_lon                 = "-74.0060"
