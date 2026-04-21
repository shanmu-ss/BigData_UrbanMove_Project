variable "aws_region" {
  description = "AWS region"
  type        = string
  default     = "us-east-1"
}

variable "domain_name" {
  description = <<-EOT
    Domain name for the TLS certificate (Common Name + SAN).
    No custom domain? Leave the default — a self-signed cert is issued
    for 'urbanmove-api.local' and imported to ACM. Traffic is still
    fully encrypted; API clients should disable cert verification or
    import the PEM from: terraform output -raw api_tls_cert_pem
    To use a real domain: set this to 'api.yourdomain.com' and replace
    tls_self_signed_cert with aws_acm_certificate (DNS validation).
  EOT
  type    = string
  default = "urbanmove-api.local"
}

variable "environment" {
  description = "Environment name (dev / prod)"
  type        = string
  default     = "dev"
}

variable "vpc_cidr" {
  description = "VPC CIDR block"
  type        = string
  default     = "10.0.0.0/16"
}

variable "public_subnet_cidrs" {
  type    = list(string)
  default = ["10.0.1.0/24", "10.0.2.0/24"]
}

variable "private_subnet_cidrs" {
  type    = list(string)
  default = ["10.0.10.0/24", "10.0.20.0/24"]
}

# ── Database ──────────────────────────────────────────────────────────────────
variable "db_instance_class" {
  description = "RDS instance class (db.t3.micro = free tier eligible)"
  type        = string
  default     = "db.t3.micro"
}

variable "db_name" {
  description = "PostgreSQL database name"
  type        = string
  default     = "urbanmove_db"
}

variable "db_username" {
  description = "PostgreSQL master username"
  type        = string
  default     = "urbanmove"
}

# ── Redis ─────────────────────────────────────────────────────────────────────
variable "redis_node_type" {
  description = "ElastiCache node type"
  type        = string
  default     = "cache.t3.micro"
}

# ── MSK ───────────────────────────────────────────────────────────────────────
variable "msk_instance_type" {
  description = "MSK broker instance type"
  type        = string
  default     = "kafka.t3.small"
}

variable "msk_broker_count" {
  description = "Number of MSK brokers"
  type        = number
  default     = 2
}

variable "kafka_version" {
  description = "Apache Kafka version"
  type        = string
  default     = "3.6.0"
}

# ── ECS ───────────────────────────────────────────────────────────────────────
variable "simulator_vehicles" {
  description = "Number of simulated vehicles"
  type        = number
  default     = 50
}

variable "simulator_events_per_sec" {
  description = "Simulator events per second"
  type        = number
  default     = 10
}

variable "city_lat" {
  type    = string
  default = "40.7128"
}

variable "city_lon" {
  type    = string
  default = "-74.0060"
}

# ── Container images ──────────────────────────────────────────────────────────
variable "api_cpu" {
  type    = number
  default = 512
}
variable "api_memory" {
  type    = number
  default = 1024
}
variable "worker_cpu" {
  type    = number
  default = 512
}
variable "worker_memory" {
  type    = number
  default = 1024
}
variable "connect_cpu" {
  type    = number
  default = 1024
}
variable "connect_memory" {
  type    = number
  default = 2048
}
variable "flink_jm_cpu" {
  type    = number
  default = 1024
}
variable "flink_jm_memory" {
  type    = number
  default = 2048
}
variable "flink_tm_cpu" {
  type    = number
  default = 1024
}
variable "flink_tm_memory" {
  type    = number
  default = 2048
}
