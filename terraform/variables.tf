variable "aws_region" {
  description = "AWS region. LocalStack uses us-east-1."
  type        = string
  default     = "us-east-1"
}

variable "use_localstack" {
  description = "Point the AWS provider at LocalStack and skip credential validation."
  type        = bool
  default     = false
}

variable "aws_access_key" {
  description = "Access key. Use the LocalStack test key for the lab."
  type        = string
  default     = null
  sensitive   = true
}

variable "aws_secret_key" {
  description = "Secret key. Use the LocalStack test key for the lab."
  type        = string
  default     = null
  sensitive   = true
}

variable "s3_endpoint" {
  description = "S3 endpoint override. Null uses the AWS default."
  type        = string
  default     = null
}

variable "lambda_endpoint" {
  description = "Lambda endpoint override. Null uses the AWS default."
  type        = string
  default     = null
}

variable "iam_endpoint" {
  description = "IAM endpoint override. Null uses the AWS default."
  type        = string
  default     = null
}

variable "sts_endpoint" {
  description = "STS endpoint override. Null uses the AWS default."
  type        = string
  default     = null
}

variable "bucket_name" {
  description = "Archive bucket name. Real AWS bucket names are global, so change this before any non-lab apply."
  type        = string
  default     = "nardi-tech-lab-archive"
}

variable "force_destroy" {
  description = "Allow Terraform to delete the bucket with objects still in it. Left on for the lab."
  type        = bool
  default     = true
}

variable "lambda_zip_path" {
  description = "Path to the summary Lambda zip, relative to this directory. Build it with make lambda-zip."
  type        = string
  default     = "../build/summary-lambda.zip"
}
