output "archive_bucket" {
  description = "Bucket that receives JSONL archive batches."
  value       = aws_s3_bucket.archive.bucket
}

output "summary_lambda_name" {
  description = "Name of the daily summary Lambda."
  value       = aws_lambda_function.summary.function_name
}

output "summary_lambda_arn" {
  description = "ARN of the daily summary Lambda."
  value       = aws_lambda_function.summary.arn
}
