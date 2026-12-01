output "bucket" {
  value = aws_s3_bucket.lago.bucket
}

output "workgroup" {
  value = aws_athena_workgroup.proyecto.name
}

output "bases_glue" {
  value = [aws_glue_catalog_database.bronze.name, aws_glue_catalog_database.silver.name, aws_glue_catalog_database.gold.name]
}

output "glue_job" {
  value = aws_glue_job.silver.name
}

output "rol_glue_job" {
  value = aws_iam_role.glue_job.arn
}
