data "aws_caller_identity" "actual" {}

locals {
  bucket      = "${var.prefijo}-${data.aws_caller_identity.actual.account_id}-${var.region}"
  prefijo_sql = replace(var.prefijo, "-", "_")
}

# --- S3: el lago (bronze/, silver/, gold/, athena-results/) ---
resource "aws_s3_bucket" "lago" {
  bucket        = local.bucket
  force_destroy = var.borrar_con_datos
}

resource "aws_s3_bucket_public_access_block" "lago" {
  bucket                  = aws_s3_bucket.lago.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lago" {
  bucket = aws_s3_bucket.lago.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "lago" {
  bucket = aws_s3_bucket.lago.id
  rule {
    id     = "resultados-athena"
    status = "Enabled"
    filter {
      prefix = "athena-results/"
    }
    expiration {
      days = var.dias_resultados_athena
    }
  }
  rule {
    id     = "subidas-incompletas"
    status = "Enabled"
    filter {}
    abort_incomplete_multipart_upload {
      days_after_initiation = 1
    }
  }
}

# --- Athena: workgroup con tope de escaneo y configuración forzada ---
resource "aws_athena_workgroup" "proyecto" {
  name          = "${var.prefijo}-wg"
  force_destroy = true
  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true
    bytes_scanned_cutoff_per_query     = var.tope_bytes_por_consulta
    engine_version {
      selected_engine_version = "AUTO"
    }
    result_configuration {
      output_location = "s3://${aws_s3_bucket.lago.bucket}/athena-results/"
      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
  }
}

# --- Glue Data Catalog: una base por capa (las tablas bronze y silver las crea el DAG; gold, dbt) ---
resource "aws_glue_catalog_database" "bronze" {
  name        = "${local.prefijo_sql}_bronze"
  description = "Bronze: CoinGecko tal cual llego (JSON Lines)"
}

resource "aws_glue_catalog_database" "silver" {
  name        = "${local.prefijo_sql}_silver"
  description = "Observaciones tipadas y cuarentena (Parquet, Glue Job)"
}

resource "aws_glue_catalog_database" "gold" {
  name        = "${local.prefijo_sql}_gold"
  description = "Modelo estrella y respuestas (Iceberg, dbt)"
}

# --- Glue Job: bronze -> silver. El script se sube desde el repo; si cambia, cambia el etag y se vuelve a subir ---
resource "aws_s3_object" "script_silver" {
  bucket = aws_s3_bucket.lago.id
  key    = "scripts/silver_observaciones.py"
  source = "${path.module}/../glue/silver_observaciones.py"
  etag   = filemd5("${path.module}/../glue/silver_observaciones.py")
}

resource "aws_glue_job" "silver" {
  name              = "${var.prefijo}-silver"
  role_arn          = aws_iam_role.glue_job.arn
  glue_version      = "6.0" # fijada: sin version toma la ultima; 6.0 = Spark 4 con ANSI, 30 % mas barata que 5.0
  worker_type       = "G.1X"
  number_of_workers = 2
  timeout           = 15 # minutos; el valor por defecto es de 8 horas
  max_retries       = 0  # cada intento cobra: si hace falta, reintenta Airflow

  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_bucket.lago.bucket}/${aws_s3_object.script_silver.key}"
    python_version  = "3"
  }

  execution_property {
    max_concurrent_runs = 1 # dos runs del mismo dia se pisarian
  }

  default_arguments = {
    "--BUCKET"                           = aws_s3_bucket.lago.bucket
    "--job-language"                     = "python"
    "--enable-continuous-cloudwatch-log" = "true"
  }
}

# --- IAM: rol del Glue Job, con acceso solo a este bucket ---
data "aws_iam_policy_document" "glue_asume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["glue.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "glue_job" {
  name               = "${var.prefijo}-glue-job"
  assume_role_policy = data.aws_iam_policy_document.glue_asume.json
}

resource "aws_iam_role_policy_attachment" "glue_servicio" {
  role       = aws_iam_role.glue_job.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

data "aws_iam_policy_document" "lago" {
  statement {
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.lago.arn]
  }
  statement {
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = ["${aws_s3_bucket.lago.arn}/*"]
  }
}

resource "aws_iam_role_policy" "lago" {
  name   = "acceso-al-lago"
  role   = aws_iam_role.glue_job.id
  policy = data.aws_iam_policy_document.lago.json
}
