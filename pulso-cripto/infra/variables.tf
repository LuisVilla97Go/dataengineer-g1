variable "region" {
  type    = string
  default = "us-east-2"
}

variable "prefijo" {
  description = "Prefijo de todos los recursos; solo minúsculas, números y guiones."
  type        = string
  default     = "pulso-cripto"
  validation {
    condition     = can(regex("^[a-z0-9-]{3,30}$", var.prefijo))
    error_message = "prefijo: de 3 a 30 caracteres, minúsculas, números y guiones."
  }
}

variable "tope_bytes_por_consulta" {
  description = "BytesScannedCutoffPerQuery del workgroup (mínimo 10 000 000)."
  type        = number
  default     = 104857600
}

variable "dias_resultados_athena" {
  type    = number
  default = 7
}

variable "borrar_con_datos" {
  description = "true solo en laboratorio: permite destroy con objetos dentro del bucket."
  type        = bool
  default     = false
}
