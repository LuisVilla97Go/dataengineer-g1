"""Glue Job pulso-cripto-silver: bronze → silver para un rango de días (--BUCKET, --DESDE, --HASTA).

Une la foto horaria y el backfill en una tabla: una fila = una moneda observada en un instante.
Lo inválido va a la cuarentena con su motivo. Overwrite dinámico: reprocesar un día reemplaza solo ese día.
"""

from __future__ import annotations

import re
import sys
from datetime import date, timedelta

import boto3
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

META = [
    T.StructField("_extraido_en", T.StringType()),
    T.StructField("_clave_lote", T.StringType()),
    T.StructField("_modo", T.StringType()),
    T.StructField("_recurso", T.StringType()),
]

ESQUEMA_MERCADOS = T.StructType(
    META
    + [
        T.StructField(
            "registro",
            T.StructType(
                [
                    T.StructField("id", T.StringType()),
                    T.StructField("symbol", T.StringType()),
                    T.StructField("name", T.StringType()),
                    T.StructField("market_cap_rank", T.LongType()),
                    T.StructField("current_price", T.DoubleType()),
                    T.StructField("market_cap", T.DoubleType()),
                    T.StructField("total_volume", T.DoubleType()),
                    T.StructField("last_updated", T.StringType()),
                ]
            ),
        )
    ]
)

PAR = T.ArrayType(T.ArrayType(T.DoubleType()))
ESQUEMA_GRAFICO = T.StructType(
    META
    + [
        T.StructField(
            "registro",
            T.StructType(
                [
                    T.StructField("prices", PAR),
                    T.StructField("market_caps", PAR),
                    T.StructField("total_volumes", PAR),
                ]
            ),
        )
    ]
)

COLUMNAS = [
    "moneda_id",
    "simbolo",
    "nombre",
    "ranking",
    "precio_usd",
    "market_cap_usd",
    "volumen_24h_usd",
    "observado_en",
    "origen",
    "modo",
    "extraido_en",
    "clave_lote",
    "dt_ingesta",
]

# last_updated (CoinGecko): 2026-11-27T18:22:41.000Z · _extraido_en (Python): 2026-11-27T18:23:56.707554+00:00
# SSSSSS acepta de 1 a 6 decimales; el segundo patrón cubre la hora sin decimales.
FORMATOS_ISO = ("yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX", "yyyy-MM-dd'T'HH:mm:ssXXX")


def _ts(col: str) -> F.Column:
    return F.coalesce(*[F.try_to_timestamp(F.col(col), F.lit(f)) for f in FORMATOS_ISO])


def _dt_de_ruta() -> F.Column:
    return F.regexp_extract(F.col("_metadata.file_path"), r"/dt=(\d{4}-\d{2}-\d{2})/", 1)


def aplanar_mercados(df: DataFrame) -> DataFrame:
    r = "registro."
    return df.select(
        F.col(r + "id").alias("moneda_id"),
        F.col(r + "symbol").alias("simbolo"),
        F.col(r + "name").alias("nombre"),
        F.col(r + "market_cap_rank").cast("int").alias("ranking"),
        F.col(r + "current_price").alias("precio_usd"),
        F.col(r + "market_cap").alias("market_cap_usd"),
        F.col(r + "total_volume").alias("volumen_24h_usd"),
        _ts(r + "last_updated").alias("observado_en"),
        F.lit("snapshot").alias("origen"),
        F.col("_modo").alias("modo"),
        _ts("_extraido_en").alias("extraido_en"),
        F.col("_clave_lote").alias("clave_lote"),
        _dt_de_ruta().alias("dt_ingesta"),
    )


def _par(col: str, i: int) -> F.Column:
    # F.get devuelve nulo si falta el elemento; con [] y ANSI activo, un par incompleto tumbaría el job
    return F.get(F.col(col), i)


def aplanar_grafico(df: DataFrame) -> DataFrame:
    """Arreglos paralelos → una fila por instante. Si los instantes no coinciden, el punto va a cuarentena."""
    z = df.select(
        "_recurso",
        "_modo",
        "_extraido_en",
        "_clave_lote",
        _dt_de_ruta().alias("dt_ingesta"),
        F.explode(F.arrays_zip("registro.prices", "registro.market_caps", "registro.total_volumes")).alias("p"),
    )
    instante_precio = _par("p.prices", 0)
    instante_cap = _par("p.market_caps", 0)
    instante_volumen = _par("p.total_volumes", 0)
    return z.select(
        F.col("_recurso").alias("moneda_id"),
        F.lit(None).cast("string").alias("simbolo"),
        F.lit(None).cast("string").alias("nombre"),
        F.lit(None).cast("int").alias("ranking"),
        _par("p.prices", 1).alias("precio_usd"),
        _par("p.market_caps", 1).alias("market_cap_usd"),
        _par("p.total_volumes", 1).alias("volumen_24h_usd"),
        F.timestamp_millis(instante_precio.cast("long")).alias("observado_en"),
        F.lit("backfill").alias("origen"),
        F.col("_modo").alias("modo"),
        _ts("_extraido_en").alias("extraido_en"),
        F.col("_clave_lote").alias("clave_lote"),
        "dt_ingesta",
        (
            # Un instante que falta (arreglo más corto o par incompleto) también cuenta como desalineado
            instante_precio.isNull()
            | instante_cap.isNull()
            | instante_volumen.isNull()
            | (instante_precio != instante_cap)
            | (instante_precio != instante_volumen)
        ).alias("_desalineado"),
    )


def separar_calidad(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Devuelve (válidas, cuarentena con motivo). Ninguna fila se pierde en silencio."""
    if "_desalineado" not in df.columns:
        df = df.withColumn("_desalineado", F.lit(False))
    reglas = [
        (F.col("moneda_id").isNull() | (F.trim("moneda_id") == ""), "moneda_id_vacio"),
        (F.col("observado_en").isNull(), "fecha_invalida"),
        # Sin la hora de extracción, gold no sabe qué horas recalcular ni qué lote es el más reciente
        (F.col("extraido_en").isNull(), "extraccion_sin_fecha"),
        (F.col("precio_usd").isNull(), "precio_nulo"),
        (F.col("precio_usd") <= 0, "precio_no_positivo"),
        (F.col("market_cap_usd") < 0, "market_cap_negativo"),
        (F.col("volumen_24h_usd") < 0, "volumen_negativo"),
        (F.coalesce(F.col("_desalineado"), F.lit(False)), "instantes_desalineados"),
    ]
    motivos = F.concat_ws(";", *[F.when(cond, F.lit(nombre)) for cond, nombre in reglas])
    marcado = df.withColumn("motivo", motivos)
    validas = marcado.where(F.col("motivo") == "").select(*COLUMNAS)
    cuarentena = marcado.where(F.col("motivo") != "").select(*COLUMNAS, "motivo")
    return validas, cuarentena


def deduplicar_lote(df: DataFrame) -> DataFrame:
    """Dentro de cada día: la misma moneda, instante y origen una sola vez (la extracción más reciente).

    Por día y no por rango: así el contenido de un día no depende de cuántos días se reprocesen juntos.
    Entre días deduplica gold.
    """
    w = Window.partitionBy("dt_ingesta", "moneda_id", "observado_en", "origen").orderBy(
        F.col("extraido_en").desc_nulls_last(), F.col("clave_lote")
    )
    return df.withColumn("_n", F.row_number().over(w)).where("_n = 1").drop("_n")


def transformar(mercados: DataFrame | None, grafico: DataFrame | None) -> tuple[DataFrame, DataFrame]:
    partes = []
    if mercados is not None:
        partes.append(aplanar_mercados(mercados))
    if grafico is not None:
        partes.append(aplanar_grafico(grafico))
    if not partes:
        raise ValueError("No hay datos de bronze que procesar en el rango")
    todo = partes[0]
    for p in partes[1:]:
        todo = todo.unionByName(p, allowMissingColumns=True)
    validas, cuarentena = separar_calidad(todo)
    return deduplicar_lote(validas), cuarentena


def dias(desde: str, hasta: str) -> list[str]:
    d0, d1 = date.fromisoformat(desde), date.fromisoformat(hasta)
    if d1 < d0 or (d1 - d0).days > 120:
        raise ValueError(f"Rango inválido: {desde} → {hasta}")
    return [(d0 + timedelta(days=i)).isoformat() for i in range((d1 - d0).days + 1)]


def rutas_existentes(s3, bucket: str, endpoint: str, fechas: list[str]) -> list[str]:
    """Solo las particiones que existen: leer una ruta inexistente es un error en Spark."""
    rutas = []
    for dt in fechas:
        prefijo = f"bronze/fuente=coingecko/endpoint={endpoint}/dt={dt}/"
        # MaxKeys=1 solo pregunta "¿hay algo?": no hace falta paginar
        if s3.list_objects_v2(Bucket=bucket, Prefix=prefijo, MaxKeys=1).get("KeyCount", 0):
            rutas.append(f"s3://{bucket}/{prefijo}")
    return rutas


def dias_de(rutas: list[str]) -> set[str]:
    return {re.search(r"/dt=(\d{4}-\d{2}-\d{2})/", r).group(1) for r in rutas}


def borrar_particiones_vacias(s3, bucket: str, tabla: str, procesados: set[str], escritos: set[str]) -> None:
    """El overwrite dinámico no toca un día que quedó sin filas: sus archivos viejos se borran a mano."""
    for dt in sorted(procesados - escritos):
        prefijo = f"silver/{tabla}/dt_ingesta={dt}/"
        for pagina in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefijo):
            claves = [{"Key": o["Key"]} for o in pagina.get("Contents", [])]
            if claves:
                s3.delete_objects(Bucket=bucket, Delete={"Objects": claves})
                print(f"[silver] {tabla} {dt}: sin filas nuevas, se borraron {len(claves)} archivos viejos")


def leer(spark: SparkSession, rutas: list[str], esquema: T.StructType) -> DataFrame | None:
    if not rutas:
        return None
    return spark.read.schema(esquema).option("recursiveFileLookup", "true").json(rutas)


def main() -> None:
    args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET", "DESDE", "HASTA"])
    glue = GlueContext(SparkContext.getOrCreate())
    spark = glue.spark_session
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")  # reemplaza solo los días escritos
    job = Job(glue)
    job.init(args["JOB_NAME"], args)

    bucket = args["BUCKET"]
    fechas = dias(args["DESDE"], args["HASTA"])
    s3 = boto3.client("s3")
    rutas_mercados = rutas_existentes(s3, bucket, "coins_markets", fechas)
    rutas_grafico = rutas_existentes(s3, bucket, "coins_market_chart", fechas)
    mercados = leer(spark, rutas_mercados, ESQUEMA_MERCADOS)
    grafico = leer(spark, rutas_grafico, ESQUEMA_GRAFICO)
    validas, cuarentena = transformar(mercados, grafico)

    validas.cache()
    cuarentena.cache()
    n_validas, n_cuarentena = validas.count(), cuarentena.count()
    print(f"[silver] rango {fechas[0]}..{fechas[-1]}: validas={n_validas} cuarentena={n_cuarentena}")

    # Solo los días con datos en bronze: un día sin bronze no se reprocesó y su silver se deja como está
    procesados = dias_de(rutas_mercados + rutas_grafico)
    for df, tabla in ((validas, "observaciones"), (cuarentena, "cuarentena")):
        (df.repartition("dt_ingesta").write.mode("overwrite").partitionBy("dt_ingesta")
         .parquet(f"s3://{bucket}/silver/{tabla}/"))
        escritos = {fila["dt_ingesta"] for fila in df.select("dt_ingesta").distinct().collect()}
        borrar_particiones_vacias(s3, bucket, tabla, procesados, escritos)
    job.commit()


if __name__ == "__main__":
    main()
