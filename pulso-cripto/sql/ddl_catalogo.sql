-- Tablas externas del catálogo para bronze y silver. Las ejecuta la tarea `preparar_catalogo` del DAG diario.
-- Idempotentes (IF NOT EXISTS) y sin costo: Athena no cobra las DDL.
-- {bucket}, {bronze} y {silver} los reemplaza el DAG. Con proyección de particiones no hace falta MSCK ni crawler.
-- Las columnas que empiezan con _ van entre comillas invertidas (sin ellas, Athena da ParseException).

CREATE EXTERNAL TABLE IF NOT EXISTS {bronze}.coins_markets (
  `_extraido_en` string, `_endpoint` string, `_params` string, `_status` int,
  `_sha256_cuerpo` string, `_clave_lote` string, `_ventana_inicio` string, `_ventana_fin` string,
  `_modo` string, `_recurso` string,
  registro struct<id:string, symbol:string, name:string, market_cap_rank:int, current_price:double,
                  market_cap:double, total_volume:double, last_updated:string>)
PARTITIONED BY (dt string, hora string)
ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'
LOCATION 's3://{bucket}/bronze/fuente=coingecko/endpoint=coins_markets/'
TBLPROPERTIES (
  'projection.enabled'='true',
  'projection.dt.type'='date', 'projection.dt.format'='yyyy-MM-dd', 'projection.dt.range'='2026-08-01,NOW',
  'projection.hora.type'='integer', 'projection.hora.range'='0,23', 'projection.hora.digits'='2',
  'storage.location.template'='s3://{bucket}/bronze/fuente=coingecko/endpoint=coins_markets/dt=${dt}/hora=${hora}/'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {silver}.observaciones (
  moneda_id string, simbolo string, nombre string, ranking int,
  precio_usd double, market_cap_usd double, volumen_24h_usd double,
  observado_en timestamp, origen string, modo string, extraido_en timestamp, clave_lote string)
PARTITIONED BY (dt_ingesta string)
STORED AS PARQUET
LOCATION 's3://{bucket}/silver/observaciones/'
TBLPROPERTIES (
  'projection.enabled'='true',
  'projection.dt_ingesta.type'='date', 'projection.dt_ingesta.format'='yyyy-MM-dd',
  'projection.dt_ingesta.range'='2026-08-01,NOW',
  'storage.location.template'='s3://{bucket}/silver/observaciones/dt_ingesta=${dt_ingesta}/'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {silver}.cuarentena (
  moneda_id string, simbolo string, nombre string, ranking int,
  precio_usd double, market_cap_usd double, volumen_24h_usd double,
  observado_en timestamp, origen string, modo string, extraido_en timestamp, clave_lote string,
  motivo string)
PARTITIONED BY (dt_ingesta string)
STORED AS PARQUET
LOCATION 's3://{bucket}/silver/cuarentena/'
TBLPROPERTIES (
  'projection.enabled'='true',
  'projection.dt_ingesta.type'='date', 'projection.dt_ingesta.format'='yyyy-MM-dd',
  'projection.dt_ingesta.range'='2026-08-01,NOW',
  'storage.location.template'='s3://{bucket}/silver/cuarentena/dt_ingesta=${dt_ingesta}/'
);
