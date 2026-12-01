# Pulso cripto en la nube

Pipeline de datos que cada hora toma el **precio, la capitalización y el volumen** de las
principales criptomonedas desde la API de CoinGecko, los guarda en un data lake en Amazon S3 y
los transforma hasta un modelo estrella que se consulta con SQL en Athena.

> **En 30 segundos:** el precio de una criptomoneda cambia cada minuto y nadie guarda ese
> historial por ti. Este proyecto lo guarda hora a hora, lo limpia y lo verifica, para responder
> con una consulta sencilla _qué moneda fue la más volátil cada semana, si el volumen anticipa
> al precio, cuál es la mejor hora del día, si las monedas estables valen de verdad 1 USD y si
> las demás se mueven con Bitcoin_. Airflow lo corre y lo reintenta solo.

**Autor:** Luis Antonio Villavicencio Villalobos

**Datos cargados:** 7 650 horas-moneda (2026-10-28 → 2026-12-01 UTC): la historia horaria de 10
monedas y las fotos de las 50 primeras. 0 filas en cuarentena.

> Proyecto final del bootcamp de Ingeniería de Datos (Tecsup) · Proyecto 05.
> Datos proporcionados por [CoinGecko](https://www.coingecko.com/en/api) (plan Demo, gratuito, con atribución).

## Índice

- [Pulso cripto en la nube](#pulso-cripto-en-la-nube)
  - [Índice](#índice)
  - [Preguntas y resultados](#preguntas-y-resultados)
    - [1. ¿Qué moneda fue la más volátil cada semana?](#1-qué-moneda-fue-la-más-volátil-cada-semana)
    - [2. ¿El volumen anticipa los cambios de precio?](#2-el-volumen-anticipa-los-cambios-de-precio)
    - [3. ¿Cuál es la mejor y la peor hora del día?](#3-cuál-es-la-mejor-y-la-peor-hora-del-día)
    - [4. ¿Las monedas estables realmente valen 1 USD?](#4-las-monedas-estables-realmente-valen-1-usd)
    - [5. ¿Las demás monedas se mueven con Bitcoin?](#5-las-demás-monedas-se-mueven-con-bitcoin)
    - [Definiciones usadas](#definiciones-usadas)
  - [Arquitectura y flujo del dato](#arquitectura-y-flujo-del-dato)
  - [Capas y modelo de datos](#capas-y-modelo-de-datos)
  - [Transformación paso a paso](#transformación-paso-a-paso)
    - [De la API a bronze](#de-la-api-a-bronze)
    - [De bronze a silver](#de-bronze-a-silver)
    - [De silver a gold](#de-silver-a-gold)
  - [Calidad de datos](#calidad-de-datos)
    - [Problemas encontrados en la fuente y cómo se resolvieron](#problemas-encontrados-en-la-fuente-y-cómo-se-resolvieron)
  - [Pruebas realizadas](#pruebas-realizadas)
  - [Orquestación](#orquestación)
  - [Cómo levantarlo en local](#cómo-levantarlo-en-local)
    - [Variables de entorno](#variables-de-entorno)
    - [1. Infraestructura con Terraform](#1-infraestructura-con-terraform)
    - [2. Pruebas sin red](#2-pruebas-sin-red)
    - [3. Airflow](#3-airflow)
    - [4. Ingesta y dbt a mano, sin Airflow](#4-ingesta-y-dbt-a-mano-sin-airflow)
    - [5. Notebooks de la demo](#5-notebooks-de-la-demo)
  - [Estructura del repositorio](#estructura-del-repositorio)
  - [Tecnologías y decisiones](#tecnologías-y-decisiones)
  - [Costos medidos](#costos-medidos)
  - [Qué salió mal y qué aprendimos](#qué-salió-mal-y-qué-aprendimos)
  - [Qué haríamos distinto](#qué-haríamos-distinto)
  - [Limpieza](#limpieza)
  - [Ejecuciones de referencia](#ejecuciones-de-referencia)

## Preguntas y resultados

Cada respuesta es un modelo de dbt en `dbt/models/respuestas/` y se lee con un `select` sobre la
capa final (`pulso_cripto_gold`). Los gráficos están en
[`notebooks/04_respuestas.ipynb`](notebooks/04_respuestas.ipynb). Son resultados descriptivos de
30 días, no una recomendación de inversión.

### 1. ¿Qué moneda fue la más volátil cada semana?

(Volatilidad = desviación estándar del retorno horario de la semana, en %. Semanas de lunes a
domingo en hora de Lima, con al menos 24 horas de datos.) Modelo: `resp_volatilidad_semanal`.

| Semana (lunes)     | 1.º            | 2.º             | 3.º             |
| ------------------ | -------------- | --------------- | --------------- |
| 2026-10-26 (106 h) | Tron 1,17 %    | Cardano 0,85 %  | BNB 0,78 %      |
| 2026-11-02         | Cardano 0,77 % | Solana 0,66 %   | Ethereum 0,65 % |
| 2026-11-09         | Cardano 0,85 % | Solana 0,84 %   | XRP 0,84 %      |
| 2026-11-16         | Cardano 0,90 % | Dogecoin 0,89 % | Solana 0,88 %   |
| 2026-11-23 (111 h) | Cardano 0,88 % | Solana 0,88 %   | Dogecoin 0,85 % |

**Conclusión:** Cardano fue la más volátil en 4 de las 5 semanas; Tron ganó la primera, que está
incompleta. Solana aparece en el podio en 4 semanas. En la semana del 9/11, las tres más
volátiles también cayeron fuerte: Solana 17,5 %, XRP 13,3 % y Cardano 12,6 %.

### 2. ¿El volumen anticipa los cambios de precio?

(Se correlaciona el cambio de volumen en la hora _t_ con el movimiento del precio en _t + 1_ y,
como control, en la misma hora _t_. Si la correlación con _t + 1_ es mucho menor, el volumen
acompaña al precio pero no lo anticipa.) Modelo: `resp_volumen_anticipa_precio`, 719 pares de
horas por moneda.

| Moneda   | Volumen _t_ vs. precio _t + 1_ | Volumen _t_ vs. precio _t_ |
| -------- | -----------------------------: | -------------------------: |
| Tron     |                          0,296 |                      0,617 |
| Solana   |                          0,144 |                      0,331 |
| Tether   |                          0,126 |                      0,151 |
| BNB      |                          0,120 |                      0,367 |
| Bitcoin  |                          0,110 |                      0,415 |
| Dogecoin |                          0,109 |                      0,430 |
| USD Coin |                          0,100 |                      0,198 |
| Ethereum |                          0,096 |                      0,416 |
| XRP      |                          0,089 |                      0,343 |
| Cardano  |                          0,065 |                      0,360 |

**Conclusión:** **no lo anticipa.** En la misma hora, el volumen y el precio se mueven juntos
(de 0,33 a 0,62 sin contar las dos monedas estables, Tether y USD Coin). Una hora después, la
relación cae a 0,07–0,14. La excepción es Tron (0,30), en el límite de lo que el modelo llama
«moderado».

### 3. ¿Cuál es la mejor y la peor hora del día?

(Retorno medio por hora de Lima, con todas las monedas juntas: 300 horas medidas por cada hora
del día, y 350 a las 9:00, 16:00 y 23:00, que suman fotos de 50 monedas. Movimiento = promedio del cambio
absoluto.) Modelo: `resp_hora_del_dia`.

| Hora de Lima     | Retorno medio | % de horas al alza | Movimiento medio |
| ---------------- | ------------: | -----------------: | ---------------: |
| **9:00** (mejor) |      +0,153 % |             58,3 % |           0,44 % |
| 19:00            |      +0,100 % |             58,3 % |           0,30 % |
| 4:00             |      +0,075 % |             50,7 % |           0,30 % |
| 16:00            |      −0,181 % |             38,3 % |           0,33 % |
| 21:00            |      −0,206 % |             38,7 % |           0,36 % |
| **11:00** (peor) |      −0,301 % |             42,7 % |           0,64 % |

**Conclusión:** la mejor hora fue las 9:00 y la peor las 11:00, que además es la de más
movimiento (0,64 %). De 9:00 a 11:00 de Lima se concentra la apertura de la bolsa de Nueva York
(9:30 ET, que en noviembre es 9:30 en Lima). Con 30 días por hora, las diferencias son pequeñas
y pueden cambiar con más datos.

Las preguntas 1 a 3 vienen del enunciado. Las 4 y 5 son nuestras: salieron al mirar los datos.

### 4. ¿Las monedas estables realmente valen 1 USD?

(Una moneda estable promete valer siempre 1 USD. Se mide cuánto se aleja de ese valor cada hora;
«fuera» = más de 0,1 % de diferencia.) Modelo: `resp_monedas_estables`, 729 horas por moneda.

| Moneda   | Precio mínimo | Precio máximo | Desvío máximo | % de horas fuera |
| -------- | ------------: | ------------: | ------------: | ---------------: |
| Tether   |        0,9981 |        0,9998 |       0,195 % |           29,1 % |
| USD Coin |        0,9988 |        1,0005 |       0,125 % |            0,1 % |

**Conclusión:** las dos se mantienen cerca de 1 USD, pero no igual. **Tether estuvo siempre por
debajo** (nunca llegó a 1) y se alejó más de 0,1 % en casi un tercio de las horas. USD Coin
oscila alrededor de 1 y solo se alejó en una hora. Para guardar valor, USD Coin fue la más estable.

### 5. ¿Las demás monedas se mueven con Bitcoin?

(Correlación del retorno horario de cada moneda con el de Bitcoin en la misma hora: 1 = se mueven
igual; 0 = no tienen relación.) Modelo: `resp_correlacion_bitcoin`, 723 horas por moneda.

| Moneda   | Correlación con Bitcoin |
| -------- | ----------------------: |
| Ethereum |                   0,928 |
| BNB      |                   0,892 |
| Solana   |                   0,887 |
| Dogecoin |                   0,877 |
| Cardano  |                   0,844 |
| XRP      |                   0,824 |
| Tron     |                   0,179 |
| Tether   |                   0,119 |
| USD Coin |                  −0,019 |

**Conclusión:** **sí.** Seis de las siete monedas no estables se mueven casi a la par de Bitcoin
(0,82 a 0,93). Tener varias de ellas no reparte el riesgo: cuando Bitcoin cae, caen juntas. **Tron
es la excepción** (0,18), y también fue la que más relación mostró con el volumen en la P2: va
por su cuenta.

### Definiciones usadas

- **Retorno horario:** `ln(precio_t / precio_t-1)`. Solo se calcula si la hora anterior existe;
  si falta una hora, el retorno queda vacío y no se compara 14:00 con 17:00.
- **Cambio de volumen:** el mismo cálculo sobre el volumen de 24 h.
- **Lectura de la correlación (P2):** 0,3 o más, «anticipa»; de 0,1 a 0,3, «anticipa poco»;
  menos de 0,1, «no anticipa». Siempre se compara con la correlación en la misma hora.
- **Hora de Lima:** UTC−5 todo el año (Perú no tiene horario de verano). El lago guarda todo en
  UTC y Lima aparece solo al presentar.

## Arquitectura y flujo del dato

```mermaid
flowchart LR
    api["CoinGecko API"] -->|"1 · cada hora"| bronze[("S3 bronze/<br/>JSON Lines .gz")]
    bronze -->|"3 · Glue Job PySpark"| silver[("S3 silver/<br/>Parquet + cuarentena")]
    silver -->|"4 · dbt build en Athena"| gold[("S3 gold/<br/>Iceberg")]
    gold --> consumo["Athena · notebooks"]
    subgraph airflow["6 · Airflow 3 en Docker"]
        h["pulso_cripto_horario"]
        d["pulso_cripto_diario"]
        b["pulso_cripto_backfill"]
    end
    h -.-> bronze
    b -.-> bronze
    b -.->|dispara| d
    d -.-> silver
    d -.-> gold
    tf["Terraform"] -.->|crea| bronze
```

Los seis pasos que pide el proyecto, con la regla que hace confiable a cada uno y el archivo
donde se comprueba:

1. **Extraer.** Cada hora, el cliente pide `/coins/markets` (50 monedas en una llamada). Pone
   timeout de conexión y de lectura, reintenta solo 429, 5xx y errores de red, y obedece
   `Retry-After` con un techo de 90 s. La key va en la cabecera `x-cg-demo-api-key`, nunca en la
   URL. → `src/pulso_cripto/cliente.py`
2. **Aterrizar.** La respuesta se guarda **tal cual llegó**, en JSON Lines comprimido y con
   metadatos del lote. La ruta sale de la hora del run (`dt=…/hora=…`), no del reloj. S3 se
   escribe con `IfNoneMatch="*"`: repetir la hora no duplica ni sobrescribe.
   → `src/pulso_cripto/aterrizaje.py`, `src/pulso_cripto/ingesta.py`
3. **Transformar.** Una vez al día, un Glue Job en PySpark aplana las fotos y los arreglos del
   backfill, tipa con un esquema explícito, separa lo inválido en una cuarentena con su motivo y
   deduplica el lote. → `glue/silver_observaciones.py`
4. **Modelar.** dbt construye en Athena un modelo estrella en tablas Iceberg. El hecho se carga
   con `MERGE` por `(moneda_id, hora_utc)`, y sobre él se calculan las cinco respuestas.
   → `dbt/models/`
5. **Validar.** El esquema de la API se revisa al aterrizar, Glue aplica reglas fila a fila, se
   mide la frescura de bronze y corren 33 tests de dbt. Si algo falla, el DAG se detiene y
   avisa. → `src/pulso_cripto/esquema.py`, `dbt/models/**/*.yml`, `dbt/tests/`
6. **Orquestar.** Tres DAGs de Airflow 3: el horario, el diario y el de backfill, con
   reintentos con backoff, tiempos máximos y parámetros por fecha. → `dags/`

## Capas y modelo de datos

Es la arquitectura medallion: **bronze** guarda el dato tal cual llegó, **silver** lo limpia y
lo tipa, y **gold** lo deja listo para preguntar.

| Capa   | Ubicación en S3 · tabla                                                                           | Formato                            | Escribe         | Una fila es…                                                                                  |
| ------ | ------------------------------------------------------------------------------------------------- | ---------------------------------- | --------------- | --------------------------------------------------------------------------------------------- |
| bronze | `bronze/fuente=coingecko/endpoint=coins_markets/dt=/hora=/` · `pulso_cripto_bronze.coins_markets` | JSON Lines `.gz`                   | DAG horario     | una moneda de la foto, tal cual, con `_extraido_en`, `_clave_lote`, `_sha256_cuerpo`, `_modo` |
| bronze | `bronze/…/endpoint=coins_market_chart/dt=/hora=/`                                                 | JSON Lines `.gz`                   | DAG de backfill | la serie de una moneda (arreglos `[epoch_ms, valor]`)                                         |
| silver | `silver/observaciones/dt_ingesta=/` · `pulso_cripto_silver.observaciones`                         | Parquet                            | Glue Job        | una moneda observada en un instante                                                           |
| silver | `silver/cuarentena/dt_ingesta=/` · `pulso_cripto_silver.cuarentena`                               | Parquet                            | Glue Job        | una fila apartada, con su `motivo`                                                            |
| gold   | `pulso_cripto_gold.fct_precio_hora`                                                               | Iceberg, partición `day(hora_utc)` | dbt, `MERGE`    | **una moneda en una hora UTC**                                                                |
| gold   | `pulso_cripto_gold.dim_moneda`                                                                    | Iceberg                            | dbt             | una moneda, con su nombre y ranking de la foto más reciente                                   |
| gold   | `pulso_cripto_gold.dim_tiempo`                                                                    | Iceberg                            | dbt             | una hora UTC sin huecos, con fecha, hora y semana de Lima                                     |
| gold   | `pulso_cripto_gold.int_retornos_hora`                                                             | vista                              | dbt             | una moneda-hora con su retorno (solo entre horas consecutivas)                                |
| gold   | `pulso_cripto_gold.resp_*`                                                                        | Iceberg                            | dbt             | la respuesta a cada pregunta                                                                  |

**¿Por qué cada formato?** JSON Lines en bronze porque es lo que llega, y así se puede reprocesar
sin volver a llamar a la API. Parquet en silver porque Athena cobra por lo que escanea. Iceberg
en gold porque es lo que da `MERGE` en Athena. Las tablas de bronze y silver usan **proyección de
particiones**: un archivo nuevo se consulta sin crawler ni `MSCK REPAIR`.

## Transformación paso a paso

### De la API a bronze

`ingesta.aterrizar_foto` primero comprueba que la hora no haya vencido (45 min de tolerancia).
Luego llama al cliente, compara la respuesta con la huella esperada
(`esquema.REQUERIDOS_MERCADOS`) y arma una línea por moneda: `{metadatos…, "registro": <la
moneda tal cual>}`. La clave del lote es el SHA-256 de fuente, endpoint, parámetros ordenados y
ventana: la misma hora da la misma clave y el mismo archivo. El DAG programado usa el modo `api`:
si la API falla, la tarea falla y Airflow la reintenta. Los modos `respaldo` y `auto` (API y, si
cae, respaldo) son para la demo: usan `datos_respaldo/` y marcan `_modo=respaldo`. En la corrida
programada no se usan porque el respaldo ocuparía la ruta de esa hora y la foto real ya no
podría guardarse.

### De bronze a silver

1. Se listan solo las particiones `dt=` que existen. Spark falla al leer una ruta inexistente.
2. Las dos formas de bronze se leen con un **esquema explícito** y se llevan a las mismas
   columnas: la foto, campo por campo; el backfill, con `arrays_zip` + `explode` sobre los tres
   arreglos paralelos.
3. Las fechas se convierten con `try_to_timestamp` y `timestamp_millis`. En Spark 4 con ANSI, un
   dato sucio no tumba el job: queda nulo y va a la cuarentena.
4. Ocho reglas marcan cada fila: id vacío, fecha inválida, fecha de extracción vacía, precio
   nulo o no positivo, capitalización o volumen negativos, e instantes desalineados o faltantes
   entre arreglos. Las que fallan van a `cuarentena` con el motivo.
5. Dentro de cada día, la misma moneda, instante y origen quedan una sola vez: gana la extracción
   más reciente.
6. Se escribe con overwrite **dinámico** por `dt_ingesta`: reprocesar un día reemplaza solo ese
   día. Si un día queda sin filas en una de las dos tablas, el job borra sus archivos viejos,
   porque el overwrite dinámico no toca una partición que no se escribe.

### De silver a gold

`fct_precio_hora` agrupa las observaciones por `(moneda_id, hora_utc)` y elige una por hora. Una
**foto** gana a un punto de **backfill**; entre iguales, gana la extracción más reciente. En cada
corrida incremental se buscan las horas tocadas por datos extraídos en las últimas 3 h; esas
horas se recalculan con todo silver y se aplica `MERGE`. Así la prioridad se respeta aunque un
backfill llegue después de la foto. Cuando se reprocesan días viejos, el DAG diario le pasa a dbt
el rango (`PULSO_REPROCESO_DESDE` y `PULSO_REPROCESO_HASTA`) y esas horas también se recalculan,
aunque su extracción sea antigua. `MERGE` actualiza y agrega, pero no borra: si un reproceso manda a la
cuarentena una fila que ya estaba en gold, el hecho se reconstruye con
`dbt build --full-refresh --select fct_precio_hora+`. `int_retornos_hora` calcula el retorno solo si la hora
anterior existe, y las `resp_*` agregan sobre él (la P4 usa directamente el precio).

## Calidad de datos

| Qué se valida                                                                        | Dónde                                                                                   | Si falla                                                |
| ------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------- | ------------------------------------------------------- |
| Esquema de la API: campo que falta o tipo que cambia                                 | `esquema.py`, al aterrizar                                                              | La tarea falla sin reintentar y nada llega al lago      |
| Reglas de fila (8 reglas)                                                            | Glue Job                                                                                | La fila va a `silver.cuarentena` con su motivo          |
| Hay datos en bronze para el rango, antes de lanzar Glue                              | DAG diario, `hay_bronze`                                                                | El DAG falla con la causa y el arreglo, sin cobrar Glue |
| Silver no vacío para el rango procesado                                              | DAG diario, `validar_silver`                                                            | El DAG se detiene y avisa                               |
| Frescura de bronze: aviso a las 2 h, error a las 6 h (solo en la corrida programada) | `dbt source freshness`                                                                  | El DAG se detiene y avisa                               |
| `unique`, `not_null`, `relationships` (hecho → dimensiones), `accepted_values`       | 31 tests genéricos de dbt (5 sobre la fuente silver, entre ellos `extraido_en` no nulo) | `dbt build` falla, el DAG se detiene y avisa            |
| Precio ≤ 0, o en una hora una subida de más de 50 % o una caída de más de un tercio  | Test singular `precio_positivo_y_saltos_imposibles`                                     | Avisa con 1 a 3 filas; falla con más                    |
| Más del 5 % del último día en cuarentena                                             | Test singular `cuarentena_bajo_control`                                                 | Avisa                                                   |
| El retorno se calcula solo entre horas consecutivas                                  | Unit test de dbt                                                                        | Falla la CI (corre en DuckDB)                           |
| Cada moneda-hora de silver del rango procesado está en gold                          | DAG diario, `controles`                                                                 | El DAG falla y avisa                                    |

Si un test de dbt falla, dbt no construye lo que depende de él: las respuestas nunca se calculan
con datos rotos (lo muestra la prueba del dato saboteado, más abajo). El aviso (`AvisoFallo` en
`dags/pulso_comun.py`) escribe en el log con nivel ERROR y, si `PULSO_WEBHOOK_URL` tiene valor,
publica en Slack o Teams. No usa `{{ ds }}`: en Airflow 3 un run manual no tiene fecha lógica y
el aviso se perdería sin error.

### Problemas encontrados en la fuente y cómo se resolvieron

| Problema encontrado                                                                               | Cómo se resolvió                                                                                                                                                                                            | Prueba que lo vigila                    |
| ------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------- |
| Tres formatos de fecha: ISO con `Z` y milisegundos, epoch en segundos y epoch en **milisegundos** | `try_to_timestamp` y `timestamp_millis`; todo a UTC                                                                                                                                                         | Regla `fecha_invalida` en la cuarentena |
| `current_price` llega entero para Bitcoin y decimal para otras monedas                            | Esquema explícito `double`; la huella admite `int\|float`                                                                                                                                                   | `test_entero_o_decimal_no_es_cambio`    |
| Una página fuera de rango devuelve `200 []`, no un error                                          | Una lista vacía cuenta como error de contrato                                                                                                                                                               | `test_lista_vacia_es_error_de_contrato` |
| El 429 trae `Retry-After: 60` y ninguna cabecera de límite                                        | Token bucket propio y techo de 90 s                                                                                                                                                                         | `test_retry_after_tiene_techo`          |
| La foto viene de la caché de Cloudflare: varias monedas traen el mismo `last_updated`             | La hora se toma del dato, no de la llamada                                                                                                                                                                  | Grano y `unique` de `fct_precio_hora`   |
| Una página de mantenimiento en HTML con `200`                                                     | Se verifica el `Content-Type` antes de parsear                                                                                                                                                              | `test_html_con_200_no_se_toma_por_dato` |
| `/coins/markets` da el precio de **ahora**: una hora perdida no se puede pedir después            | El DAG horario deja la hora vencida en `skipped`; el hueco se rellena con `market_chart/range` desde el DAG de backfill, solo para las 10 monedas del backfill: las otras 40 de la foto quedan sin esa hora | `FotoVencida` en `ingesta.py`           |

## Pruebas realizadas

| Qué se probó                                                                                                           | Resultado                                                                                                                                                                                                  |
| ---------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Carga completa: backfill de 30 días + Glue + `dbt build` en Athena                                                     | 7 210 puntos de 10 monedas en 10 s; Glue en 109 s con 0 filas en cuarentena; dbt sin errores                                                                                                               |
| **Idempotencia y reproceso:** el DAG diario sobre el 27/11–01/12, y el 27/11 desde el notebook 03 (01/12)              | DAG: 8/8 tareas, dbt recalcula 7 650 moneda-horas con `MERGE` y `controles` no encuentra faltantes en gold. Notebook 03: recalcula 7 450 y `fct_precio_hora` tiene 7 650 filas antes y después             |
| **Idempotencia de bronze:** aterrizar dos veces la misma hora                                                          | En el bucket real, con `DestinoS3`: la 1.ª escritura devuelve `True`, la 2.ª recibe `412` y devuelve `False`; queda 1 objeto con el contenido de la primera. En la CI lo vigila `test_s3_412_es_ya_estaba` |
| **Dato saboteado:** precio de Bitcoin × 3 en 4 horas sueltas, en una copia temporal (`scripts/demo_dato_saboteado.py`) | `precio_positivo_y_saltos_imposibles` falla con 8 filas (`PASS=30 ERROR=1 SKIP=13`); las 4 respuestas que usan retornos y sus 9 tests se saltan                                                            |
| **Reproceso desde bronze** tras corregir un bug del Glue Job (2026-11-30)                                              | Glue sobre 27/11–01/12 en 95 s, sin llamar a la API; `extraido_en` con valor en todas las filas de silver; gold pasa de 7 250 a 7 400 filas                                                                |
| **Día sin datos en bronze** (Airflow apagado del 28 al 30/11)                                                          | Antes de la corrección, Glue fallaba tras cobrarse (`No hay datos de bronze que procesar`). Ahora `dias_sin_bronze` contra el bucket real marca 28, 29 y 30/11, y `hay_bronze` falla sin lanzar Glue       |
| **Plan B sin internet:** la CLI con `--local lago_local --modo respaldo`, dos veces                                    | 1 archivo, con la misma clave que la hora en S3; la 2.ª vez, `"escrito": false`                                                                                                                            |
| **Hora vencida:** disparar el DAG horario para una hora vieja                                                          | La tarea queda en `skipped`, sin escribir una foto de ahora con fecha de antes                                                                                                                             |
| **DAG horario programado** (`scheduled__2026-11-27T19:00:00`)                                                          | `success`; escribió `dt=2026-11-27/hora=18/` con 50 monedas, `_modo=api`                                                                                                                                   |
| **DAG diario completo** con `airflow dags test`                                                                        | 8/8 tareas en `success`, en 231 s                                                                                                                                                                          |
| **DAG de backfill** con `{"dias": 30}`                                                                                 | `success`, y disparó el diario                                                                                                                                                                             |
| Pruebas unitarias sin red (`pytest`)                                                                                   | 28 pasan; las de los DAGs, 10/10 dentro de la imagen de Airflow                                                                                                                                            |
| `dbt build` en Athena / en DuckDB (la CI)                                                                              | `43/43` / `44/44`, incluido el unit test                                                                                                                                                                   |

La CI ([`pulso-cripto.yml`](../.github/workflows/pulso-cripto.yml), en la raíz del repositorio)
**no usa AWS ni secretos** y corre solo cuando cambia esta carpeta. Corre
pytest, la importación de los DAGs con Airflow y sus _constraints_, y `dbt build` en
DuckDB sobre un fixture real de silver (`dbt/fixtures/`, sin datos personales). También corre
`terraform fmt` y `validate`, y gitleaks con una regla propia para keys `CG-` (`.gitleaks.toml`).

## Orquestación

| DAG                     | Cuándo corre                                                                                        | Tareas                                                                                                                          |
| ----------------------- | --------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------- |
| `pulso_cripto_horario`  | Cada hora, al terminar (`0 * * * *` UTC); procesa `[h-1, h)`                                        | `aterrizar_foto` (pool `coingecko`) → Asset `s3://pulso-cripto/bronze/coins_markets`                                            |
| `pulso_cripto_diario`   | 00:30 UTC; procesa el día UTC que terminó. A mano: `{"desde": "AAAA-MM-DD", "hasta": "AAAA-MM-DD"}` | `preparar_catalogo` + `rango` → `hay_bronze` → `silver_glue` → `validar_silver` → `frescura_bronze` → `dbt_build` → `controles` |
| `pulso_cripto_backfill` | Manual, `{"dias": 2..90}`                                                                           | `aterrizar_historia` → dispara `pulso_cripto_diario` y espera a que termine                                                     |

Configuración común:

- `max_active_runs=1` y `execution_timeout` en cada tarea.
- Reintentos con backoff exponencial y tope de 10 min.
- `on_failure_callback`.
- Un pool `coingecko` de 1 hueco, porque la cuota de la API es por key y no por tarea.

Para reprocesar días pasados de silver y gold (las fechas son las de `dt=` en bronze, en UTC):

```powershell
docker compose exec airflow-scheduler airflow dags trigger pulso_cripto_diario --conf '{\"desde\": \"2026-11-27\", \"hasta\": \"2026-12-01\"}'
```

Un reproceso a mano no exige la frescura de bronze: puede correr justo después de tener Airflow
apagado, cuando la última foto todavía es vieja.

## Cómo levantarlo en local

Requisitos:

- Docker Desktop.
- [uv](https://docs.astral.sh/uv/).
- AWS CLI con un perfil configurado (`aws configure --profile <perfil>`).
- Una key Demo de CoinGecko. Es opcional: sin key funciona, pero a 1 llamada cada 6 s.

### Variables de entorno

Copia `.env.example` a `.env`. El `.env` no se versiona y nunca guarda llaves de AWS.

| Variable                                                              | Uso                                                                       |
| --------------------------------------------------------------------- | ------------------------------------------------------------------------- |
| `COINGECKO_API_KEY`                                                   | Key del plan Demo. Va en una cabecera; vacía = API pública.               |
| `AWS_PROFILE`, `AWS_REGION`                                           | Perfil de `~/.aws` y región (`us-east-2`). Las llaves quedan en `~/.aws`. |
| `AWS_DIR`                                                             | Carpeta `~/.aws` que Compose monta en solo lectura (en Windows, con `/`). |
| `PULSO_BUCKET`, `PULSO_WORKGROUP`, `PULSO_GLUE_JOB`                   | Salidas de `terraform output`.                                            |
| `AIRFLOW_UID`                                                         | Usuario del contenedor (`50000` en Windows y Mac).                        |
| `AIRFLOW_DB_PASSWORD`, `AIRFLOW_ADMIN_PASSWORD`, `AIRFLOW_JWT_SECRET` | Claves locales de Airflow; genera las tuyas.                              |
| `PULSO_WEBHOOK_URL`                                                   | Opcional: webhook de Slack o Teams para los avisos.                       |

### 1. Infraestructura con Terraform

Corre en Docker, así que no hace falta instalar Terraform. Desde la raíz del proyecto, en
PowerShell, primero carga el `.env` en la sesión (no imprime valores):

```powershell
Get-Content .env | Where-Object { $_ -match '^[A-Z_]+=.' } | ForEach-Object { $k, $v = $_ -split '=', 2; Set-Item "env:$k" $v }
```

Después:

```powershell
$tf = @('run', '-it', '--rm', '-v', "${PWD}:/w", '-w', '/w/infra', '-v', "$env:USERPROFILE\.aws:/root/.aws:ro", '-e', "AWS_PROFILE=$env:AWS_PROFILE", 'hashicorp/terraform:1.17.2')
docker @tf init
docker @tf apply -var borrar_con_datos=true
docker @tf output
```

`$tf` es una lista para que funcione aunque la ruta tenga espacios, y `-it` deja responder `yes`
al `apply`. Crea 13 recursos en unos 100 s. Copia `bucket` a `PULSO_BUCKET` en el `.env`.

### 2. Pruebas sin red

```powershell
uv sync
uv run pytest
```

Sin uv, `requirements.txt` trae las mismas versiones con sus hashes:
`pip install --require-hashes -r requirements.txt` y luego `pytest`. Se regenera desde el lock
con `uv export --format requirements.txt --no-emit-project -o requirements.txt`.

### 3. Airflow

```powershell
docker compose up -d --build
docker compose exec airflow-scheduler airflow dags unpause pulso_cripto_horario
docker compose exec airflow-scheduler airflow dags unpause pulso_cripto_diario
docker compose exec airflow-scheduler airflow dags unpause pulso_cripto_backfill
docker compose exec airflow-scheduler airflow dags trigger pulso_cripto_backfill --conf '{\"dias\": 30}'
```

Las comillas escapadas (`\"`) son para Windows PowerShell 5.1. En PowerShell 7 se escribe
`--conf '{"dias": 30}'`.

La interfaz queda en `http://localhost:8083`, con el usuario `airflow` y la clave
`AIRFLOW_ADMIN_PASSWORD`. El backfill tarda unos 4 min: 10 s de API, unos 2 min de Glue y
alrededor de 1 min de dbt.

### 4. Ingesta y dbt a mano, sin Airflow

```powershell
uv run --env-file .env python -m pulso_cripto.cli foto
uv run --env-file .env python -m pulso_cripto.cli backfill --dias 30
cd dbt
uv venv --python 3.12 .venv
uv pip install --python .venv\Scripts\python.exe dbt-core==1.12.7 dbt-athena==1.11.2 dbt-duckdb==1.11.1
.venv\Scripts\dbt build --profiles-dir . --exclude-resource-type unit_test
```

dbt lee el perfil, el bucket y el workgroup del entorno: antes del `cd dbt`, carga el `.env` con
el comando del paso 1.

### 5. Notebooks de la demo

```powershell
uv sync --group notebooks
uv run --env-file .env jupyter lab notebooks/
```

Los notebooks van en orden: `00_setup`, `01_ingesta_bronze`, `02_silver`, `03_gold_dbt` y
`04_respuestas`. **Importan el mismo código del pipeline y no tienen lógica propia**, así que el
pipeline corre sin ellos.

**Demo sin la API (plan B):** dispara `pulso_cripto_horario` con `{"modo": "respaldo"}`.
Aterriza en S3 respuestas reales de `datos_respaldo/` marcadas con `_modo=respaldo`, así que
necesita AWS. **Sin internet:** `uv run python -m pulso_cripto.cli foto --local lago_local --modo
respaldo` escribe la misma foto en una carpeta local, sin AWS ni API.

## Estructura del repositorio

```text
pulso-cripto/
|-- src/pulso_cripto/          # Ingesta: la usan los DAGs, la CLI y los notebooks
|   |-- config.py              # Monedas, ritmo por plan, rutas del lago; nada secreto
|   |-- cliente.py             # Timeouts, reintentos con techo al Retry-After, token bucket
|   |-- aterrizaje.py          # Ventana, clave determinista, JSON Lines .gz, escritura sin sobrescribir
|   |-- esquema.py             # Huella de tipos: campo que falta o tipo que cambia
|   |-- ingesta.py             # Foto horaria (con plan B) y backfill histórico
|   |-- athena.py              # Ejecutar, esperar y paginar consultas; DDL del catálogo
|   |-- respaldo.py            # Guarda respuestas reales para la demo sin internet
|   `-- cli.py                 # Correr la ingesta a mano: foto | backfill
|-- dags/
|   |-- pulso_comun.py         # Conexión aws_pulso, pool, aviso de fallo, argumentos por defecto
|   |-- pulso_cripto_horario.py
|   |-- pulso_cripto_diario.py # Catálogo → Glue → validación → frescura → dbt → controles
|   `-- pulso_cripto_backfill.py
|-- glue/
|   `-- silver_observaciones.py  # Glue 6.0 (Spark 4): bronze → silver y cuarentena
|-- sql/
|   `-- ddl_catalogo.sql       # Tablas externas de bronze y silver con proyección de particiones
|-- dbt/
|   |-- dbt_project.yml
|   |-- profiles.yml           # prod = Athena (perfil de AWS); ci = DuckDB; sin secretos
|   |-- macros/motores.sql     # Diferencias Athena/DuckDB con adapter.dispatch
|   |-- models/
|   |   |-- sources.yml        # bronze (frescura) y silver (tests de entrada)
|   |   |-- staging/           # stg_silver__observaciones: renombra, tipa, hora
|   |   |-- marts/             # fct_precio_hora, dim_moneda, dim_tiempo, int_retornos_hora
|   |   `-- respuestas/        # Una resp_* por pregunta (P1 a P5)
|   |-- tests/                 # Saltos imposibles y cuarentena bajo control
|   `-- fixtures/              # Un día real de silver para la CI con DuckDB
|-- infra/                     # Terraform: bucket, workgroup, bases de Glue, rol y Glue Job
|-- notebooks/                 # 00 a 04: la demo paso a paso, sin lógica propia
|-- scripts/
|   `-- demo_dato_saboteado.py # Rompe un precio en una copia y muestra que dbt no responde con datos rotos
|-- tests/                     # pytest sin red y la importación de los DAGs
|-- datos_respaldo/            # Respuestas reales de la API para el plan B
|-- pyproject.toml, uv.lock    # Dependencias fijadas con uv
|-- .env.example               # Variables que hay que completar (el .env no se sube)
|-- Dockerfile                 # Airflow 3.3.2 + provider de Amazon + dbt en su propio venv
`-- docker-compose.yaml        # Postgres de metadatos, API server, scheduler y dag-processor
```

## Tecnologías y decisiones

Las versiones salen de `uv.lock`, del `Dockerfile`, de `infra/.terraform.lock.hcl` y de la
imagen construida.

| Tecnología               | Versión                                                    | Por qué se usa                                                                                                          |
| ------------------------ | ---------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------- |
| Python                   | 3.12 (proyecto y venv de dbt), 3.13.15 (imagen de Airflow) | dbt-athena 1.11.2 fija `mmh3` 4.1.0, que no tiene wheel para 3.13 ni 3.14; por eso dbt vive en su propio venv con 3.12. |
| requests + urllib3       | 2.34.2 + 2.8.0                                             | Cliente HTTP síncrono con sesión reutilizada: una tarea en serie no necesita async.                                     |
| tenacity                 | 9.2.1 (9.1.4 en la imagen)                                 | Reintentos por estado y techo propio al `Retry-After`, que urllib3 no ofrece.                                           |
| boto3                    | 1.44.11 (1.43.75 en la imagen)                             | S3 con escritura condicional (`IfNoneMatch`), Athena y Glue.                                                            |
| Apache Airflow           | 3.3.2                                                      | Programa por hora y por día, reintenta, guarda historial y permite backfill.                                            |
| Provider de Amazon       | 9.36.0                                                     | `S3Hook`, `AthenaHook` y `GlueJobOperator` sobre una sola conexión sin llaves.                                          |
| AWS Glue                 | 6.0 (Spark 4, 2 × G.1X)                                    | Aplanar los arreglos del backfill y aplicar calidad fila a fila. Es 30 % más barata que 5.0.                            |
| Amazon Athena + Iceberg  | motor automático                                           | SQL sin servidores. Iceberg da `MERGE`, y con él la idempotencia de gold.                                               |
| dbt-core + dbt-athena    | 1.12.7 + 1.11.2                                            | Transformaciones SQL versionadas, con linaje, tests y documentación.                                                    |
| dbt-duckdb               | 1.11.1                                                     | El mismo proyecto dbt en la CI, sin nube ni secretos.                                                                   |
| Terraform + provider aws | 1.17.2 + 6.74.0                                            | La infraestructura queda en código: se recrea y se borra entera.                                                        |
| PostgreSQL               | 16.15                                                      | Base de metadatos de Airflow. Con SQLite, el scheduler se cae con runs en paralelo.                                     |

**Decisiones que un cambio podría romper sin darse cuenta:**

- **La ventana de cada run es la hora que terminó**, con `CronDataIntervalTimetable`. En
  Airflow 3 un `"@hourly"` deja `data_interval_start == data_interval_end`, y la partición
  saldría mal.
- **La hora de cada precio sale del dato** (`last_updated` o el epoch del punto), no de la hora
  de la llamada. Por eso un respaldo viejo no se hace pasar por la hora actual.
- **Reintentos en dos niveles:** el cliente reintenta segundos (un 503 o un 429); Airflow
  reintenta minutos (la API caída). Un 4xx o un esquema roto fallan sin reintentar
  (`AirflowFailException`).
- **Lo que cobra no se reintenta solo:** el Glue Job y `dbt build` tienen `retries=0`.

## Costos medidos

| Recurso                  | Uso en la prueba del 2026-11-27                                                          | Costo                 |
| ------------------------ | ---------------------------------------------------------------------------------------- | --------------------- |
| Glue Job (6.0, 2 × G.1X) | 2 corridas, 360 DPU-segundos                                                             | USD 0,031             |
| Athena                   | 211 consultas; 2,5 MB escaneados, 1,5 GB facturables por el mínimo de 10 MB por consulta | USD 0,007             |
| S3                       | 425 objetos, 0,9 MB                                                                      | < USD 0,001           |
| CoinGecko                | ~25 llamadas de 10 000 al mes del plan Demo                                              | 0                     |
| **En régimen**           | 24 fotos, 1 Glue y 1 `dbt build` al día                                                  | **≈ USD 0,03 al día** |

El workgroup tiene un **tope de 100 MB por consulta** y los resultados de Athena caducan a los
7 días.

## Qué salió mal y qué aprendimos

- **Todo en verde, pero gold no crecía.** Glue convertía `_extraido_en` con el formato de
  CoinGecko (milisegundos y `Z`), pero Python lo escribe con microsegundos y `+00:00`. La
  conversión fallaba en silencio y dejaba la fecha vacía; sin ella, el incremental de
  `fct_precio_hora` no veía las horas nuevas, y las fotos posteriores al primer `dbt build` nunca
  llegaban a gold. Ningún test lo pedía. Se encontró comparando silver con gold, se corrigió el
  formato, se añadieron la regla `extraccion_sin_fecha` y el test `not_null` (que con los datos
  viejos falla con 7 260 filas) y se reprocesó desde bronze. **Aprendizaje:** un job `SUCCEEDED` y
  los tests en verde no prueban que el dato avance; hay que medir que gold crece.
- **Un día sin datos en bronze hacía fallar Glue después de cobrarlo.** Con Airflow apagado, el diario lanzó
  Glue sobre un día vacío. Ahora `hay_bronze` lo revisa antes en S3, casi sin costo.
- **Reprocesar un día viejo no llegaba a gold.** El incremental solo miraba la fecha de
  extracción, y al reprocesar esa fecha no cambia: silver quedaba corregido y gold no. Ahora el
  DAG diario le pasa el rango a dbt, y `controles` compara silver con gold para ese rango.
- **La foto programada podía perder su hora.** Con el modo `auto`, si la API fallaba, el
  respaldo ocupaba la ruta de la hora y el reintento ya no podía escribir la foto real. La
  corrida programada pasó a usar `api`.
- **El modo `auto` no caía al respaldo** cuando la API seguía fallando después de los
  reintentos, porque el error del cliente no era de `requests`. Lo atrapó
  `test_auto_cae_al_respaldo_si_la_api_no_responde`.
- **Athena no acepta una subconsulta dentro de `sequence()`.** El calendario se arma con
  `cross join unnest`.
- **Los unit tests de dbt fallan en Athena** por la precisión de `timestamp(6)`. Corren en la CI
  con DuckDB.
- **`day_of_week` existe en Athena y no en DuckDB.** La CI lo detectó y quedó en una macro con
  `adapter.dispatch`.
- **El `docker-compose` tenía claves escritas.** Lo vimos al revisar el código antes de subirlo,
  y las claves pasaron al `.env`.

## Qué haríamos distinto

- Gold cada hora en lugar de una vez al día, para que la foto horaria llegue a las respuestas el
  mismo día.
- Más meses de historia (el plan Demo da hasta un año) antes de sacar conclusiones de la mejor
  hora: 30 días por hora es poco.
- Un dashboard en QuickSight o Power BI sobre Athena.
- El estado de Terraform en S3, para trabajar en equipo.

## Limpieza

```powershell
docker compose down -v
docker @tf destroy -var borrar_con_datos=true
aws s3api list-buckets --profile $env:AWS_PROFILE --query "Buckets[?starts_with(Name, 'pulso-cripto')].Name"
```

El último comando debe devolver una lista vacía.

## Ejecuciones de referencia

Lo que se corrió para comprobar lo que dice este README, entre el 2026-11-27 y el 2026-12-01:

- **Infraestructura:** `terraform apply` (13 recursos). La limpieza, en una copia desechable con
  prefijo `pulso-limpieza`: `apply` de 13 recursos con un archivo dentro del bucket, `destroy` de
  los 13 y ningún bucket ni base de Glue restante.
- **Ingesta:** foto y backfill de 30 días contra la API, la escritura sin sobrescribir en el
  bucket real (`412`) y la CLI en modo local, sin AWS.
- **Transformación:** Glue (también el reproceso desde bronze tras corregir `extraido_en`) y
  `dbt build`: 43/43 en Athena y 44/44 en DuckDB.
- **Orquestación:** los tres DAGs en Airflow: el diario, 8/8 tareas en `success` (231 s), y con
  un día sin datos en bronze, `hay_bronze` en `failed` y Glue sin lanzar; el backfill en `success`; el
  horario, una hora vieja en `skipped` y una programada en `success`. También el reproceso del
  27/11 al 01/12: dbt recalcula 7 650 moneda-horas, `controles` no encuentra faltantes en gold y
  el hecho queda con las mismas filas antes y después.
- **Pruebas:** `uv run pytest` (28), `tests/test_dags.py` (10/10) y los cinco jobs de la CI en
  GitHub Actions.
- **Calidad:** `scripts/demo_dato_saboteado.py`: el test falla y las respuestas que usan
  retornos se saltan.
- **Cifras:** «Datos cargados» y las cinco respuestas, consultadas en Athena.
- **Documentación:** los comandos de PowerShell de este README y los cinco notebooks, de principio
  a fin; gitleaks en la CI, sin hallazgos.
