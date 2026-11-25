# Taller de ventas con dbt y Databricks

Proyecto dbt `taller_ventas`, ubicado directamente en `fundamentos_dbt`.
Usa dbt Core y el adaptador dbt-databricks del archivo `uv.lock`.

## Ejecutar en PowerShell

Desde esta carpeta:

```powershell
uv sync --locked
.\dbt.ps1 debug
```

`dbt.ps1` carga `config/conexion.local.json` y utiliza el entorno `.venv`
y `config/profiles.yml` automaticamente. El perfil `dev` usa OAuth:
completa el inicio de sesion en el navegador cuando dbt lo solicite.
El hostname y el HTTP Path iniciales corresponden al Warehouse
`Serverless Starter Warehouse` (ID `b73c95110ea6fc13`). La conexion OAuth se verifico con `dbt debug` el 19 de noviembre de 2026:
`Connection test: OK connection ok` y `All checks passed!`.

Para cambiar los datos de conexion:

```powershell
.\configurar.ps1 -DatabricksHost 'tu-host.cloud.databricks.com' -HttpPath '/sql/1.0/warehouses/tu-id'
```

Los valores por defecto son catalogo `workspace`, esquema de modelos
`taller_dbt_analytics` y esquema de origen `taller_dbt_raw`.
Si utilizas otro catalogo, ajusta tambien `use catalog workspace` en
los scripts de `sql` antes de ejecutarlos. Para usar un PAT, agrega
`-Target pat` al comando de configuracion; el ejecutor pedira el token
de forma oculta y lo conservara solo en el entorno de esa sesion.

## Datos de origen y ejecucion

1. Comprueba si ya existen `clientes`, `productos` y `ventas` en
   `workspace.taller_dbt_raw`.
2. Para cargar o reiniciar los datos del taller, abre `sql/01_datos.sql`
   en el editor SQL de Databricks. Este script reemplaza las tres tablas
   didacticas; ejecutalo cuando quieras cargar o reiniciar esos datos.
3. Con las tablas de origen disponibles, ejecuta:

```powershell
.\dbt.ps1 parse
.\dbt.ps1 build
```

`parse` valida la estructura y las referencias sin consultar las tablas.
`build` crea las vistas y tablas y ejecuta las pruebas de calidad.
Los modelos que crea pertenecen al esquema de destino configurado.

## Estructura

```text
dbt_project.yml             Configuracion del proyecto
config/profiles.yml        Perfiles dev (OAuth) y pat
config/conexion.local.json Conexion local, excluida de Git
models/staging/            Normalizacion de clientes, productos y ventas
models/marts/              Dimensiones, hechos y resumenes de ventas pagadas
models/schema.yml         Descripciones (Ej. 13) y pruebas de claves, relaciones y estados
tests/                    validar_rangos_venta (Ej. 11) y unicidad_mes_categoria (Ej. 14)
datos/                    CSV originales del taller
sql/                      Carga, inyeccion de errores y consultas de comprobacion
plantillas/               Enunciados originales con TODO, conservados como referencia
resultados_esperados.json  Resultados del conjunto original sin errores
```

El DNI permanece como texto para conservar los ceros iniciales.
`fact_ventas` conserva todos los estados; los resumenes solo incluyen
ventas pagadas. Los importes se redondean a dos decimales por linea.

`sql/02_inyectar_errores.sql` es un ejercicio opcional: las pruebas
deben fallar despues de ejecutarlo. Para comprobar todos los errores,
usa `.\dbt.ps1 run` y despues `.\dbt.ps1 test`. Para restaurar
el conjunto base, vuelve a cargar `sql/01_datos.sql`.

## Validacion local

Se valida el manifiesto con `dbt parse` y la sintaxis SQL de Databricks
con SQLGlot. La comprobacion local sobre los CSV originales no sustituye
la ejecucion contra el Warehouse. Consulta `VALIDACION.txt` para ver el
estado de la ultima comprobacion.
