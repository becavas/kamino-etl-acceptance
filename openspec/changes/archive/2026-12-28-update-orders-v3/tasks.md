change: update-orders-v3
unit: orders

## Contexto

Modificación de la unidad entregada `sales/orders` (modelo `granular`, contrato `0.2`, UTC,
modo `incremental_merge`). La tarea única `ingest_orders` (`src/main.py`, sin dependencias) no
cambia de estructura: lee la tabla técnica con `load_files`, rechaza (QR-01 a QR-04),
normaliza (TR-01, TR-02), convierte a UTC (TR-03), deduplica (TR-04) y fusiona por `order_id`
(TR-05). Ahora además calcula `order_status_group` (TR-06) con una expresión SQL determinista
compartida entre el flujo normal (`sf.expr`) y el relleno de la migración. Antes del `MERGE`,
`main()` llama a `migrate_output(spark, arguments, "bronze.orders", {...})`, también si no hay
archivos nuevos. Lineamientos aplicables a `bronze.orders`: LG-02@1, LG-03@1, LG-04@1 y LG-05@1.

## Rutas permitidas

- `pipelines/sales/orders/src/**`
- `pipelines/sales/orders/tests/**`
- `pipelines/sales/orders/scenario-map.toml`

## Rutas prohibidas

- `pipelines/sales/orders/package.toml`
- `pipelines/sales/orders/data-scenarios.toml`
- `resources/orders.job.yml`
- `openspec/specs/**`
- `.github/**`
- `scripts/**`
- `schemas/**`
- Cualquier otra unidad bajo pipelines/

## Pruebas requeridas

- [x] T1: Regresión de los seis escenarios del primer lote entregados (orders-nominal, orders-edge-normalization, orders-duplicates, orders-nulls, orders-rejection y orders-temporal-utc), ahora con order_status_group en las filas esperadas (EXCEPT ALL en ambos sentidos sin diferencias).
- [x] T2: Escenario nuevo orders-status-group: TR-06 asigna OPEN a CONFIRMED y a un estado en blanco publicado como UNKNOWN, CLOSED a DELIVERED, CANCELLED a CANCELLED y OTHER a RETURNED.
- [x] T3: Regresión de orders-second-file: TR-05 incorpora el segundo lote una sola vez con order_status_group y reejecutar sin archivos nuevos no cambia la tabla.
- [x] T4: Regresión TR-05 y TR-04: un archivo posterior con una versión más reciente de un order_id ya publicado actualiza la fila y recalcula su order_status_group.
- [x] T5: Migración LG-05@1 sin archivos nuevos: con bronze.orders poblada con el contrato de seis columnas, que incluye un order_id ausente de la fuente, la ejecución conserva claves y valores, rellena order_status_group según TR-06 y la columna queda NOT NULL.
- [x] T6: Migración LG-05@1 con archivo nuevo: tras migrar las filas históricas, los pedidos del archivo se fusionan con su order_status_group y las filas históricas siguen con su relleno.
- [x] T7: LG-04@1: la migración y la carga se ejecutan con la sesión Spark iniciada en una zona distinta de UTC y siguen guardando updated_at en UTC.
- [x] T8: Contrato: bronze.orders tiene las siete columnas con los tipos y la nulidad de package.toml y order_id es único.

## Implementación

- [x] I1: Definir una constante con la expresión SQL determinista de TR-06 sobre order_status (CASE con OPEN, CLOSED, CANCELLED y OTHER) y usarla con sf.expr tanto en el flujo normal como en el relleno de la migración.
- [x] I2: Añadir order_status_group a las columnas de salida y al DDL literal de bronze.orders como STRING NOT NULL, después de updated_at.
- [x] I3: Calcular order_status_group después de aplicar TR-02, de modo que un estado ausente o en blanco se clasifique como UNKNOWN y, por tanto, OPEN.
- [x] I4: En main(), después de fijar la sesión en UTC y antes de merge_orders, llamar a migrate_output(spark, arguments, "bronze.orders", {"order_status_group": <constante TR-06>}) con el nombre lógico literal, también cuando no haya archivos nuevos (LG-05@1).
- [x] I5: Conservar sin cambios el bloque factory:names y el bloque factory:publication generado; resolver la salida solo con output_table (LG-03@1).
- [x] I6: Mantener la fusión con DeltaTable.merge y no usar DML en SQL. spark.sql queda solo para el DDL literal autorizado (LG-02@1).

## Criterios de verificación

- Los ocho escenarios de `data-scenarios.toml` producen exactamente las filas esperadas en `bronze.orders` (EXCEPT ALL en ambos sentidos con 0 sobrantes y 0 faltantes) en pytest y en DEV.
- Un segundo archivo se incorpora una sola vez y, al repetir la ejecución sin archivos nuevos, la tabla no cambia.
- Ninguna fila sin clave o con importe, fecha u hora no convertibles llega a `bronze.orders`.
- Una hora con desfase se guarda en UTC y, con el mismo `updated_at`, gana el importe mayor.
- En CERTI, el mismo commit despliega y las filas que ya estaban en `bronze.orders` conservan claves y valores y reciben `order_status_group` según TR-06, sin nulos. La tabla cumple el contrato de siete columnas, tipos, nulidad y clave.
- Ruff, `lint_dataframe_sql@1` (LG-02@1) y `lint_catalogs@1` (LG-03@1) pasan sin excepciones, y la puerta de contratos acepta el esquema como solo aditivo y encuentra la llamada a `migrate_output` en el punto de entrada.
