change: add-orders
unit: orders

## Contexto

Alta de la unidad `sales/orders` (modelo `granular`, contrato `0.2`, UTC). Una única tarea
`ingest_orders` con punto de entrada `src/main.py` lee los CSV del volumen `landing.orders_files`
mediante la función generada `load_files`, rechaza las filas inválidas (QR-01 a QR-04), normaliza
claves (TR-01), aplica el estado por defecto (TR-02), convierte `updated_at` a UTC (TR-03),
deduplica por `order_id` (TR-04) y fusiona el resultado en `bronze.orders` con
`DeltaTable.merge` (TR-05, `incremental_merge`). La deduplicación se calcula sobre todas las
filas de la tabla técnica de texto, que acumula cada archivo una sola vez. Lineamientos:
LG-02@1 (DataFrames y `DeltaTable.merge`; SQL solo para DDL literal), LG-03@1 (nombres con
`output_table` y bloque `factory:names` intacto) y LG-04@1 (sesión en UTC y
`try_to_timestamp` con `yyyy-MM-dd'T'HH:mm:ssXXX`), aplicables a `bronze.orders`.

## Rutas permitidas

- `pipelines/sales/orders/src/**`
- `pipelines/sales/orders/tests/**`
- `pipelines/sales/orders/scenario-map.toml`
- `resources/orders.job.yml`

## Rutas prohibidas

- `pipelines/sales/orders/package.toml`
- `pipelines/sales/orders/data-scenarios.toml`
- `openspec/specs/**`
- `.github/**`
- `scripts/**`
- `schemas/**`
- Cualquier otra unidad bajo pipelines/

## Pruebas requeridas

- [ ] T1: Escenario orders-nominal: dos pedidos válidos se publican tal cual en bronze.orders (EXCEPT ALL en ambos sentidos sin diferencias).
- [ ] T2: Escenario orders-edge-normalization: TR-01 recorta y pasa a mayúsculas las claves; importe máximo 9999999999.99, importe entero 42 publicado como 42.00 y fecha 2028-02-29.
- [ ] T3: Escenario orders-duplicates: TR-04 conserva la versión de updated_at más reciente, también entre claves que solo difieren en espacios o mayúsculas, y con empate gana el net_amount_usd mayor.
- [ ] T4: Escenario orders-nulls: TR-02 guarda UNKNOWN si falta order_status; QR-01 rechaza order_id o customer_id nulos o en blanco y QR-02 rechaza el importe ausente.
- [ ] T5: Escenario orders-rejection: QR-02, QR-03 y QR-04 rechazan importes no convertibles o desbordados, fechas inválidas y horas sin zona antes de deduplicar.
- [ ] T6: Escenario orders-temporal-utc: TR-03 y LG-04@1 guardan en UTC las horas con desfase y deduplican por instante, con la sesión iniciada en una zona distinta de UTC.
- [ ] T7: Escenario orders-second-file: TR-05 incorpora el segundo lote una sola vez y no altera las filas del primero.
- [ ] T8: TR-05: repetir la ejecución sin archivos nuevos deja bronze.orders con el mismo contenido.
- [ ] T9: TR-05 y TR-04: un archivo posterior con una versión más reciente de un order_id ya publicado actualiza esa fila sin duplicarla.
- [ ] T10: Contrato: bronze.orders tiene las seis columnas con los tipos y la nulidad de package.toml y order_id es único.

## Implementación

- [ ] I1: Fijar `spark.sql.session.timeZone` en UTC al inicio de `main` antes de leer o convertir marcas temporales (LG-04@1).
- [ ] I2: Obtener la tabla técnica con `load_files(spark, arguments, "orders_csv")` y leerla con `spark.table`; no editar el bloque generado `factory:names` (LG-03@1).
- [ ] I3: Normalizar order_id y customer_id con `trim` y `upper`, y sustituir order_status nulo o vacío por UNKNOWN.
- [ ] I4: Convertir con `try_cast` a DECIMAL(12,2), `try_to_date` y `try_to_timestamp` con `yyyy-MM-dd'T'HH:mm:ssXXX`, y descartar las filas con claves vacías o conversiones nulas.
- [ ] I5: Deduplicar con una ventana por order_id ordenada por updated_at descendente y net_amount_usd descendente, conservando la primera fila.
- [ ] I6: Crear `bronze.orders` si no existe con DDL literal y fusionar por order_id con `DeltaTable.merge` (actualizar coincidentes, insertar nuevas), sin DML en SQL (LG-02@1).
- [ ] I7: Resolver la salida solo con `output_table(arguments, "bronze.orders")`, sin catálogos literales (LG-03@1).

## Criterios de verificación

- Los siete escenarios de `data-scenarios.toml` producen exactamente las filas esperadas en `bronze.orders` (EXCEPT ALL en ambos sentidos con 0 sobrantes y 0 faltantes) en pytest y en DEV.
- Tras cargar el segundo archivo y tras repetir la ejecución sin archivos nuevos, la tabla no cambia.
- Ninguna fila sin clave o con importe, fecha u hora no convertibles llega a `bronze.orders`.
- Una hora con desfase se guarda en UTC y, con el mismo `updated_at`, gana el importe mayor.
- En CERTI, el mismo commit despliega y `bronze.orders` cumple el contrato de columnas, tipos, nulidad y clave.
- Ruff, el control `lint_dataframe_sql@1` (LG-02@1) y `lint_catalogs@1` (LG-03@1) pasan sin excepciones.
