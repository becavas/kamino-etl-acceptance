# Propuesta: update-orders

## Why

La unidad `sales/orders` publica en `bronze.orders` una fila por `order_id` con seis columnas,
pero no agrupa los estados del pedido. La versión 2 del requerimiento ratificado "Ingesta de
pedidos desde archivos CSV hacia bronze.orders" pide añadir `order_status_group` (TR-06) y
conservar las filas ya cargadas: en una tabla con datos, las filas existentes mantienen sus
claves y valores y reciben el grupo calculado, sin nulos.

## What Changes

- Contrato `0.2` en `pipelines/sales/orders/package.toml`: se añade a `bronze.orders` la séptima
  columna `order_status_group` STRING no nula. Se conservan sin cambios el origen `orders_csv`
  (`landing.orders_files`, sus columnas y opciones CSV), la clave `order_id`, el comparador
  `except_all`, la zona UTC, `parameters = {}`, el modo `incremental_merge` y la única tarea
  `ingest_orders` (`src/main.py`, sin dependencias).
- TR-06 (nuevo): `order_status_group` vale `OPEN` para `PENDING`, `CONFIRMED` o `UNKNOWN`;
  `CLOSED` para `SHIPPED` o `DELIVERED`; `CANCELLED` para `CANCELLED`; `OTHER` en cualquier otro
  caso. Se calcula sobre el `order_status` publicado, ya normalizado por TR-02, y nunca queda vacío.
- Migración aditiva (LG-05@1): en el primer run de la v2, `main()` llama a
  `migrate_output(spark, arguments, "bronze.orders", {"order_status_group": <expresión TR-06>})`
  antes del MERGE, también sin archivos nuevos. La columna se añade, se rellena en las filas ya
  publicadas con la misma expresión determinista del flujo normal y pasa a NOT NULL.
- Se mantienen TR-01 a TR-05 y QR-01 a QR-04 sin cambios de conducta.
- Delta OpenSpec de la capacidad existente `orders-ingestion`: `## MODIFIED Requirements` para
  "Contrato de columnas de bronze.orders" (siete columnas) y `## ADDED Requirements` para
  "Grupo de estado del pedido" (TR-06) y "Migración de las filas ya publicadas".
- `data-scenarios.toml`: los siete escenarios entregados conservan sus identificadores, todas sus
  filas y los valores de las columnas de la v1; sus filas esperadas incorporan
  `order_status_group`. Se añaden `orders-status-group` (nominal, lote 1),
  `orders-status-group-edge` (edge, lote 1) y `orders-second-file-status-group` (nominal, lote 2).

## Impact

- Capacidad afectada: `orders-ingestion` (existente).
- Código afectado en la PR 2: `pipelines/sales/orders/src/**`, `pipelines/sales/orders/tests/**`
  y `pipelines/sales/orders/scenario-map.toml`. No cambian la tarea, el punto de entrada, las
  dependencias, el origen físico, el nombre de la salida, el bloque `factory:names` ni el recurso
  `resources/orders.job.yml`. El punto de entrada incorpora sin editarlo el bloque generado
  `factory:publication` con `OUTPUT_SCHEMAS` de siete columnas y `migrate_output`.
- Datos: en DEV y CERTI la primera ejecución de la v2 migra `bronze.orders` en sitio; el Job debe
  ser el único escritor de la salida durante la migración. No se crean tablas nuevas; las filas
  rechazadas siguen sin publicarse en ninguna tabla.
- Verificación: pytest y DEV comparan la salida con el oráculo por EXCEPT ALL en ambos sentidos;
  CERTI comprueba el contrato de siete columnas, la clave y la ausencia de nulos sobre la tabla
  con datos.
- Sin cambios en otras unidades, esquemas, workflows ni dependencias.
