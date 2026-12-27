# Propuesta: update-enriched-orders-v2

## Why

La unidad `enriched_orders` del dominio `sales` publica en `silver.enriched_orders` una fila por
pedido con la marca `is_known_customer`, pero no indica si el cliente del pedido tiene algún
registro activo en `bronze.customers`. El requerimiento ratificado "Pedidos enriquecidos con
indicador de cliente activo" pide añadir esa marca (`is_active_customer`) sin alterar la semántica
de los siete campos entregados en la v1, y precisar que cada corrida reemplaza por completo la
salida anterior a partir del conjunto actual de entradas, de modo que una segunda corrida con
entradas modificadas coincida con su oráculo por EXCEPT ALL en ambos sentidos.

## What Changes

- Contrato `0.2` en `pipelines/sales/enriched_orders/package.toml`: se añade a
  `silver.enriched_orders` la columna `is_active_customer` BOOLEAN no nula como octava columna. Se
  conservan sin cambios los orígenes `orders` (`bronze.orders`) y `customers` (`bronze.customers`),
  la clave `order_id`, el comparador `except_all`, la zona UTC, `parameters = {}`, el modo
  `idempotent_overwrite` y las dos tareas `transform_enriched_orders` (`src/main.py`) y
  `check_enriched_orders_quality` (`src/check_quality.py`, dependiente de la anterior y sin
  salidas).
- TR-07 (nuevo): `is_active_customer` es verdadero si al menos un registro de `bronze.customers` que
  coincide con el pedido tras TR-02 tiene `is_active` verdadero; es falso para clientes ausentes o
  con solo registros falsos o nulos. Los registros repetidos o contradictorios producen un único
  resultado por pedido y el `updated_at` del cliente no interviene.
- TR-06 (nuevo): cada corrida reemplaza por completo la salida anterior; un pedido retirado
  desaparece, uno modificado aparece una vez con sus valores actuales y uno nuevo aparece una vez.
- Se mantienen TR-01, TR-02, TR-03, TR-04, TR-05 y QR-01; QR-01 cubre ahora también la nueva
  columna al exigir ausencia de nulos en cualquier columna.
- Delta OpenSpec de la capacidad existente `enriched-orders`: `## MODIFIED Requirements` para
  "Contrato de orígenes y salida" (ocho columnas) y "Reescritura idempotente" (TR-06), y
  `## ADDED Requirements` para "Marca de cliente activo" (TR-07).
- `data-scenarios.toml`: los catorce escenarios entregados conservan sus identificadores, todas sus
  filas y los valores de las columnas de la v1; sus filas esperadas incorporan
  `is_active_customer`. Se añaden seis escenarios nuevos (nominal, edge, duplicates, nulls,
  rejection y temporal_utc) para TR-07, todos en el lote de aceptación 1.

## Impact

- Capacidad afectada: `enriched-orders` (existente).
- Código afectado en la PR 2: `pipelines/sales/enriched_orders/src/**`,
  `pipelines/sales/enriched_orders/tests/**` y `pipelines/sales/enriched_orders/scenario-map.toml`.
  No cambian tareas, puntos de entrada, dependencias, orígenes físicos, nombres de salida, bloques
  `factory:names` ni el recurso `resources/enriched-orders.job.yml`.
- Publicación (LG-01): la PR 2 publica la salida con una única llamada
  `publish_output(spark, args, "silver.enriched_orders", df)` desde `main()` y el bloque generado de
  publicación con el esquema de ocho columnas, en lugar del `CREATE OR REPLACE TABLE` +
  `insertInto` actual. Como el esquema pasa de siete a ocho columnas, la primera corrida en cada
  entorno sigue la rama de migración con DDL explícito, que publica una versión vacía antes de
  insertar y restaura la versión anterior si la carga falla.
- Datos: lee únicamente `bronze.orders` y `bronze.customers` y escribe únicamente
  `silver.enriched_orders`; sin tablas de cuarentena ni de métricas.
- Verificación: pytest, DEV y CERTI comparan la salida con el oráculo por EXCEPT ALL en ambos
  sentidos (0 sobrantes y 0 faltantes). Sin origen `volume` no hay lote de aceptación 2, así que la
  segunda corrida con entradas modificadas (TR-06) se verifica en pytest contra su propio oráculo.
- Sin cambios en otras unidades, esquemas, workflows ni dependencias.
