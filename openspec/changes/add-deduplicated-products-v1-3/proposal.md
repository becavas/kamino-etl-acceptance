# Propuesta: add-deduplicated-products-v1-3

## Why

El catálogo de productos llega a `bronze.raw_products` con registros duplicados, espacios
sobrantes, códigos en minúsculas y filas inválidas (código nulo o vacío, precio nulo o no
positivo). Los consumidores de la capa silver necesitan una tabla limpia, validada y con una
única fila por `product_id`, elegida de forma determinista según la marca temporal UTC más
reciente, para que pytest, DEV y CERTI comparen el resultado contra el oráculo con EXCEPT ALL
bidireccional sin diferencias.

## What Changes

- Alta de la unidad ETL granular `deduplicated_products` en el dominio `product_catalog`, con
  contrato `package.toml` que declara la fuente lógica `bronze.raw_products` y la única salida
  `silver.deduplicated_products` (capa `silver`, clave `product_id`, comparador `except_all`).
- Limpieza de texto (TR-01): trim y colapso de espacios internos consecutivos en `product_id`,
  `name` y `category`; `product_id` además se normaliza a mayúsculas.
- Rechazo de filas (QR-01 y QR-02): `product_id` nulo o vacío tras trim y `price_usd` nulo o
  menor o igual que 0 no se publican.
- Deduplicación (TR-02 y TR-03): una fila por `product_id`, la de `updated_at` UTC más
  reciente; ante empate exacto, mayor `price_usd` y después menor `name` lexicográfico.
- Esquema de salida de cinco columnas no nulas: `product_id STRING`, `name STRING`,
  `category STRING`, `price_usd DECIMAL(10,2)` y `updated_at TIMESTAMP` en UTC.
- Catálogo `data-scenarios.toml` con escenarios sintéticos aislados de las seis categorías
  obligatorias: nominal, edge, duplicates, nulls, rejection y temporal_utc.
- Nueva capacidad OpenSpec `deduplicated-products` con requisitos normativos y escenarios.

## Impact

- Capacidad afectada: `deduplicated-products` (nueva).
- Código afectado en la PR 2: `pipelines/product_catalog/deduplicated_products/src/**`,
  `pipelines/product_catalog/deduplicated_products/tests/**` y `scenario-map.toml` de la unidad.
- Datos: lee `bronze.raw_products` y escribe solo `silver.deduplicated_products`; no se crean
  tablas de cuarentena ni métricas, por lo que las filas rechazadas se descartan.
- Sin parámetros de ejecución (`parameters = {}`), sin credenciales y sin datos reales.
- No modifica otras unidades ETL, workflows ni especificaciones existentes.
