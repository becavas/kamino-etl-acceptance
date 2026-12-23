# Propuesta: add-deduplicated-products-v1-5

## Why

El dominio `product_catalog` recibe en `bronze.raw_products` registros sintéticos de productos con
espacios sobrantes, códigos en minúsculas, versiones duplicadas y filas inválidas. Hace falta una
tabla `silver.deduplicated_products` limpia, validada y con una sola fila por `product_id`, cuyo
resultado sea determinista y verificable frente a un oráculo mediante EXCEPT ALL bidireccional.

## What Changes

- Alta de la unidad granular `deduplicated_products` con contrato en
  `pipelines/product_catalog/deduplicated_products/package.toml`: fuente `bronze.raw_products`,
  salida única `silver.deduplicated_products` en la capa `silver`, clave primaria `product_id`,
  comparador `except_all`, zona horaria UTC y sin parámetros.
- Esquema de salida de cinco columnas no nulas: `product_id` STRING, `name` STRING,
  `category` STRING, `price_usd` DECIMAL(10,2) y `updated_at` TIMESTAMP.
- Limpieza TR-01: trim y colapso de espacios internos en `product_id`, `name` y `category`;
  `product_id` en mayúsculas.
- Rechazos QR-01 (`product_id` nulo o vacío tras trim) y QR-02 (`price_usd` nulo o menor o igual
  que 0).
- Deduplicación TR-02 por `product_id` conservando el `updated_at` UTC más reciente y desempate
  TR-03 por mayor `price_usd` y, después, por menor `name` en orden lexicográfico.
- Catálogo de escenarios sintéticos aislados en `data-scenarios.toml` que cubre las categorías
  nominal, edge, duplicates, nulls, rejection y temporal_utc, incluido el lote ratificado de 9 filas.
- Nueva capacidad OpenSpec `deduplicated-products` con los requisitos normativos de la unidad.

## Impact

- Capacidad afectada: `deduplicated-products` (nueva).
- Código afectado en la PR 2: `pipelines/product_catalog/deduplicated_products/src/**`,
  `pipelines/product_catalog/deduplicated_products/tests/**`, su `scenario-map.toml` y el recurso
  de Job `resources/deduplicated-products.job.yml`.
- Datos: lee `bronze.raw_products` y escribe únicamente `silver.deduplicated_products`; no crea
  tablas de cuarentena ni de métricas.
- Verificación: pytest, DEV y CERTI comparan la salida con el oráculo por EXCEPT ALL en ambos
  sentidos y deben obtener 0 filas sobrantes y 0 filas faltantes.
- Sin cambios en otras unidades, esquemas, workflows ni dependencias.
