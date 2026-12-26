# Propuesta: add-customer-sales-mart

## Why

El dominio `sales` dispone de los clientes en `bronze.customers` y de los pedidos enriquecidos en
`silver.enriched_orders`, pero no publica en gold una dimensión de clientes depurada ni un hecho de
ventas completadas coherente con ella. Hace falta publicar `gold.dim_customer`, con una sola fila
vigente por cliente válido, y `gold.fact_sales`, donde cada venta completada toma el segmento y el
país de la dimensión producida en la misma corrida, de forma determinista y verificable frente a un
oráculo mediante EXCEPT ALL bidireccional en ambas salidas.

## What Changes

- Alta de la unidad `customer_sales_mart` del dominio `sales`, modelo `data_product`, con contrato
  `0.2` en `pipelines/sales/customer_sales_mart/package.toml`: orígenes `table`
  `bronze_customers` (`bronze.customers`, clave `customer_id`) y `enriched_orders`
  (`silver.enriched_orders`, clave `order_id`), zona horaria UTC, sin parámetros y relanzamiento
  `idempotent_overwrite` (no hay orígenes `volume`).
- Dos salidas en la capa `gold`, ambas con comparador `except_all` y todas sus columnas no nulas:
  - `gold.dim_customer`, clave `customer_id`: `customer_id` STRING, `customer_name` STRING,
    `customer_segment` STRING, `country_code` STRING, `is_active` BOOLEAN y `updated_at` TIMESTAMP.
  - `gold.fact_sales`, clave `order_id`: `order_id` STRING, `customer_id` STRING,
    `customer_segment` STRING, `country_code` STRING, `order_date` DATE, `net_amount_usd`
    DECIMAL(12,2) y `updated_at` TIMESTAMP.
- Dos tareas (TR-05): `build_dim_customer` (`src/build_dim_customer.py`) escribe
  `gold.dim_customer`; `build_fact_sales` (`src/build_fact_sales.py`) depende de la anterior, lee
  la dimensión recién producida y escribe `gold.fact_sales`.
- TR-01: en la dimensión se quitan los espacios laterales de `customer_id`, `customer_name`,
  `customer_segment` y `country_code`, se reducen a uno los espacios repetidos dentro de
  `customer_name` y se pasan a mayúsculas `customer_id`, `customer_segment` y `country_code`.
- TR-02: `customer_segment` ausente o vacío se guarda como `STANDARD`; `is_active` ausente, como
  `false`.
- QR-01 a QR-04: se rechazan, sin llegar a la dimensión, los clientes con `customer_id` nulo o
  vacío tras quitar espacios, con `country_code` que no queda en exactamente dos letras tras
  limpiarlo, con `customer_name` nulo o vacío tras quitar espacios o con `updated_at` nulo.
- TR-03: entre las filas no rechazadas, una fila por `customer_id`: la de `updated_at` UTC más
  reciente y, si empatan, la de `customer_name` menor en orden alfabético.
- TR-04: el hecho incluye solo pedidos con `order_status` igual a `COMPLETED`, `net_amount_usd`
  mayor que cero y `customer_id` presente en la dimensión de la misma corrida; toma de ella
  `customer_segment` y `country_code`, y del pedido el resto de columnas sin cambios.
- TR-06: cada corrida reescribe las dos tablas enteras; repetirla con los mismos datos da las
  mismas tablas.
- Catálogo de escenarios sintéticos en `pipelines/sales/customer_sales_mart/data-scenarios.toml`
  que cubre nominal, edge, duplicates, nulls, rejection y temporal_utc en un único lote de
  aceptación, con filas esperadas para las dos salidas.
- Nueva capacidad OpenSpec `customer-sales-mart` con los requisitos normativos de la unidad.

## Impact

- Capacidad afectada: `customer-sales-mart` (nueva).
- Código afectado en la PR 2: `pipelines/sales/customer_sales_mart/src/**`,
  `pipelines/sales/customer_sales_mart/tests/**` y
  `pipelines/sales/customer_sales_mart/scenario-map.toml`, más el recurso de Job
  `resources/customer-sales-mart.job.yml` que genere la fábrica.
- Datos: lee únicamente `bronze.customers` y `silver.enriched_orders` y escribe únicamente
  `gold.dim_customer` y `gold.fact_sales`; no crea tablas de cuarentena ni de métricas. Las filas
  rechazadas simplemente no se publican.
- Dependencia de datos: consume la salida de la unidad `enriched_orders`, cuyo contrato no cambia;
  la columna `is_known_customer` del origen no decide la inclusión en el hecho, que depende solo de
  la dimensión producida en la misma corrida.
- Verificación: pytest, DEV y CERTI comparan cada salida con su oráculo por EXCEPT ALL en ambos
  sentidos y deben obtener 0 filas sobrantes y 0 faltantes; en CERTI el mismo commit despliega y
  las dos tablas cumplen el contrato de columnas, tipos y clave.
- Sin cambios en otras unidades, esquemas, workflows ni dependencias.
