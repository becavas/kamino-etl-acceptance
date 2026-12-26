# Propuesta: add-customer-sales-mart

## Why

El dominio `sales` dispone de los clientes en `bronze.customers` y de los pedidos enriquecidos en
`silver.enriched_orders`, pero no publica en la capa gold una dimensión de clientes depurada ni un
hecho de ventas completadas coherente con ella. Hace falta publicar `gold.dim_customer` con una
sola fila vigente por cliente válido y `gold.fact_sales` con las ventas completadas que toman el
segmento y el país de esa misma dimensión producida en la corrida, de forma determinista y
verificable frente a un oráculo mediante EXCEPT ALL bidireccional en las dos salidas.

## What Changes

- Alta de la unidad `customer_sales_mart` del dominio `sales`, modelo `data_product`, con contrato
  `0.2` en `pipelines/sales/customer_sales_mart/package.toml`: orígenes `table` `bronze_customers`
  (`bronze.customers`, clave `customer_id`) y `enriched_orders` (`silver.enriched_orders`, clave
  `order_id`), zona horaria UTC, sin parámetros y relanzamiento `idempotent_overwrite` (no hay
  orígenes `volume`).
- Salida `gold.dim_customer` (capa `gold`, clave `customer_id`, comparador `except_all`) con seis
  columnas no nulas: `customer_id` STRING, `customer_name` STRING, `customer_segment` STRING,
  `country_code` STRING, `is_active` BOOLEAN y `updated_at` TIMESTAMP.
- Salida `gold.fact_sales` (capa `gold`, clave `order_id`, comparador `except_all`) con siete
  columnas no nulas: `order_id` STRING, `customer_id` STRING, `customer_segment` STRING,
  `country_code` STRING, `order_date` DATE, `net_amount_usd` DECIMAL(12,2) y `updated_at` TIMESTAMP.
- Dos tareas (TR-05): `build_dim_customer` (`src/dim_customer.py`) escribe `gold.dim_customer`;
  `build_fact_sales` (`src/fact_sales.py`) depende de la anterior, lee la dimensión recién
  producida y escribe `gold.fact_sales`.
- TR-01: en la dimensión se quitan los espacios laterales de `customer_id`, `customer_name`,
  `customer_segment` y `country_code`, se reducen a uno los espacios repetidos de `customer_name`
  y se pasan a mayúsculas `customer_id`, `customer_segment` y `country_code`.
- TR-02: `customer_segment` nulo o vacío se guarda como `STANDARD` e `is_active` nulo como `false`.
- QR-01 a QR-04: se rechazan los clientes con `customer_id` nulo o vacío, con `country_code` que no
  quede formado por exactamente dos letras tras limpiarlo, con `customer_name` nulo o vacío o con
  `updated_at` nulo. Umbral ratificado en QR-02: longitud exacta 2.
- TR-03: entre las filas no rechazadas queda una por `customer_id`, la de `updated_at` UTC más
  reciente y, en empate, la de `customer_name` menor en orden alfabético
  (`temporal_contract.tie_breaker_rule`).
- TR-04: el hecho incluye solo pedidos con `order_status` igual a `COMPLETED`, `net_amount_usd`
  mayor que cero (umbral ratificado en TR-04: 0, exclusivo) y `customer_id` presente en la
  dimensión de la misma corrida; toma de ella `customer_segment` y `country_code` y del pedido el
  resto de columnas sin cambios. La columna de origen `is_known_customer` no decide la inclusión.
- TR-06: cada corrida reescribe las dos tablas enteras; repetirla con los mismos datos da las
  mismas tablas.
- Catálogo de escenarios sintéticos en `pipelines/sales/customer_sales_mart/data-scenarios.toml`
  que cubre nominal, edge, duplicates, nulls, rejection y temporal_utc en un único lote de
  aceptación.
- Nueva capacidad OpenSpec `customer-sales-mart` con los requisitos normativos de la unidad.

## Impact

- Capacidad afectada: `customer-sales-mart` (nueva).
- Código afectado en la PR 2: `pipelines/sales/customer_sales_mart/src/**`,
  `pipelines/sales/customer_sales_mart/tests/**` y
  `pipelines/sales/customer_sales_mart/scenario-map.toml`, más el recurso de Job
  `resources/customer-sales-mart.job.yml` que genere la fábrica.
- Datos: lee únicamente `bronze.customers` y `silver.enriched_orders` (y, en la segunda tarea,
  `gold.dim_customer` producida por la primera) y escribe únicamente `gold.dim_customer` y
  `gold.fact_sales`; no crea tablas de cuarentena ni de métricas: las filas rechazadas se descartan.
- Dependencia de datos: la unidad consume la salida de la unidad `enriched_orders`, cuyos
  `customer_id` ya llegan normalizados.
- Verificación: pytest, DEV y CERTI comparan las dos salidas con el oráculo por EXCEPT ALL en ambos
  sentidos y deben obtener 0 filas sobrantes y 0 faltantes; en CERTI el mismo commit despliega y
  las dos tablas cumplen el contrato de columnas, tipos y clave.
- Sin cambios en otras unidades, esquemas, workflows ni dependencias.
