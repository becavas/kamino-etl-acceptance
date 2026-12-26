change: add-customer-sales-mart
unit: customer_sales_mart

## Contexto

Unidad `customer_sales_mart` del dominio `sales`, modelo `data_product`, contrato `0.2`. Lee los
orígenes `table` `bronze_customers` (`bronze.customers`, clave `customer_id`) y `enriched_orders`
(`silver.enriched_orders`, clave `order_id`) y publica en la capa `gold` `gold.dim_customer` (clave
`customer_id`, seis columnas no nulas) y `gold.fact_sales` (clave `order_id`, siete columnas no
nulas), ambas con comparador `except_all`, todo en UTC, sin parámetros y en modo
`idempotent_overwrite`. Tiene dos tareas: `build_dim_customer` (`src/build_dim_customer.py`) escribe
`gold.dim_customer`, y `build_fact_sales` (`src/build_fact_sales.py`) depende de ella, lee la
dimensión recién escrita y escribe `gold.fact_sales`. Aplica TR-01 (limpieza de texto), TR-02
(`STANDARD` y `false` por defecto), QR-01 a QR-04 (rechazo de clientes sin clave, con país que no
queda en dos letras, sin nombre o sin `updated_at`), TR-03 (una fila por `customer_id` entre las no
rechazadas: `updated_at` UTC más reciente y, si empatan, `customer_name` menor), TR-04 (hecho con
pedidos `COMPLETED`, importe mayor que cero y cliente presente en la dimensión de la misma corrida,
con segmento y país de la dimensión), TR-05 (dos pasos encadenados) y TR-06 (reescritura completa e
idempotente). Los contratos aprobados en la PR 1 son `package.toml`, `data-scenarios.toml` y la
capacidad OpenSpec `customer-sales-mart`; la PR 2 no puede modificarlos.

## Rutas permitidas

- `pipelines/sales/customer_sales_mart/src/**`
- `pipelines/sales/customer_sales_mart/tests/**`
- `pipelines/sales/customer_sales_mart/scenario-map.toml`
- `resources/customer-sales-mart.job.yml`

## Rutas prohibidas

- `pipelines/sales/customer_sales_mart/package.toml`
- `pipelines/sales/customer_sales_mart/data-scenarios.toml`
- `openspec/specs/**`
- `.github/**`
- `schemas/**`
- `scripts/**`
- `tools/**`
- `pyproject.toml`
- `uv.lock`
- `databricks.yml`
- `pipelines/**` de otras unidades o dominios

## Pruebas requeridas

- [ ] T01: Escenario nominal-dimension-and-fact: dos clientes válidos llegan a la dimensión y sus ventas completadas toman de ella segmento y país.
- [ ] T02: Escenario nominal-customer-without-sales: un cliente sin pedidos llega a la dimensión y no genera filas en el hecho.
- [ ] T03: Escenario edge-text-cleaning: se quitan espacios laterales, se reducen los espacios internos del nombre y se pasan a mayúsculas clave, segmento y país.
- [ ] T04: Escenario edge-blank-segment-defaults-to-standard: un customer_segment vacío o con solo espacios se guarda como STANDARD.
- [ ] T05: Escenario edge-amount-boundaries-included: las ventas completadas con importe 0.01 y 9999999999.99 se publican sin cambios.
- [ ] T06: Escenario edge-empty-sources: con los dos orígenes vacíos las dos salidas quedan vacías.
- [ ] T07: Escenario edge-orders-without-customers: sin clientes la dimensión queda vacía y ningún pedido llega al hecho.
- [ ] T08: Escenario duplicates-latest-customer-version: un cliente repetido queda con su versión más reciente y la venta usa ese segmento y país.
- [ ] T09: Escenario duplicates-tie-breaker-customer-name: con el mismo updated_at gana el customer_name menor en orden alfabético.
- [ ] T10: Escenario duplicates-variants-after-normalization: variantes de un customer_id con espacios o minúsculas forman un único cliente.
- [ ] T11: Escenario duplicates-identical-customer-rows: un cliente repetido de forma idéntica queda una vez y no duplica su venta.
- [ ] T12: Escenario nulls-optional-attributes-defaulted: sin customer_segment ni is_active se guardan STANDARD y false.
- [ ] T13: Escenario nulls-required-attributes-rejected: clientes sin customer_id, customer_name, updated_at o country_code se rechazan y sus pedidos no llegan al hecho.
- [ ] T14: Escenario rejection-invalid-customer-values: se rechazan customer_id o customer_name en blanco y country_code que no queda en dos letras.
- [ ] T15: Escenario rejection-newer-invalid-version-ignored: una versión más reciente pero rechazada no sustituye a la anterior válida.
- [ ] T16: Escenario rejection-orders-filtered-from-fact: no llegan al hecho pedidos no completados, con importe cero o negativo ni de clientes ausentes de la dimensión.
- [ ] T17: Escenario temporal-utc-offsets-preserve-instant: updated_at con desfase se publica como el mismo instante UTC y order_date no cambia.
- [ ] T18: Escenario temporal-utc-latest-version-by-instant: la versión vigente se elige por instante UTC y no por la hora local.
- [ ] T19: Escenario temporal-utc-same-instant-tie: el mismo instante con distinto desfase empata y gana el customer_name menor.
- [ ] T20: Idempotencia TR-06: repetir las dos tareas con los mismos orígenes deja ambas tablas idénticas y sustituye filas previas no derivadas de los orígenes.
- [ ] T21: Encadenamiento TR-05: build_fact_sales toma customer_segment y country_code de la gold.dim_customer escrita por build_dim_customer en la misma corrida y no de bronze.customers.
- [ ] T22: Contrato de salida: los esquemas publicados de gold.dim_customer y gold.fact_sales coinciden con columnas, tipos y nulabilidad de package.toml y sus claves son únicas.

## Implementación

- [ ] I01: Leer bronze.customers y silver.enriched_orders con los nombres generados del contrato y fijar la zona horaria de la sesión Spark en UTC.
- [ ] I02: En src/build_dim_customer.py, limpiar customer_id, customer_name, customer_segment y country_code según TR-01 y aplicar los valores por defecto STANDARD y false de TR-02.
- [ ] I03: Descartar los clientes que cumplen QR-01, QR-02, QR-03 o QR-04 antes de deduplicar.
- [ ] I04: Elegir una fila por customer_id entre las no rechazadas con updated_at UTC más reciente y desempate por customer_name menor (TR-03) y reescribir gold.dim_customer entera en formato Delta.
- [ ] I05: En src/build_fact_sales.py, leer la gold.dim_customer recién escrita, filtrar pedidos COMPLETED con net_amount_usd mayor que cero, cruzarlos por customer_id con la dimensión y proyectar segmento y país de la dimensión y el resto del pedido sin cambios (TR-04, TR-05).
- [ ] I06: Reescribir gold.fact_sales entera en formato Delta, de forma idempotente y sin crear tablas ni archivos no declarados (TR-06).

## Criterios de verificación

- Las pruebas T01 a T22 fallan por aserción conductual antes de implementar y pasan después.
- Cada escenario de data-scenarios.toml figura una vez por cada una de las dos salidas en scenario-map.toml.
- La comparación EXCEPT ALL bidireccional devuelve 0 filas sobrantes y 0 faltantes en gold.dim_customer y en gold.fact_sales en pytest, DEV y CERTI.
- gold.dim_customer tiene una fila por customer_id válido y gold.fact_sales una fila por order_id incluido, sin valores nulos.
- La tarea build_fact_sales depende de build_dim_customer y usa la dimensión producida en la misma corrida.
- Repetir la corrida con los mismos orígenes produce las mismas tablas.
- El diff de la PR 2 se limita a las rutas permitidas y no altera los contratos aprobados.
