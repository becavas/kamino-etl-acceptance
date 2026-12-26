change: add-customer-sales-mart
unit: customer_sales_mart

## Contexto

Unidad `customer_sales_mart` del dominio `sales`, modelo `data_product`, contrato `0.2`. Lee los
orígenes `table` `bronze_customers` (`bronze.customers`, clave `customer_id`) y `enriched_orders`
(`silver.enriched_orders`, clave `order_id`) y publica `gold.dim_customer` (clave `customer_id`,
seis columnas no nulas) y `gold.fact_sales` (clave `order_id`, siete columnas no nulas), ambas con
comparador `except_all`, todo en UTC, sin parámetros y en modo `idempotent_overwrite`. Tiene dos
tareas: `build_dim_customer` (`src/dim_customer.py`) escribe `gold.dim_customer`, y
`build_fact_sales` (`src/fact_sales.py`) depende de ella, lee la dimensión recién producida y
escribe `gold.fact_sales` (TR-05). Aplica TR-01 (limpieza de texto), TR-02 (STANDARD y false por
defecto), QR-01 a QR-04 (rechazo de clientes sin clave, sin nombre, sin updated_at o con
country_code distinto de dos letras), TR-03 (una fila por customer_id: updated_at UTC más reciente
y, en empate, customer_name menor), TR-04 (ventas COMPLETED con net_amount_usd mayor que cero y
cliente presente en la dimensión, con segmento y país de la dimensión) y TR-06 (reescritura
completa e idempotente). Los contratos aprobados en la PR 1 son `package.toml`,
`data-scenarios.toml` y la capacidad OpenSpec `customer-sales-mart`; la PR 2 no puede modificarlos.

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

- [x] T01: Escenario nominal-completed-sales-take-dimension: dos clientes válidos llegan a la dimensión y solo sus pedidos COMPLETED llegan al hecho con segmento y país de la dimensión.
- [x] T02: Escenario nominal-customer-without-sales-in-dimension: un cliente sin pedidos llega a la dimensión y no genera filas en el hecho.
- [x] T03: Escenario edge-customer-text-normalization: customer_id, customer_name, customer_segment y country_code se limpian según TR-01.
- [x] T04: Escenario edge-segment-and-active-defaults: customer_segment nulo o vacío se guarda como STANDARD e is_active nulo como false.
- [x] T05: Escenario edge-empty-orders: sin pedidos la dimensión se publica y el hecho queda vacío.
- [x] T06: Escenario edge-empty-sources: con los dos orígenes vacíos las dos salidas quedan vacías.
- [x] T07: Escenario duplicates-latest-customer-version-wins: queda la versión de updated_at más reciente y la venta usa su segmento y país.
- [x] T08: Escenario duplicates-tie-break-lowest-name: con el mismo updated_at gana el customer_name menor en orden alfabético.
- [x] T09: Escenario duplicates-identical-customer-rows: un cliente repetido de forma idéntica queda una sola vez y no duplica ventas.
- [x] T10: Escenario nulls-required-customer-fields: clientes sin customer_id, customer_name, updated_at o country_code no llegan a la dimensión ni sus pedidos al hecho.
- [x] T11: Escenario rejection-invalid-customer-values: customer_id o customer_name vacíos y country_code distinto de dos letras se rechazan; " pt " se acepta como PT.
- [x] T12: Escenario rejection-newest-version-rejected: si la versión más reciente se rechaza, se publica la versión válida anterior.
- [x] T13: Escenario rejection-orders-filtered-from-fact: se excluyen del hecho importes 0.00 y negativos, estados distintos de COMPLETED y clientes ausentes de la dimensión.
- [x] T14: Escenario temporal-utc-offsets-normalized: updated_at con desfase se publica en UTC en ambas salidas y order_date no cambia.
- [x] T15: Escenario temporal-utc-latest-by-instant: la versión vigente se decide por el instante UTC.
- [x] T16: Escenario temporal-utc-tie-across-offsets: el mismo instante con desfases distintos empata y decide el customer_name menor.
- [x] T17: Dependencia TR-05: la tarea build_fact_sales lee gold.dim_customer producida por build_dim_customer y no recalcula la dimensión desde bronze.customers.
- [x] T18: Idempotencia TR-06: repetir las dos tareas con los mismos orígenes deja ambas salidas idénticas y sustituye filas previas no derivadas de los orígenes.
- [x] T19: Contrato de salidas: los esquemas publicados de gold.dim_customer y gold.fact_sales coinciden con columnas, tipos y nulabilidad de package.toml y sus claves son únicas.

## Implementación

- [x] I01: Leer bronze.customers y silver.enriched_orders con los nombres generados del contrato y fijar la zona horaria de la sesión Spark en UTC.
- [x] I02: En src/dim_customer.py, limpiar customer_id, customer_name, customer_segment y country_code según TR-01 y aplicar los valores por defecto STANDARD y false de TR-02.
- [x] I03: En src/dim_customer.py, descartar las filas que incumplan QR-01 a QR-04, con country_code validado como exactamente dos letras tras la limpieza de TR-01.
- [x] I04: En src/dim_customer.py, conservar una fila por customer_id entre las no rechazadas ordenando por updated_at UTC descendente y customer_name ascendente (TR-03), y reescribir gold.dim_customer entera en Delta con los tipos declarados.
- [x] I05: En src/fact_sales.py, leer gold.dim_customer recién escrita, filtrar pedidos con order_status igual a COMPLETED y net_amount_usd mayor que cero y cruzarlos por customer_id con la dimensión mediante inner join (TR-04).
- [x] I06: En src/fact_sales.py, proyectar order_id, customer_id, order_date, net_amount_usd y updated_at del pedido y customer_segment y country_code de la dimensión, y reescribir gold.fact_sales entera en Delta de forma idempotente (TR-06).

## Criterios de verificación

- Las pruebas T01 a T19 fallan por aserción conductual antes de implementar y pasan después.
- Cada escenario de data-scenarios.toml figura una vez por cada una de las dos salidas en scenario-map.toml.
- La comparación EXCEPT ALL bidireccional devuelve 0 filas sobrantes y 0 faltantes en gold.dim_customer y gold.fact_sales en pytest, DEV y CERTI.
- gold.dim_customer tiene una sola fila por customer_id y gold.fact_sales una sola por order_id, sin valores nulos.
- La tarea build_fact_sales depende de build_dim_customer y usa la dimensión producida en la misma corrida.
- Repetir la corrida con los mismos orígenes produce las mismas tablas.
- Umbrales usados: longitud exacta 2 de country_code (QR-02) y net_amount_usd mayor que 0 (TR-04), ambos ratificados sin derivación adicional.
- El diff de la PR 2 se limita a las rutas permitidas y no altera los contratos aprobados.
