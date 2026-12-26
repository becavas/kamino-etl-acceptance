change: add-enriched-orders
unit: enriched_orders

## Contexto

Unidad granular `enriched_orders` del dominio `sales`, contrato `0.2`. Lee los orígenes `table`
`orders` (`bronze.orders`, clave `order_id`) y `customers` (`bronze.customers`, clave
`customer_id`) y publica únicamente `silver.enriched_orders` con clave `order_id`, siete columnas no
nulas y comparador `except_all`, todo en UTC, sin parámetros y en modo `idempotent_overwrite`.
Tiene dos tareas: `transform_enriched_orders` (`src/main.py`) escribe `silver.enriched_orders`, y
`check_enriched_orders_quality` (`src/check_quality.py`) depende de ella, lee su salida y no escribe
nada. Aplica TR-01 (copia del pedido sin cambios, una fila por `order_id`), TR-02 (trim y mayúsculas
en el `customer_id` de clientes y descarte de los nulos o vacíos), TR-03 (`is_known_customer`
verdadero si hay coincidencia, activo o no; un cliente repetido no duplica el pedido), TR-04 (dos
pasos), TR-05 (reescritura completa e idempotente) y QR-01 (la tarea de control falla si hay
`order_id` repetidos o nulos en cualquier columna). Los contratos aprobados en la PR 1 son
`package.toml`, `data-scenarios.toml` y la capacidad OpenSpec `enriched-orders`; la PR 2 no puede
modificarlos.

## Rutas permitidas

- `pipelines/sales/enriched_orders/src/**`
- `pipelines/sales/enriched_orders/tests/**`
- `pipelines/sales/enriched_orders/scenario-map.toml`
- `resources/enriched-orders.job.yml`

## Rutas prohibidas

- `pipelines/sales/enriched_orders/package.toml`
- `pipelines/sales/enriched_orders/data-scenarios.toml`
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

- [x] T01: Escenario nominal-known-and-unknown-customers: un pedido con cliente sale con is_known_customer verdadero y otro sin cliente, con falso.
- [x] T02: Escenario nominal-customers-without-orders-ignored: los clientes sin pedidos no generan filas.
- [x] T03: Escenario edge-customer-key-normalization: clientes con espacios laterales o minúsculas se reconocen.
- [x] T04: Escenario edge-inactive-customer-known: un cliente con is_active falso cuenta como conocido.
- [x] T05: Escenario edge-empty-customers: con bronze.customers vacía todos los pedidos salen con is_known_customer falso.
- [x] T06: Escenario edge-empty-orders: sin pedidos la salida queda vacía.
- [x] T07: Escenario edge-order-values-unchanged: importes 0.00 y 9999999999.99 y el resto de columnas del pedido se copian sin cambios.
- [x] T08: Escenario duplicates-repeated-customer: un cliente repetido de forma idéntica no duplica el pedido.
- [x] T09: Escenario duplicates-customer-variants-after-normalization: variantes del mismo customer_id normalizado no duplican los pedidos.
- [x] T10: Escenario nulls-null-customer-id-discarded: un cliente sin customer_id se descarta y el pedido sale con falso.
- [x] T11: Escenario nulls-customer-attributes-null-still-known: un cliente con atributos nulos, incluido is_active, se reconoce.
- [x] T12: Escenario rejection-blank-customer-ids-discarded: los clientes con customer_id vacío tras quitar espacios se descartan.
- [x] T13: Escenario temporal-utc-offsets-preserve-instant: updated_at con desfase se publica como el mismo instante UTC y order_date no cambia.
- [x] T14: Escenario temporal-utc-customer-timestamp-ignored: el updated_at del cliente no afecta a la marca ni al updated_at publicado.
- [x] T15: Control QR-01: la tarea de control falla si silver.enriched_orders contiene dos filas con el mismo order_id.
- [x] T16: Control QR-01: la tarea de control falla si silver.enriched_orders contiene un valor nulo en cualquiera de sus siete columnas.
- [x] T17: Control QR-01: la tarea de control termina con éxito sobre una salida válida y no crea ni modifica tablas.
- [x] T18: Idempotencia TR-05: repetir la transformación con los mismos orígenes deja silver.enriched_orders idéntica y sustituye filas previas no derivadas de los orígenes.
- [x] T19: Contrato de salida: el esquema publicado coincide con las siete columnas, tipos y nulabilidad de package.toml y order_id es único.

## Implementación

- [x] I01: Leer bronze.orders y bronze.customers con los nombres generados del contrato y fijar la zona horaria de la sesión Spark en UTC.
- [x] I02: Normalizar el customer_id de bronze.customers con trim y mayúsculas y descartar los nulos o vacíos (TR-02), reduciendo los clientes a valores distintos de customer_id.
- [x] I03: Cruzar cada pedido con los customer_id distintos mediante un left join que no multiplique filas y calcular is_known_customer como verdadero o falso sin nulos (TR-03).
- [x] I04: Proyectar las seis columnas del pedido sin cambios más is_known_customer con los tipos declarados (TR-01).
- [x] I05: Reescribir silver.enriched_orders entera en formato Delta en src/main.py, de forma idempotente y sin crear tablas ni archivos no declarados (TR-05).
- [x] I06: Implementar en src/check_quality.py la tarea de control que lee silver.enriched_orders, cuenta order_id repetidos y filas con algún valor nulo y lanza un error que haga fallar la corrida si alguno es mayor que cero, sin escribir nada (TR-04, QR-01).

## Criterios de verificación

- Las pruebas T01 a T19 fallan por aserción conductual antes de implementar y pasan después.
- Cada escenario de data-scenarios.toml figura una vez por salida en scenario-map.toml.
- La comparación EXCEPT ALL bidireccional devuelve 0 filas sobrantes y 0 faltantes en pytest, DEV y CERTI.
- silver.enriched_orders tiene exactamente una fila por order_id de bronze.orders y ningún valor nulo.
- La tarea check_enriched_orders_quality depende de transform_enriched_orders, no escribe tablas y hace fallar la corrida ante order_id repetidos o nulos.
- Repetir la corrida con los mismos orígenes produce la misma tabla.
- El diff de la PR 2 se limita a las rutas permitidas y no altera los contratos aprobados.
