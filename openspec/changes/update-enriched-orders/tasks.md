change: update-enriched-orders
unit: enriched_orders

## Contexto

Modificación de la unidad granular `enriched_orders` del dominio `sales`, contrato `0.2`, ya
entregada por `add-enriched-orders`. Se conservan los orígenes `table` `orders` (`bronze.orders`,
clave `order_id`) y `customers` (`bronze.customers`, clave `customer_id`), la salida única
`silver.enriched_orders` (clave `order_id`, comparador `except_all`), la zona UTC, la ausencia de
parámetros, el modo `idempotent_overwrite`, las tareas `transform_enriched_orders` (`src/main.py`,
escribe la salida) y `check_enriched_orders_quality` (`src/check_quality.py`, depende de la anterior
y no escribe), el recurso del bundle y los bloques `factory:names`. El cambio añade la columna no
nula `is_active_customer` BOOLEAN al final del esquema (ocho columnas) según TR-07 (verdadero si al
menos un registro coincidente tras TR-02 tiene `is_active` verdadero; falso si el cliente falta o
solo tiene registros falsos o nulos; un único resultado por pedido) y explicita TR-06 (cada corrida
reemplaza por completo la salida con el conjunto actual de entradas). TR-01 a TR-05 y QR-01 se
mantienen; QR-01 cubre ahora las ocho columnas. La publicación usa el bloque generado
`publish_output` (LG-01), DataFrames de PySpark sin SQL de datos (LG-02), los nombres resueltos por
las funciones de la fábrica (LG-03) y la sesión Spark en UTC en cada punto de entrada (LG-04). Los
contratos aprobados en la PR 1 son `package.toml`, `data-scenarios.toml` y el delta de la capacidad
`enriched-orders`; la PR 2 no puede modificarlos.

## Rutas permitidas

- `pipelines/sales/enriched_orders/src/**`
- `pipelines/sales/enriched_orders/tests/**`
- `pipelines/sales/enriched_orders/scenario-map.toml`

## Rutas prohibidas

- `pipelines/sales/enriched_orders/package.toml`
- `pipelines/sales/enriched_orders/data-scenarios.toml`
- `resources/enriched-orders.job.yml`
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

- [ ] T01: Escenario nominal-known-and-unknown-customers ampliado: cliente activo con is_active_customer verdadero y cliente ausente con falso.
- [ ] T02: Escenario nominal-customers-without-orders-ignored ampliado: los dos pedidos de clientes activos salen con is_active_customer verdadero.
- [ ] T03: Escenario edge-customer-key-normalization ampliado: clientes activos con espacios o minúsculas dan is_active_customer verdadero.
- [ ] T04: Escenario edge-inactive-customer-known ampliado: un cliente con is_active falso es conocido pero sale con is_active_customer falso.
- [ ] T05: Escenario edge-empty-customers ampliado: con bronze.customers vacía todos los pedidos salen con ambas marcas falsas.
- [ ] T06: Escenario edge-empty-orders: sin pedidos la salida queda vacía.
- [ ] T07: Escenario edge-order-values-unchanged ampliado: los valores del pedido se copian sin cambios y la marca activa sigue al cliente.
- [ ] T08: Escenario duplicates-repeated-customer ampliado: un cliente activo repetido no duplica el pedido.
- [ ] T09: Escenario duplicates-customer-variants-after-normalization ampliado: variantes activas e inactivas dan un único is_active_customer verdadero.
- [ ] T10: Escenario nulls-null-customer-id-discarded ampliado: un registro activo sin customer_id no activa el pedido.
- [ ] T11: Escenario nulls-customer-attributes-null-still-known ampliado: is_active nulo da is_active_customer falso.
- [ ] T12: Escenario rejection-blank-customer-ids-discarded ampliado: los registros activos con customer_id vacío se descartan.
- [ ] T13: Escenario temporal-utc-offsets-preserve-instant ampliado: updated_at con desfase se publica en UTC y la marca activa sigue al cliente.
- [ ] T14: Escenario temporal-utc-customer-timestamp-ignored ampliado: el updated_at del cliente no afecta a ninguna de las dos marcas.
- [ ] T15: Escenario nominal-active-inactive-and-missing-customers: cliente activo verdadero, inactivo falso y ausente falso.
- [ ] T16: Escenario edge-active-flag-only-on-normalized-variant: el registro activo solo coincide tras TR-02 y un prefijo parecido no cuenta.
- [ ] T17: Escenario duplicates-contradictory-active-states: estados contradictorios producen una sola fila por pedido con el resultado de TR-07.
- [ ] T18: Escenario nulls-active-flag-null-or-false-only: registros con is_active nulo o falso dan is_active_customer falso, nunca nulo.
- [ ] T19: Escenario rejection-discarded-active-record-not-counted: un registro activo descartado por TR-02 no activa el pedido.
- [ ] T20: Escenario temporal-utc-active-flag-ignores-customer-recency: un registro activo antiguo basta aunque haya uno inactivo posterior.
- [ ] T21: Control QR-01: la tarea de control falla si silver.enriched_orders contiene dos filas con el mismo order_id.
- [ ] T22: Control QR-01: la tarea de control falla si silver.enriched_orders contiene un valor nulo en cualquiera de sus ocho columnas, incluida is_active_customer.
- [ ] T23: Control QR-01: la tarea de control termina con éxito sobre una salida válida y no crea ni modifica tablas.
- [ ] T24: Idempotencia TR-05: repetir la transformación con los mismos orígenes deja silver.enriched_orders idéntica.
- [ ] T25: Reemplazo TR-06: una segunda corrida con entradas modificadas elimina el pedido retirado, publica una vez el modificado con valores y marca activa actuales y una vez el nuevo, y EXCEPT ALL contra el oráculo de la segunda corrida da cero en ambos sentidos.
- [ ] T26: Contrato y publicación: main() llama a publish_output una sola vez para silver.enriched_orders con el esquema de ocho columnas de package.toml, cubriendo una salida existente de siete columnas que migra de esquema.
- [ ] T27: Zona horaria LG-04: cada punto de entrada fija la sesión Spark en UTC aunque se inicie en otra zona y un instante que cruza la medianoche UTC se publica correctamente.

## Implementación

- [ ] I01: Mantener en src/main.py y src/check_quality.py la sesión Spark fijada en UTC y los nombres resueltos con las funciones generadas, sin tocar el bloque factory:names (LG-03, LG-04).
- [ ] I02: Conservar la normalización de customer_id de bronze.customers con trim y mayúsculas y el descarte de nulos o vacíos (TR-02).
- [ ] I03: Agregar los clientes normalizados a una fila por customer_id con un indicador de existencia y un indicador activo verdadero solo si algún registro tiene is_active verdadero, tratando falso y nulo como no activo (TR-03, TR-07).
- [ ] I04: Cruzar cada pedido con ese agregado mediante un left join que no multiplique filas y calcular is_known_customer e is_active_customer como booleanos sin nulos.
- [ ] I05: Proyectar las seis columnas del pedido sin cambios, is_known_customer, updated_at e is_active_customer en el orden y con los tipos de package.toml (TR-01).
- [ ] I06: Publicar silver.enriched_orders con una sola llamada a publish_output desde main(), que reemplaza la tabla entera y migra el esquema con DDL explícito, sin SQL de datos ni escrituras alternativas (TR-05, TR-06, LG-01, LG-02).
- [ ] I07: Ampliar en src/check_quality.py la comprobación de nulos a las ocho columnas y mantener el fallo ante order_id repetidos, sin escribir nada (TR-04, QR-01).
- [ ] I08: Añadir en scenario-map.toml una entrada por cada escenario nuevo y mantener las entregadas, ligadas a los requisitos de la capacidad enriched-orders.

## Criterios de verificación

- Las pruebas T01 a T27 fallan por aserción conductual antes de implementar y pasan después.
- Cada escenario de data-scenarios.toml figura una vez por salida en scenario-map.toml.
- La comparación EXCEPT ALL bidireccional devuelve 0 filas sobrantes y 0 faltantes en pytest, DEV y CERTI, también tras una segunda corrida con entradas modificadas.
- silver.enriched_orders tiene exactamente una fila por order_id de bronze.orders, ocho columnas y ningún valor nulo.
- Las siete columnas entregadas en v1 conservan nombre, tipo, nulabilidad y valores en los escenarios entregados.
- La tarea check_enriched_orders_quality depende de transform_enriched_orders, no escribe tablas y hace fallar la corrida ante order_id repetidos o nulos.
- Las tareas, puntos de entrada, recurso del bundle y bloques factory:names coinciden con los entregados.
- El diff de la PR 2 se limita a las rutas permitidas y no altera los contratos aprobados.
