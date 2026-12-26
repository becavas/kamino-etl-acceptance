change: add-orders
unit: orders

## Contexto

Unidad granular `orders` del dominio `sales`, contrato `0.2`. Lee el origen `volume` `orders_csv`
(archivos CSV de `landing.orders_files`, delimitador `,`, nulo como celda vacía y marcas temporales
`yyyy-MM-dd'T'HH:mm:ssXXX`) y publica únicamente `bronze.orders` con clave `order_id`, seis
columnas no nulas y comparador `except_all`, todo en UTC, sin parámetros y con una sola tarea
`ingest_orders` (`src/main.py`) en modo `incremental_merge`. Aplica TR-01 (trim y mayúsculas en
`order_id` y `customer_id`), TR-02 (`order_status` ausente o vacío pasa a `UNKNOWN`), TR-03
(`updated_at` con zona convertido a UTC), TR-04 (una fila por `order_id`: `updated_at` más reciente
y, en empate, `net_amount_usd` mayor), TR-05 (cada archivo se incorpora una sola vez, un archivo
nuevo actualiza por `order_id` y añade, y repetir sin archivos nuevos no cambia la tabla) y los
rechazos QR-01 a QR-04. Los contratos aprobados en la PR 1 son `package.toml`, `data-scenarios.toml`
y la capacidad OpenSpec `orders`; la PR 2 no puede modificarlos.

## Rutas permitidas

- `pipelines/sales/orders/src/**`
- `pipelines/sales/orders/tests/**`
- `pipelines/sales/orders/scenario-map.toml`
- `resources/orders.job.yml`

## Rutas prohibidas

- `pipelines/sales/orders/package.toml`
- `pipelines/sales/orders/data-scenarios.toml`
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

- [ ] T01: Escenario nominal-clean-orders: dos pedidos válidos del primer archivo se publican sin cambios.
- [ ] T02: Escenario nominal-second-file-new-orders: los pedidos de un segundo archivo se añaden una sola vez.
- [ ] T03: Escenario edge-key-normalization: order_id y customer_id se guardan sin espacios laterales y en mayúsculas.
- [ ] T04: Escenario edge-blank-status-unknown: un order_status formado solo por espacios se guarda como UNKNOWN.
- [ ] T05: Escenario edge-amount-bounds: se conservan 0.00 y 9999999999.99 como DECIMAL(12,2).
- [ ] T06: Escenario duplicates-latest-version-wins: se conserva la versión con updated_at UTC más reciente.
- [ ] T07: Escenario duplicates-tie-higher-amount: el empate de updated_at se resuelve por mayor net_amount_usd.
- [ ] T08: Escenario duplicates-exact-copies: dos filas idénticas producen una sola fila.
- [ ] T09: Escenario nulls-missing-keys-rejected: se rechazan filas sin order_id o customer_id o con clave solo de espacios.
- [ ] T10: Escenario nulls-status-and-required-values: order_status ausente pasa a UNKNOWN y sin importe, fecha u hora se rechaza.
- [ ] T11: Escenario rejection-unparseable-values: se rechazan importes no convertibles, fechas inválidas y horas sin zona.
- [ ] T12: Escenario rejection-all-invalid: si todas las filas son inválidas, no se publica ninguna.
- [ ] T13: Escenario temporal-utc-offset-conversion: las horas con desfase se guardan en UTC, incluido el cambio de día.
- [ ] T14: Escenario temporal-utc-ordering-by-instant: la versión más reciente se decide por el instante UTC.
- [ ] T15: Escenario temporal-utc-same-instant-tie: el mismo instante con zonas distintas empata y gana el importe mayor.
- [ ] T16: Incremental: con dos archivos sucesivos, el segundo actualiza por order_id una fila existente y añade las nuevas sin duplicar.
- [ ] T17: Idempotencia: repetir la ejecución sin archivos nuevos deja bronze.orders sin cambios.
- [ ] T18: Contrato de salida: el esquema publicado coincide con las seis columnas, tipos y nulabilidad de package.toml y order_id es único.

## Implementación

- [ ] I01: Incorporar los archivos nuevos del origen orders_csv con la función generada load_files, que añade cada archivo una sola vez a la tabla técnica de texto.
- [ ] I02: Aplicar TR-01 sobre order_id y customer_id y TR-02 sobre order_status.
- [ ] I03: Aplicar QR-01 a QR-04 excluyendo claves nulas o vacías e importes, fechas y horas no convertibles con el formato declarado.
- [ ] I04: Convertir updated_at con su zona a TIMESTAMP UTC (TR-03) y fijar la zona horaria de la sesión Spark en UTC.
- [ ] I05: Deduplicar por order_id con una ventana ordenada por updated_at UTC descendente y net_amount_usd descendente, conservando la primera fila (TR-04).
- [ ] I06: Actualizar por order_id las filas existentes y añadir las nuevas en bronze.orders sin efecto al repetir sin archivos nuevos (TR-05).
- [ ] I07: Proyectar las seis columnas con los tipos declarados y escribir únicamente bronze.orders en formato Delta, sin crear tablas ni archivos no declarados.

## Criterios de verificación

- Las pruebas T01 a T18 fallan por aserción conductual antes de implementar y pasan después.
- Cada escenario de data-scenarios.toml figura una vez por salida en scenario-map.toml.
- La comparación EXCEPT ALL bidireccional devuelve 0 filas sobrantes y 0 faltantes en pytest, DEV y CERTI.
- Tras cargar el segundo lote y tras repetir sin archivos nuevos, bronze.orders no cambia respecto a lo esperado.
- La salida no contiene filas con claves nulas o vacías ni importes, fechas u horas no convertibles.
- bronze.orders tiene exactamente una fila por order_id y todas sus horas están en UTC.
- El diff de la PR 2 se limita a las rutas permitidas y no altera los contratos aprobados.
