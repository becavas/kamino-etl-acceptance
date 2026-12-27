change: update-enriched-orders-v2
unit: enriched_orders

## Contexto

Modificación de la unidad granular entregada `enriched_orders` del dominio `sales`, contrato `0.2`,
modo `idempotent_overwrite`, todo en UTC y sin parámetros. Lee `orders` (`bronze.orders`, clave
`order_id`) y `customers` (`bronze.customers`, clave `customer_id`) y publica únicamente
`silver.enriched_orders` con clave `order_id` y comparador `except_all`. La v2 añade la octava
columna `is_active_customer` BOOLEAN no nula (TR-07: verdadero si al menos un registro coincidente
tras TR-02 tiene `is_active` verdadero; falso para clientes ausentes o con solo registros falsos o
nulos; sin duplicar pedidos y sin depender del `updated_at` del cliente) y precisa TR-06 (cada
corrida reemplaza por completo la salida anterior). Se conservan TR-01, TR-02, TR-03, TR-04, TR-05
y QR-01 y la semántica de los siete campos de la v1. Las tareas `transform_enriched_orders`
(`src/main.py`, escribe `silver.enriched_orders`) y `check_enriched_orders_quality`
(`src/check_quality.py`, depende de la anterior, `outputs = []`) no cambian, ni sus bloques
`factory:names`, ni el recurso del bundle. Aplican LG-01, LG-02, LG-03 y LG-04 a
`silver.enriched_orders`. Los contratos aprobados en la PR 1 son `package.toml`,
`data-scenarios.toml` y el delta de la capacidad OpenSpec `enriched-orders`; la PR 2 no puede
modificarlos.

## Rutas permitidas

- `pipelines/sales/enriched_orders/src/**`
- `pipelines/sales/enriched_orders/tests/**`
- `pipelines/sales/enriched_orders/scenario-map.toml`

## Rutas prohibidas

- `pipelines/sales/enriched_orders/package.toml`
- `pipelines/sales/enriched_orders/data-scenarios.toml`
- `openspec/specs/**`
- `openspec/changes/**`
- `resources/**`
- `.github/**`
- `schemas/**`
- `scripts/**`
- `tools/**`
- `pyproject.toml`
- `uv.lock`
- `databricks.yml`
- `pipelines/**` de otras unidades o dominios

## Pruebas requeridas

- [x] T01: Escenarios entregados de la v1 (los catorce de data-scenarios.toml): con la columna is_active_customer añadida a sus filas esperadas, la salida coincide con el oráculo por EXCEPT ALL en ambos sentidos.
- [x] T02: Escenario nominal-active-and-inactive-customers: un cliente activo da is_active_customer verdadero y uno inactivo, conocido pero con falso.
- [x] T03: Escenario edge-active-match-only-after-normalization: el único registro activo coincide solo tras trim y mayúsculas y el pedido sale activo.
- [x] T04: Escenario duplicates-contradictory-active-states: registros repetidos con estados verdadero y falso dan una fila por pedido con verdadero; solo falsos dan falso.
- [x] T05: Escenario nulls-null-active-states: registros con is_active nulo o falso dan falso; un nulo junto a un verdadero da verdadero.
- [x] T06: Escenario rejection-discarded-active-record-not-counted: un registro activo sin customer_id se descarta y no activa el pedido.
- [x] T07: Escenario temporal-utc-active-not-latest-record: un registro activo anterior basta aunque el más reciente esté inactivo y el updated_at del pedido cruza la medianoche UTC.
- [x] T08: Segunda corrida TR-06: tras una primera corrida, retirar un pedido, modificar otro (order_status, updated_at y cliente que pasa a inactivo) y añadir uno nuevo; la segunda corrida coincide con su oráculo por EXCEPT ALL en ambos sentidos, sin filas obsoletas ni repetidas.
- [x] T09: Idempotencia TR-05: repetir la transformación con los mismos orígenes deja silver.enriched_orders idéntica y sustituye filas previas no derivadas de los orígenes.
- [x] T10: Control QR-01: la tarea de control falla si silver.enriched_orders contiene dos filas con el mismo order_id.
- [x] T11: Control QR-01: la tarea de control falla si hay un valor nulo en cualquiera de las ocho columnas, incluida is_active_customer.
- [x] T12: Control QR-01: la tarea de control termina con éxito sobre una salida válida de ocho columnas y no crea ni modifica tablas.
- [x] T13: Contrato de salida: el esquema publicado coincide con las ocho columnas, tipos, orden y nulabilidad de package.toml y order_id es único.
- [x] T14: LG-01: main() con publish_output sustituido por un registro de llamadas invoca exactamente una vez publish_output con el nombre literal "silver.enriched_orders" y un DataFrame con los tipos del contrato.
- [x] T15: LG-01: publicar sobre una salida existente con datos y el mismo esquema reemplaza su contenido en un solo commit.
- [x] T16: LG-01: publicar sobre la salida v1 de siete columnas migra al esquema de ocho columnas con DDL explícito y deja solo las filas actuales.
- [x] T17: LG-01: si la escritura falla durante la migración, la salida recupera los datos y el esquema anteriores y la corrida termina con error.
- [x] T18: LG-04: el punto de entrada iniciado con la sesión Spark en otra zona horaria fija UTC y publica un updated_at que cruza la medianoche UTC como el mismo instante.

## Implementación

- [x] I01: Mantener la lectura de bronze.orders y bronze.customers con source_table y output_table del bloque factory:names intacto, sin catálogos literales, y fijar spark.sql.session.timeZone en UTC al inicio de main() en ambos puntos de entrada (LG-03, LG-04).
- [x] I02: Conservar TR-01, TR-02 y TR-03: copiar el pedido sin cambios, normalizar customer_id de clientes con trim y mayúsculas, descartar nulos o vacíos y calcular is_known_customer sin duplicar pedidos.
- [x] I03: Agregar los clientes normalizados por customer_id con una sola fila por clave y un indicador de actividad verdadero si algún registro tiene is_active verdadero, tratando nulo como falso e ignorando updated_at del cliente (TR-07).
- [x] I04: Cruzar cada pedido con ese agregado mediante un left join que no multiplique filas y proyectar las ocho columnas en el orden y con los tipos del contrato, con is_active_customer falso y no nulo para clientes ausentes.
- [x] I05: Sustituir en src/main.py la función publish basada en CREATE OR REPLACE TABLE e insertInto por el bloque generado factory:publication de la tarea transform_enriched_orders, renderizado desde el package.toml v2 sin editarlo, y una única llamada publish_output(spark, arguments, "silver.enriched_orders", df) alcanzable desde main() (LG-01, TR-05, TR-06).
- [x] I06: Usar solo DataFrames de PySpark para leer, transformar y comprobar, sin SQL de datos (LG-02).
- [x] I07: Adaptar src/check_quality.py para leer silver.enriched_orders con output_table y contar order_id repetidos y filas con algún nulo en cualquiera de las ocho columnas, lanzando un error si alguno es mayor que cero, sin escribir nada (TR-04, QR-01).
- [x] I08: Actualizar scenario-map.toml con una entrada por cada escenario nuevo y la salida silver.enriched_orders, conservando las entradas de los catorce escenarios entregados.

## Criterios de verificación

- Las pruebas T01 a T18 pasan tras implementar; las que exigen is_active_customer o publish_output fallan por aserción conductual antes.
- Cada escenario de data-scenarios.toml figura una vez por salida en scenario-map.toml.
- La comparación EXCEPT ALL bidireccional devuelve 0 filas sobrantes y 0 faltantes en pytest, DEV y CERTI, y también en pytest para la segunda corrida con entradas modificadas.
- silver.enriched_orders tiene exactamente una fila por order_id de bronze.orders, ocho columnas y ningún valor nulo.
- Los siete campos entregados en la v1 conservan sus valores en todos los escenarios entregados.
- La tarea check_enriched_orders_quality depende de transform_enriched_orders, no escribe tablas y hace fallar la corrida ante order_id repetidos o nulos.
- src/main.py contiene el bloque factory:publication generado sin cambios y una sola llamada publish_output por salida; no quedan escrituras CREATE OR REPLACE ni insertInto fuera de ese bloque.
- Los bloques factory:names, las tareas, sus dependencias y resources/enriched-orders.job.yml no cambian.
- El diff de la PR 2 se limita a las rutas permitidas y no altera los contratos aprobados.
