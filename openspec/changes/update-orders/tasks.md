change: update-orders
unit: orders

## Contexto

Modificación de la unidad granular entregada `sales/orders`, contrato `0.2`, modo
`incremental_merge`, todo en UTC y sin parámetros. La única tarea `ingest_orders`
(`src/main.py`, `depends_on = []`) lee los CSV del volumen `landing.orders_files` (origen
`orders_csv`) mediante la función generada `load_files` y fusiona por `order_id` en
`bronze.orders` con `DeltaTable.merge`. La v2 añade la séptima columna `order_status_group`
STRING NOT NULL (TR-06: `OPEN` para PENDING, CONFIRMED o UNKNOWN; `CLOSED` para SHIPPED o
DELIVERED; `CANCELLED` para CANCELLED; `OTHER` en cualquier otro caso, calculado sobre el
`order_status` ya normalizado por TR-02). Las filas ya publicadas con la v1 se conservan y reciben
el grupo mediante `migrate_output` antes del primer MERGE (LG-05@1). Se conservan TR-01 a TR-05 y
QR-01 a QR-04, la tarea, el punto de entrada, el origen físico, el nombre de la salida, el bloque
`factory:names` y el recurso del bundle. Aplican LG-02@1, LG-03@1, LG-04@1 y LG-05@1 a
`bronze.orders`. Los contratos aprobados en la PR 1 son `package.toml`, `data-scenarios.toml` y el
delta de la capacidad OpenSpec `orders-ingestion`; la PR 2 no puede modificarlos.

## Rutas permitidas

- `pipelines/sales/orders/src/**`
- `pipelines/sales/orders/tests/**`
- `pipelines/sales/orders/scenario-map.toml`

## Rutas prohibidas

- `pipelines/sales/orders/package.toml`
- `pipelines/sales/orders/data-scenarios.toml`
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

- [ ] T01: Escenarios entregados del lote 1 (orders-nominal, orders-edge-normalization, orders-duplicates, orders-nulls, orders-rejection y orders-temporal-utc): con order_status_group en sus filas esperadas, la salida coincide con el oráculo por EXCEPT ALL en ambos sentidos.
- [ ] T02: Escenario orders-status-group: PENDING, CONFIRMED y el UNKNOWN por defecto dan OPEN; SHIPPED y DELIVERED dan CLOSED; CANCELLED da CANCELLED (TR-06, TR-02).
- [ ] T03: Escenario orders-status-group-edge: RETURNED y ON_HOLD dan OTHER, un estado solo con espacios se publica como UNKNOWN con OPEN y el grupo sigue a la versión ganadora de TR-04, también en el empate de updated_at expresado con desfase.
- [ ] T04: Escenarios del lote 2 (orders-second-file y orders-second-file-status-group): tras el lote 1, el segundo archivo se incorpora una sola vez con order_status_group y no altera las filas del primero (TR-05, TR-06).
- [ ] T05: TR-05: repetir la ejecución sin archivos nuevos deja bronze.orders con el mismo contenido y el mismo esquema de siete columnas.
- [ ] T06: TR-05 y TR-06: un archivo posterior con una versión más reciente de un order_id publicado y un estado de otro grupo actualiza la fila con el nuevo order_status y su order_status_group, sin duplicarla.
- [ ] T07: LG-05@1: con bronze.orders poblada según el contrato entregado de seis columnas y un archivo nuevo que no trae una clave histórica, la ejecución conserva esa fila con sus seis valores, le asigna order_status_group según TR-06 y deja la columna NOT NULL.
- [ ] T08: LG-05@1: con bronze.orders poblada con seis columnas y sin archivos nuevos, la ejecución migra a siete columnas, rellena el grupo en todas las filas sin nulos y no cambia los demás valores.
- [ ] T09: LG-05@1: reejecutar tras completar la migración, o reanudar una migración interrumpida con la columna ya añadida, deja bronze.orders con el mismo contenido y sin nulos en order_status_group.
- [ ] T10: LG-05@1: main() con migrate_output y el MERGE sustituidos por un registro de llamadas invoca migrate_output con el nombre literal "bronze.orders" y un relleno para order_status_group antes del MERGE, también sin archivos nuevos.
- [ ] T11: Contrato: bronze.orders tiene las siete columnas con los tipos y la nulidad de package.toml y order_id es único.
- [ ] T12: LG-04@1: el punto de entrada iniciado con la sesión Spark en otra zona horaria fija UTC y publica en UTC un updated_at que cruza la medianoche UTC.

## Implementación

- [ ] I01: Mantener intacto el bloque factory:names, resolver la salida solo con output_table(arguments, "bronze.orders") sin catálogos literales y fijar spark.sql.session.timeZone en UTC al inicio de main() (LG-03@1, LG-04@1).
- [ ] I02: Incorporar sin editarlo el bloque generado factory:publication con OUTPUT_SCHEMAS de siete columnas y migrate_output, y no redefinir esos nombres fuera del bloque (LG-05@1).
- [ ] I03: Definir una constante con la expresión SQL determinista de TR-06 sobre order_status (CASE con OPEN, CLOSED, CANCELLED y OTHER) y usarla en el flujo normal mediante sf.expr tras aplicar TR-02, de modo que también pueda evaluarse sobre las filas ya publicadas (LG-05@1).
- [ ] I04: Añadir order_status_group al final de OUTPUT_COLUMNS y retirar el DDL propio de la salida, ya que migrate_output la crea con el esquema del contrato si no existe.
- [ ] I05: Llamar en main(), antes de la fusión y aunque no haya archivos nuevos, a migrate_output(spark, arguments, "bronze.orders", {"order_status_group": constante TR-06}) (LG-05@1).
- [ ] I06: Conservar la lectura con load_files, el rechazo QR-01 a QR-04, la normalización TR-01 y TR-02, la conversión TR-03, la deduplicación TR-04 y la fusión por order_id con DeltaTable.merge, sin DML en SQL (LG-02@1).
- [ ] I07: Actualizar tests y scenario-map.toml: añadir orders-status-group y orders-status-group-edge a las pruebas del lote 1, incluir orders-second-file-status-group en la prueba del lote 2 y mapear cada escenario a su requisito de orders-ingestion.

## Criterios de verificación

- Los diez escenarios de `data-scenarios.toml` producen exactamente las filas esperadas en `bronze.orders` (EXCEPT ALL en ambos sentidos con 0 sobrantes y 0 faltantes) en pytest y en DEV.
- Tras cargar el segundo archivo y tras repetir la ejecución sin archivos nuevos, la tabla no cambia.
- Ninguna fila sin clave o con importe, fecha u hora no convertibles llega a `bronze.orders`.
- Una hora con desfase se guarda en UTC y, con el mismo `updated_at`, gana el importe mayor.
- `order_status_group` nunca es nulo y sigue TR-06 sobre el `order_status` publicado.
- En CERTI, el mismo commit despliega, las filas que ya estaban en `bronze.orders` conservan sus claves y valores, reciben `order_status_group` según TR-06 sin nulos y la tabla cumple el contrato de siete columnas, tipos, nulidad y clave.
- Ruff, `lint_dataframe_sql@1` (LG-02@1), `lint_catalogs@1` (LG-03@1) y el control de la llamada a `migrate_output` (LG-05@1) pasan sin excepciones.
