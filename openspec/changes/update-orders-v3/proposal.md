# Versión 3 de `sales/orders`: agrupación del estado del pedido en `bronze.orders`

## Why

Para consultar los pedidos hay que agruparlos por su estado, y hoy `bronze.orders` solo guarda
`order_status` tal como llega. El requerimiento ratificado (versión 3) añade
`order_status_group` según la regla TR-06 y pide conservar las filas ya cargadas. Esta versión
repite la versión 2, cuya ejecución falló por un defecto de la fábrica que ya está corregido; el
contenido funcional de la v2 no cambia.

## What Changes

- Nueva columna `order_status_group STRING NOT NULL` en la salida `bronze.orders`. Se añade al
  final del esquema entregado y las seis columnas existentes se mantienen igual en nombre,
  tipo y nulidad.
- Regla TR-06: con `order_status` ya normalizado por TR-02, el grupo vale `OPEN` para `PENDING`,
  `CONFIRMED` y `UNKNOWN`; `CLOSED` para `SHIPPED` y `DELIVERED`; `CANCELLED` para `CANCELLED`;
  y `OTHER` para cualquier otro estado. Nunca queda vacío.
- Migración de la salida incremental (LG-05@1): `migrate_output` añade la columna a una
  `bronze.orders` ya poblada, rellena las filas publicadas con la misma expresión SQL
  determinista de TR-06 y aplica `NOT NULL`. Se ejecuta antes del primer `MERGE`, también cuando
  no hay archivos nuevos.
- Requisitos modificados de `orders-ingestion`: «Contrato de columnas de bronze.orders» (siete
  columnas) y «Carga incremental de archivos de pedidos» (la fusión incluye la nueva columna).
  Requisitos nuevos: «Agrupación del estado del pedido» y «Migración de bronze.orders con
  order_status_group».
- `data-scenarios.toml`: las filas esperadas de los siete escenarios entregados incorporan
  `order_status_group`, y sus filas y valores de la v1 se mantienen. Hay un escenario nuevo,
  `orders-status-group` (`edge`, lote 1), que cubre `CONFIRMED`, un estado en blanco
  (`UNKNOWN`), `DELIVERED`, `CANCELLED` y un estado fuera de la lista (`OTHER`).
- Se mantienen la tarea única `ingest_orders` (`src/main.py`, `depends_on = []`), el origen
  `orders_csv` del volumen `landing.orders_files` con sus opciones CSV, el modo
  `incremental_merge`, el bloque `factory:names` y el recurso del bundle.

## Impact

- Capacidad afectada: `orders-ingestion` (delta en `specs/orders-ingestion/spec.md`).
- Contratos: `pipelines/sales/orders/package.toml` (columna añadida) y
  `pipelines/sales/orders/data-scenarios.toml` (columna esperada y escenario nuevo).
- La PR 2 modificará `pipelines/sales/orders/src/main.py`, `pipelines/sales/orders/tests/**` y
  `pipelines/sales/orders/scenario-map.toml`. El mapa conserva cada tripleta entregada como
  regresión y añade los vínculos del escenario nuevo y del caso de migración.
- Datos existentes: en DEV y CERTI, las filas ya publicadas en `bronze.orders` se conservan con
  las mismas claves y valores y reciben `order_status_group` sin nulos. Mientras dure la
  migración, el Job debe ser el único que escribe en la salida.
- No afecta a otras unidades. Las filas rechazadas siguen sin publicarse en ninguna tabla.
