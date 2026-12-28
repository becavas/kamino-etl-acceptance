# Versión 4 de `sales/orders`: marca de pedido de importe alto en `bronze.orders`

## Why

Para consultar los pedidos hay que distinguir los de importe alto, y hoy `bronze.orders` no
guarda esa marca. El requerimiento ratificado (versión 4) añade `is_high_value` según la regla
TR-07 y pide conservar las filas ya cargadas, incluida su `order_status_group` de la versión 3.

## What Changes

- Nueva columna `is_high_value BOOLEAN NOT NULL` en la salida `bronze.orders`. Se añade al final
  del esquema entregado y las siete columnas existentes se mantienen igual en nombre, tipo y
  nulidad.
- Regla TR-07: `is_high_value` es verdadero si `net_amount_usd >= 100.00` y falso en otro caso.
  Se calcula sobre la fila que gana la deduplicación de TR-04 y nunca queda vacío. El umbral
  `100.00` es el valor ratificado en TR-07 y en el criterio de aceptación de 100.00 frente a
  99.99 USD. No requiere derivación.
- Migración de la salida incremental (LG-05@1): `migrate_output` añade la columna a una
  `bronze.orders` ya poblada, rellena las filas publicadas con la misma expresión SQL
  determinista de TR-07 y aplica `NOT NULL`. Se ejecuta antes del primer `MERGE`, también cuando
  no hay archivos nuevos. El mapa de relleno conserva la expresión de `order_status_group` para
  los destinos que aún tengan ese esquema pendiente.
- Requisitos modificados de `orders-ingestion`: «Contrato de columnas de bronze.orders» (ocho
  columnas) y «Carga incremental de archivos de pedidos» (la fusión incluye `is_high_value`).
  Requisitos nuevos: «Marca de pedido de importe alto» y «Migración de bronze.orders con
  is_high_value». Los demás requisitos, incluida la migración de `order_status_group`, no
  cambian.
- `data-scenarios.toml`: las filas esperadas de los ocho escenarios entregados incorporan
  `is_high_value` y conservan sus filas y valores anteriores. Hay un escenario nuevo,
  `orders-high-value` (`edge`, lote 1), que cubre 100.00 exactos, 99.99, un importe entero
  `100` y un empate de `updated_at` entre 99.99 y 100.00.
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
  las mismas claves y valores, incluida `order_status_group`, y reciben `is_high_value` sin
  nulos. Mientras dure la migración, el Job debe ser el único que escribe en la salida.
- No afecta a otras unidades. Las filas rechazadas siguen sin publicarse en ninguna tabla.
