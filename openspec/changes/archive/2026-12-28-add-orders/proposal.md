# Alta de la unidad `sales/orders`: ingesta de pedidos CSV hacia `bronze.orders`

## Why

Los pedidos llegan como archivos CSV al volumen `landing.orders_files` y hoy no existe una tabla
que los consolide. Se necesita `bronze.orders` con una fila por `order_id`, claves normalizadas,
horas en UTC y una carga incremental que no vuelva a procesar un archivo ya incorporado.

## What Changes

- Nueva unidad ETL `sales/orders`, modelo `granular`, contrato `0.2`, zona horaria UTC.
- Origen único `orders_csv` de tipo `volume` (`landing.orders_files`, CSV delimitado por comas,
  `null_value` vacío y horas con formato `yyyy-MM-dd'T'HH:mm:ssXXX`).
- Salida única `bronze.orders` con clave `order_id` y las columnas `order_id`, `customer_id`,
  `order_date`, `order_status`, `net_amount_usd` (`DECIMAL(12,2)`) y `updated_at` (`TIMESTAMP`),
  todas obligatorias.
- Modo de reejecución `incremental_merge`: cada archivo entra una sola vez en la tabla técnica
  de texto que gestiona la fábrica y la salida se actualiza por `order_id` con `DeltaTable.merge`.
- Reglas ratificadas: normalización de claves (TR-01), estado `UNKNOWN` por defecto (TR-02),
  conversión a UTC (TR-03), deduplicación por `updated_at` con desempate por importe (TR-04),
  carga incremental (TR-05) y rechazo de filas inválidas (QR-01 a QR-04).
- Una sola tarea `ingest_orders` (`src/main.py`): lectura, rechazo, normalización,
  deduplicación y fusión forman una única fase sin dependencias entre tareas.
- Siete escenarios sintéticos: seis en el primer lote y uno en el segundo lote de aceptación.

## Impact

- Capacidad nueva: `orders-ingestion`.
- Contratos nuevos: `pipelines/sales/orders/package.toml` y `pipelines/sales/orders/data-scenarios.toml`.
- La PR 2 añadirá `pipelines/sales/orders/src/**`, `pipelines/sales/orders/tests/**`,
  `pipelines/sales/orders/scenario-map.toml` y el recurso `resources/orders.job.yml` generado.
- No afecta a otras unidades ni a tablas existentes. Las filas rechazadas no se publican en
  ninguna tabla: el requerimiento no ratifica una cuarentena.
