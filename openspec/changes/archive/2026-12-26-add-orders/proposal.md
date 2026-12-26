# Propuesta: add-orders

## Why

El dominio `sales` recibe los pedidos como archivos CSV en el volumen `landing.orders_files`. Hace
falta incorporarlos en `bronze.orders` con una sola fila por `order_id`, claves normalizadas, horas
en UTC, filas inválidas excluidas y sin volver a procesar un archivo ya cargado, de forma que el
resultado sea determinista y verificable frente a un oráculo mediante EXCEPT ALL bidireccional.

## What Changes

- Alta de la unidad granular `orders` del dominio `sales` con contrato `0.2` en
  `pipelines/sales/orders/package.toml`: origen `volume` `orders_csv` sobre
  `landing.orders_files` (CSV con delimitador `,`, nulo como celda vacía y marcas temporales
  `yyyy-MM-dd'T'HH:mm:ssXXX`), salida única `bronze.orders` en la capa `bronze` con clave
  primaria `order_id`, comparador `except_all`, zona horaria UTC, sin parámetros, una tarea
  `ingest_orders` con punto de entrada `src/main.py` y relanzamiento `incremental_merge`.
- Esquema de salida de seis columnas no nulas: `order_id` STRING, `customer_id` STRING,
  `order_date` DATE, `order_status` STRING, `net_amount_usd` DECIMAL(12,2) y `updated_at`
  TIMESTAMP.
- TR-01: quitar los espacios laterales de `order_id` y `customer_id` y pasarlos a mayúsculas.
- TR-02: `order_status` ausente o vacío se guarda como `UNKNOWN`.
- TR-03: `updated_at` se lee con su zona (`Z` o desfase) y se guarda en UTC.
- TR-04: una fila por `order_id`, la de `updated_at` más reciente y, en empate, la de
  `net_amount_usd` mayor.
- TR-05: carga incremental; cada archivo se incorpora una sola vez, un archivo nuevo actualiza por
  `order_id` las filas existentes y añade las nuevas, y repetir sin archivos nuevos no cambia la
  tabla.
- Rechazos QR-01 a QR-04: clave nula o vacía, importe no convertible a DECIMAL(12,2), fecha
  inválida y fecha y hora sin zona o inválida.
- Catálogo de escenarios sintéticos en `pipelines/sales/orders/data-scenarios.toml` que cubre
  nominal, edge, duplicates, nulls, rejection y temporal_utc, con un segundo lote de aceptación.
- Nueva capacidad OpenSpec `orders` con los requisitos normativos de la unidad.

## Impact

- Capacidad afectada: `orders` (nueva).
- Código afectado en la PR 2: `pipelines/sales/orders/src/**`, `pipelines/sales/orders/tests/**`
  y `pipelines/sales/orders/scenario-map.toml`, más el recurso de Job que genere la fábrica.
- Datos: lee únicamente archivos de `landing.orders_files` y escribe únicamente `bronze.orders`;
  no crea tablas de cuarentena ni de métricas.
- Verificación: pytest, DEV y CERTI comparan la salida con el oráculo por EXCEPT ALL en ambos
  sentidos y deben obtener 0 filas sobrantes y 0 faltantes; el segundo lote y la repetición sin
  archivos nuevos no alteran el resultado esperado.
- Sin cambios en otras unidades, esquemas, workflows ni dependencias.
