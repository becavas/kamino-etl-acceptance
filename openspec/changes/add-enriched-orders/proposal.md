# Propuesta: add-enriched-orders

## Why

El dominio `sales` publica los pedidos en `bronze.orders` y los clientes en `bronze.customers`, pero
no dispone de una vista que indique para cada pedido si su cliente es conocido. Hace falta publicar
`silver.enriched_orders` con una fila por pedido y la marca `is_known_customer`, y comprobar la
calidad de esa salida en un paso propio que haga fallar la corrida si se incumple, de forma que el
resultado sea determinista y verificable frente a un oráculo mediante EXCEPT ALL bidireccional.

## What Changes

- Alta de la unidad granular `enriched_orders` del dominio `sales` con contrato `0.2` en
  `pipelines/sales/enriched_orders/package.toml`: orígenes `table` `orders` (`bronze.orders`,
  clave `order_id`) y `customers` (`bronze.customers`, clave `customer_id`), salida única
  `silver.enriched_orders` en la capa `silver` con clave primaria `order_id`, comparador
  `except_all`, zona horaria UTC, sin parámetros y relanzamiento `idempotent_overwrite`.
- Esquema de salida de siete columnas no nulas: `order_id` STRING, `customer_id` STRING,
  `order_date` DATE, `order_status` STRING, `net_amount_usd` DECIMAL(12,2), `is_known_customer`
  BOOLEAN y `updated_at` TIMESTAMP.
- Dos tareas (TR-04): `transform_enriched_orders` (`src/main.py`) escribe
  `silver.enriched_orders`; `check_enriched_orders_quality` (`src/check_quality.py`) depende de la
  anterior, lee su salida y no escribe nada.
- TR-01: cada pedido de `bronze.orders` se copia tal como llega, una fila por `order_id`, con sus
  seis columnas sin cambios.
- TR-02: antes del cruce, el `customer_id` de `bronze.customers` se recorta y se pasa a mayúsculas;
  los clientes cuyo `customer_id` queda nulo o vacío se descartan.
- TR-03: `is_known_customer` es verdadero si el `customer_id` del pedido coincide con algún cliente
  tras TR-02, esté activo o no, y falso en otro caso; un cliente repetido no duplica el pedido.
- TR-05: cada corrida reescribe `silver.enriched_orders` entera a partir de los orígenes; repetirla
  con los mismos datos produce la misma tabla.
- QR-01: la tarea de control hace fallar la corrida si encuentra en `silver.enriched_orders` un
  `order_id` repetido o un valor nulo en cualquier columna.
- Catálogo de escenarios sintéticos en `pipelines/sales/enriched_orders/data-scenarios.toml` que
  cubre nominal, edge, duplicates, nulls, rejection y temporal_utc en un único lote de aceptación.
- Nueva capacidad OpenSpec `enriched-orders` con los requisitos normativos de la unidad.

## Impact

- Capacidad afectada: `enriched-orders` (nueva).
- Código afectado en la PR 2: `pipelines/sales/enriched_orders/src/**`,
  `pipelines/sales/enriched_orders/tests/**` y `pipelines/sales/enriched_orders/scenario-map.toml`,
  más el recurso de Job `resources/enriched-orders.job.yml` que genere la fábrica.
- Datos: lee únicamente `bronze.orders` y `bronze.customers` y escribe únicamente
  `silver.enriched_orders`; no crea tablas de cuarentena ni de métricas.
- Verificación: pytest, DEV y CERTI comparan la salida con el oráculo por EXCEPT ALL en ambos
  sentidos y deben obtener 0 filas sobrantes y 0 faltantes; en CERTI el mismo commit despliega y la
  tabla cumple el contrato de columnas, tipos y clave.
- Sin cambios en otras unidades, esquemas, workflows ni dependencias.
