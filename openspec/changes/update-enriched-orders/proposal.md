# Propuesta: update-enriched-orders

## Why

`silver.enriched_orders` indica hoy si el cliente de cada pedido existe en `bronze.customers`
(`is_known_customer`), pero no si ese cliente tiene algún registro activo. El requerimiento
ratificado «Pedidos enriquecidos con indicador de cliente activo» pide añadir esa marca sin alterar
la semántica de las siete columnas entregadas en v1, y precisar que cada corrida sustituye por
completo la salida anterior con el resultado del conjunto actual de entradas, de forma verificable
frente al oráculo mediante EXCEPT ALL bidireccional.

## What Changes

- Nueva columna de salida `is_active_customer` BOOLEAN no nula al final del esquema de
  `silver.enriched_orders` en `pipelines/sales/enriched_orders/package.toml`; el esquema pasa a
  ocho columnas no nulas con clave `order_id` y comparador `except_all`.
- TR-07: `is_active_customer` es verdadero si existe al menos un registro de `bronze.customers` que
  coincide con el pedido tras TR-02 y cuyo `is_active` es verdadero; es falso para clientes
  ausentes o con solo registros falsos o nulos. Los registros repetidos o con estados
  contradictorios producen un único resultado por pedido.
- TR-06: cada corrida reemplaza por completo la salida anterior con el resultado de las entradas
  actuales: un pedido retirado desaparece, uno modificado aparece una vez con sus valores actuales y
  uno nuevo aparece una vez.
- Se conservan sin cambios TR-01 a TR-05 y QR-01, los orígenes `orders` (`bronze.orders`) y
  `customers` (`bronze.customers`), la salida única, el modo `idempotent_overwrite`, las tareas
  `transform_enriched_orders` (`src/main.py`) y `check_enriched_orders_quality`
  (`src/check_quality.py`) con su dependencia, el recurso del bundle y los bloques `factory:names`.
  QR-01 abarca ahora las ocho columnas.
- `data-scenarios.toml`: los catorce escenarios entregados conservan todas sus filas y valores v1 y
  amplían cada fila esperada con `is_active_customer`; se añaden seis escenarios sintéticos para
  TR-07 (nominal, edge, duplicates, nulls, rejection y temporal_utc).
- Delta de la capacidad `enriched-orders`: se modifica «Contrato de orígenes y salida» y se añaden
  «Marca de cliente activo» y «Reemplazo completo con entradas modificadas».

## Impact

- Capacidad afectada: `enriched-orders` (existente).
- Código afectado en la PR 2: `pipelines/sales/enriched_orders/src/**`,
  `pipelines/sales/enriched_orders/tests/**` y `pipelines/sales/enriched_orders/scenario-map.toml`.
  El recurso `resources/enriched-orders.job.yml` no cambia porque las tareas se conservan.
- Datos: sigue leyendo únicamente `bronze.orders` y `bronze.customers` y escribiendo únicamente
  `silver.enriched_orders`; el cambio de esquema se publica con el bloque generado
  `publish_output` (LG-01), que migra con DDL explícito.
- Consumidores de `silver.enriched_orders` reciben una columna adicional; las siete existentes
  mantienen nombre, tipo, nulabilidad y semántica.
- Verificación: pytest, DEV y CERTI comparan la salida con el oráculo por EXCEPT ALL en ambos
  sentidos (0 sobrantes y 0 faltantes); una segunda corrida con entradas modificadas se compara
  contra el oráculo de esa segunda corrida.
- Sin cambios en otras unidades, esquemas, workflows ni dependencias.
