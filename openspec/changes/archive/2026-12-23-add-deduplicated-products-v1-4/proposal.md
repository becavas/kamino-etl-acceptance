# Propuesta: add-deduplicated-products-v1-4

## Why

El catálogo de productos llega a `bronze.raw_products` con registros duplicados, espacios sobrantes,
códigos en minúsculas y filas inválidas. Los consumidores de la capa silver necesitan una tabla con
una sola fila por `product_id`, limpia, validada y elegida de forma determinista según la marca
temporal UTC de última actualización, para que los resultados sean reproducibles en pytest, DEV y CERTI.

## What Changes

- Alta de la unidad ETL granular `deduplicated_products` del dominio `product_catalog`, que lee
  `bronze.raw_products` y publica exclusivamente `silver.deduplicated_products`.
- Contrato `package.toml` con la fuente lógica, la salida ratificada (capa `silver`, clave primaria
  `product_id`, comparador `except_all`) y sus cinco columnas no nulas: `product_id` (STRING),
  `name` (STRING), `category` (STRING), `price_usd` (DECIMAL(10,2)) y `updated_at` (TIMESTAMP).
- Reglas de limpieza (TR-01): trim y colapso de espacios internos consecutivos en `product_id`,
  `name` y `category`, y `product_id` en mayúsculas.
- Reglas de rechazo: `product_id` nulo o vacío tras trim (QR-01) y `price_usd` nulo o menor o igual
  que 0 (QR-02).
- Deduplicación por `product_id` conservando el `updated_at` UTC más reciente (TR-02), con desempate
  por mayor `price_usd` y, si persiste, por menor `name` en orden lexicográfico (TR-03).
- Orden de proceso tomado del objetivo ratificado: limpiar, validar y deduplicar.
- Catálogo `data-scenarios.toml` con escenarios sintéticos aislados de las seis categorías
  obligatorias y comparación EXCEPT ALL bidireccional.
- Nueva capacidad OpenSpec `deduplicated-products`.

## Impact

- Capacidad afectada: `deduplicated-products` (nueva).
- Tablas: lectura de `bronze.raw_products`; escritura únicamente en `silver.deduplicated_products`.
  No se declaran tablas de cuarentena ni de métricas: las filas rechazadas solo se excluyen.
- Código: la PR 2 añadirá `src/`, `tests/` y `scenario-map.toml` de la unidad; esta PR 1 solo
  contiene el expediente OpenSpec y los contratos.
- Sin parámetros de ejecución adicionales; zona horaria UTC.
- Fuera de alcance: el requerimiento no define tratamiento para `name` o `category` nulos o vacíos,
  ni para empates que persistan tras comparar `name`; ningún escenario depende de esos casos.
