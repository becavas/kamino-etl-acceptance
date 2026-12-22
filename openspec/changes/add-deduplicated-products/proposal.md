# Alta de la unidad `deduplicated_products` en `product_catalog`

## Why

El catálogo sintético de productos llega a `bronze.raw_products` con espacios sobrantes,
códigos en minúsculas, registros duplicados por producto y filas inválidas. Se necesita una
tabla `silver.deduplicated_products` limpia, validada y con una única fila por `product_id`,
obtenida de forma determinista en UTC, para que los consumidores de la capa silver dispongan de
una versión vigente y fiable de cada producto.

## What Changes

- Se añade la capacidad `deduplicated-products` con los requisitos normativos de limpieza
  (TR-01), validación y rechazo (QR-01 y QR-02), deduplicación por la marca temporal UTC más
  reciente (TR-02) y desempate determinista (TR-03).
- Se declara la unidad ETL granular `product_catalog/deduplicated_products` mediante
  `package.toml`: una única fuente lógica, `bronze.raw_products`, y una única salida,
  `silver.deduplicated_products` (capa `silver`, clave primaria `product_id`, comparador
  `except_all`) con las cinco columnas ratificadas, todas no anulables.
- Se definen escenarios de datos sintéticos aislados en `data-scenarios.toml` que cubren las seis
  categorías obligatorias: `nominal`, `edge`, `duplicates`, `nulls`, `rejection` y `temporal_utc`.
- Se fija el orden de procesamiento que enuncia el objetivo ratificado: limpiar, validar y
  deduplicar. Las reglas de rechazo se aplican fila a fila antes de deduplicar.
- Esta PR 1 no incluye código, pruebas ni recursos de Job; se incorporan en la PR 2.

## Impact

- Capacidad afectada: `deduplicated-products` (nueva).
- Artefactos de la unidad: `pipelines/product_catalog/deduplicated_products/package.toml` y
  `pipelines/product_catalog/deduplicated_products/data-scenarios.toml`.
- Datos: lectura de `bronze.raw_products` y escritura exclusiva de
  `silver.deduplicated_products`; no se crean otras tablas ni archivos.
- Verificación: comparación bidireccional EXCEPT ALL contra el oráculo en pytest, DEV y CERTI,
  con 0 filas sobrantes y 0 faltantes. El lote de 9 filas de DEV y CERTI y su oráculo (P-001,
  P-002, P-003 y P-005) son precondiciones externas a este expediente.
- Alcance no cubierto por el requerimiento ratificado: no se define el tratamiento de valores
  nulos en `name`, `category` o `updated_at` de la fuente; los escenarios no los ejercitan y esta
  propuesta no introduce reglas adicionales para ellos.
