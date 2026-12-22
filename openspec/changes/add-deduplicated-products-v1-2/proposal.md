# Propuesta: add-deduplicated-products-v1-2

## Why
Los registros sintéticos de productos llegan a bronze.raw_products con espacios sobrantes, variantes de mayúsculas en product_id, versiones duplicadas y filas inválidas. Se necesita publicar en silver.deduplicated_products un catálogo limpio, validado y con una única fila por product_id, con un orden temporal UTC y un desempate deterministas que permitan verificar el resultado con EXCEPT ALL en pytest, DEV y CERTI.

## What Changes
- Alta de la unidad ETL granular `deduplicated_products` en el dominio `product_catalog`, con una fuente (`bronze.raw_products`) y una única salida (`silver.deduplicated_products`, capa silver, clave primaria `product_id`, comparador `except_all`).
- Nueva capacidad `deduplicated-products` con requisitos normativos para:
  - TR-01: trim y colapso de espacios internos en product_id, name y category; product_id en mayúsculas.
  - QR-01: exclusión de filas con product_id nulo o vacío tras trim.
  - QR-02: exclusión de filas con price_usd nulo o menor o igual que 0.
  - TR-02: deduplicación por product_id conservando el updated_at UTC más reciente.
  - TR-03: desempate por mayor price_usd y, después, por menor name lexicográfico.
  - Orden de proceso limpiar, validar y deduplicar, tomado del objetivo ratificado.
  - Esquema de salida ratificado de cinco columnas no nulas.
- Contrato `pipelines/product_catalog/deduplicated_products/package.toml` con zona horaria UTC, sin parámetros y con el esquema de salida ratificado.
- Diez escenarios sintéticos aislados en `pipelines/product_catalog/deduplicated_products/data-scenarios.toml` que cubren las categorías nominal, edge, duplicates, nulls, rejection y temporal_utc.
- Tareas de PR 2 en `tasks.md` para las pruebas y la implementación.

## Impact
- Capacidades afectadas: `deduplicated-products` (nueva).
- Tablas: lectura de `bronze.raw_products`; escritura exclusiva de `silver.deduplicated_products`. No se crean tablas de cuarentena ni de métricas: las filas rechazadas solo se excluyen de la salida.
- Código: en PR 2 se añadirán `src/**`, `tests/**` y `scenario-map.toml` de la unidad; esta PR no contiene código.
- Verificación: comparación bidireccional EXCEPT ALL con 0 filas sobrantes y 0 faltantes. El lote de 9 filas y su oráculo de DEV y CERTI son precondiciones externas; el escenario `nominal-nine-row-batch` es un análogo sintético que publica P-001, P-002, P-003 y P-005.

### Límites del requerimiento
- El requerimiento no define reglas de rechazo para name, category o updated_at nulos, aunque la salida los declara no nulos. No se inventan reglas: los escenarios no ejercitan esos casos y cualquier comportamiento para ellos requiere un requerimiento ratificado posterior.
- El desempate por name usa el valor ya limpio, consecuencia del orden limpiar, validar y deduplicar; los escenarios emplean nombres ASCII con las mismas mayúsculas para no depender de la intercalación.
