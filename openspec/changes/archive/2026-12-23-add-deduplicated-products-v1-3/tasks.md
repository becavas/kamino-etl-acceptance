change: add-deduplicated-products-v1-3
unit: deduplicated_products

## Contexto

Alta de la unidad ETL granular `deduplicated_products` del dominio `product_catalog`. La unidad
lee la tabla lógica `bronze.raw_products` y publica únicamente `silver.deduplicated_products`
con clave única `product_id` y las columnas `product_id STRING`, `name STRING`,
`category STRING`, `price_usd DECIMAL(10,2)` y `updated_at TIMESTAMP`, todas no nulas.
Orden lógico: limpieza de textos (TR-01), rechazo de filas inválidas (QR-01 y QR-02),
deduplicación por `updated_at` UTC más reciente (TR-02) y desempate por mayor `price_usd` y
menor `name` limpio (TR-03). Las filas rechazadas se descartan porque no hay salida de
cuarentena declarada. Zona horaria UTC, sin parámetros de ejecución y solo datos sintéticos.
Los contratos aprobados son `package.toml` y `data-scenarios.toml` de la unidad; el comparador
es `except_all` en ambos sentidos.

## Rutas permitidas

- `pipelines/product_catalog/deduplicated_products/src/**`
- `pipelines/product_catalog/deduplicated_products/tests/**`
- `pipelines/product_catalog/deduplicated_products/scenario-map.toml`

## Rutas prohibidas

- `pipelines/product_catalog/deduplicated_products/package.toml`
- `pipelines/product_catalog/deduplicated_products/data-scenarios.toml`
- `openspec/changes/add-deduplicated-products-v1-3/**`
- `openspec/specs/**`
- `.github/**`
- `scripts/**`
- `schemas/**`
- `tools/**`
- `pyproject.toml`
- `uv.lock`
- `databricks.yml`
- Cualquier ruta de otra unidad ETL bajo pipelines

## Pruebas requeridas

- [x] T01: Escenario nominal-reference-batch: el lote de 9 filas publica exactamente P-001, P-002, P-003 y P-005 con EXCEPT ALL vacío en ambos sentidos.
- [x] T02: Escenario edge-whitespace-and-case-normalization: trim, colapso de espacios internos y mayúsculas en product_id, name y category (TR-01).
- [x] T03: Escenario edge-minimum-positive-price: price_usd 0.01 y 99999999.99 se publican sin redondeo como DECIMAL(10,2).
- [x] T04: Escenario edge-empty-input: una entrada vacía produce una salida vacía sin error.
- [x] T05: Escenario duplicates-latest-updated-at-wins: se conserva la versión de updated_at más reciente tras normalizar product_id (TR-02).
- [x] T06: Escenario duplicates-tie-higher-price-wins: el empate en updated_at se resuelve por mayor price_usd (TR-03).
- [x] T07: Escenario duplicates-tie-lowest-name-wins: el empate en updated_at y price_usd se resuelve por menor name limpio (TR-03).
- [x] T08: Escenario duplicates-identical-rows: dos filas idénticas publican una sola fila.
- [x] T09: Escenario nulls-product-id: product_id nulo se rechaza (QR-01).
- [x] T10: Escenario nulls-price-usd: price_usd nulo se rechaza (QR-02).
- [x] T11: Escenario rejection-blank-product-id: product_id vacío o solo espacios se rechaza (QR-01).
- [x] T12: Escenario rejection-non-positive-price: price_usd 0.00 o negativo se rechaza (QR-02).
- [x] T13: Escenario rejection-excluded-before-dedup: una versión posterior inválida no desplaza a la válida anterior.
- [x] T14: Escenario temporal-utc-year-boundary: el cambio de año en UTC decide la versión publicada.
- [x] T15: Escenario temporal-utc-one-second-and-leap-day: un segundo de diferencia decide y el 29 de febrero se publica intacto en UTC.
- [x] T16: Contrato de salida: columnas, tipos, no nulidad y unicidad de product_id coinciden con package.toml.
- [x] T17: Aislamiento: la ejecución solo crea o actualiza silver.deduplicated_products en el almacén local.

## Implementación

- [x] I01: Crear el paquete de la unidad en src con un punto de entrada para spark_python_task que reciba el argumento catalog y resuelva los nombres lógicos de dos niveles.
- [x] I02: Leer bronze.raw_products con las columnas product_id, name, category, price_usd y updated_at y fijar la zona horaria de la sesión Spark en UTC.
- [x] I03: Aplicar TR-01 con trim, colapso de espacios internos a uno solo y mayúsculas en product_id.
- [x] I04: Aplicar QR-01 y QR-02 sobre los valores limpios y descartar las filas rechazadas antes de deduplicar.
- [x] I05: Deduplicar por product_id con una ventana ordenada por updated_at descendente, price_usd descendente y name ascendente, conservando solo la primera fila (TR-02 y TR-03).
- [x] I06: Convertir price_usd a DECIMAL(10,2) y updated_at a TIMESTAMP UTC y proyectar exactamente las cinco columnas declaradas.
- [x] I07: Escribir silver.deduplicated_products en Delta con sobrescritura completa e idempotente, sin crear otras tablas.
- [x] I08: Mantener la transformación como función pura sobre DataFrames para que las pruebas la ejerzan con los escenarios de data-scenarios.toml.

## Criterios de verificación

- Las pruebas T01 a T17 pasan en pytest con Spark y Delta 4.0.0 y el almacén local vacío.
- EXCEPT ALL en ambos sentidos devuelve 0 filas sobrantes y 0 faltantes para cada escenario.
- El lote sintético de 9 filas produce exactamente P-001, P-002, P-003 y P-005 en DEV y CERTI.
- Ninguna fila con product_id nulo o vacío ni con price_usd nulo o no positivo aparece en la salida.
- Los empates de updated_at se resuelven siempre igual, con independencia del orden de entrada.
- Ruff pasa sin errores y el diff de la PR 2 solo contiene rutas permitidas.
