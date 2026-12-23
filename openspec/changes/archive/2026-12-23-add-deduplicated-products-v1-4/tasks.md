change: add-deduplicated-products-v1-4
unit: deduplicated_products

## Contexto
Unidad ETL granular `deduplicated_products` del dominio `product_catalog`. Lee la tabla lógica
`bronze.raw_products` y publica exclusivamente `silver.deduplicated_products` con clave única
`product_id` y las columnas no nulas `product_id` (STRING), `name` (STRING), `category` (STRING),
`price_usd` (DECIMAL(10,2)) y `updated_at` (TIMESTAMP UTC). El proceso sigue el orden ratificado
limpiar, validar y deduplicar: TR-01 (trim, colapso de espacios internos y `product_id` en
mayúsculas), QR-01 y QR-02 (rechazo de `product_id` nulo o vacío y de `price_usd` nulo o no
positivo), TR-02 (conservar el `updated_at` UTC más reciente) y TR-03 (desempate por mayor
`price_usd` y después por menor `name`). Los contratos aprobados son `package.toml` y
`data-scenarios.toml`; la comparación con el oráculo es EXCEPT ALL bidireccional.

## Rutas permitidas
- `pipelines/product_catalog/deduplicated_products/src/**`
- `pipelines/product_catalog/deduplicated_products/tests/**`
- `pipelines/product_catalog/deduplicated_products/scenario-map.toml`

## Rutas prohibidas
- `pipelines/product_catalog/deduplicated_products/package.toml`
- `pipelines/product_catalog/deduplicated_products/data-scenarios.toml`
- `openspec/specs/**`
- `openspec/changes/add-deduplicated-products-v1-4/**`
- `.github/**`
- `scripts/**`
- `schemas/**`
- `tools/**`
- `pyproject.toml`
- `uv.lock`
- `databricks.yml`
- `openspec/config.yaml`
- Cualquier otra unidad bajo `pipelines/**`

## Pruebas requeridas
- [x] T1: Escenario `nominal-clean-distinct-products`: filas válidas distintas se publican sin cambios.
- [x] T2: Escenario `nominal-acceptance-batch-nine-rows`: el lote de 9 filas produce exactamente P-001, P-002, P-003 y P-005.
- [x] T3: Escenario `edge-whitespace-and-case-normalization`: trim, colapso de espacios y `product_id` en mayúsculas.
- [x] T4: Escenario `edge-price-boundaries`: se publican los precios 0.01 y 99999999.99.
- [x] T5: Escenario `edge-all-rows-rejected`: un lote sin filas válidas deja la salida vacía.
- [x] T6: Escenario `duplicates-latest-updated-at-wins`: se conserva la versión de `updated_at` más reciente.
- [x] T7: Escenario `duplicates-normalized-key-collision`: claves equivalentes tras la limpieza se deduplican juntas.
- [x] T8: Escenario `duplicates-tie-higher-price-wins`: el empate de `updated_at` se resuelve por mayor precio numérico.
- [x] T9: Escenario `duplicates-tie-lowest-name-wins`: el empate de fecha y precio se resuelve por menor `name`.
- [x] T10: Escenario `duplicates-identical-rows`: filas idénticas se publican una sola vez.
- [x] T11: Escenario `nulls-missing-product-id`: una fila con `product_id` nulo se rechaza.
- [x] T12: Escenario `nulls-missing-price`: una fila con `price_usd` nulo se rechaza.
- [x] T13: Escenario `rejection-blank-product-id`: un `product_id` vacío tras trim se rechaza.
- [x] T14: Escenario `rejection-non-positive-price`: los precios 0.00 y negativos se rechazan.
- [x] T15: Escenario `rejection-before-deduplication`: si la versión más reciente se rechaza, se publica la anterior válida.
- [x] T16: Escenario `temporal-utc-day-and-year-boundary`: el orden UTC cruza el cambio de día y de año.
- [x] T17: Escenario `temporal-utc-exact-tie-resolved`: un empate exacto del instante UTC se resuelve por precio.
- [x] T18: Cada prueba compara salida y esperado con EXCEPT ALL en ambos sentidos y exige 0 filas sobrantes y 0 faltantes.
- [x] T19: La salida tiene exactamente las cinco columnas declaradas, con sus tipos, sin nulos y con `product_id` único.

## Implementación
- [x] I1: Leer la tabla lógica `bronze.raw_products` resolviendo el catálogo recibido por parámetro de ejecución.
- [x] I2: Aplicar TR-01: trim y colapso de espacios internos consecutivos en `product_id`, `name` y `category`, y `product_id` en mayúsculas.
- [x] I3: Aplicar QR-01 y QR-02 tras la limpieza: excluir filas con `product_id` nulo o vacío y con `price_usd` nulo o menor o igual que 0.
- [x] I4: Aplicar TR-02 y TR-03 sobre las filas válidas: una fila por `product_id` ordenando por `updated_at` UTC descendente, `price_usd` descendente y `name` ascendente.
- [x] I5: Tipar la salida como STRING, DECIMAL(10,2) y TIMESTAMP en UTC y escribir solo `silver.deduplicated_products` con las columnas declaradas.
- [x] I6: No crear tablas, vistas ni archivos que no estén declarados en `package.toml`.

## Criterios de verificación
- Todas las pruebas de `tests/` asociadas a los escenarios de `data-scenarios.toml` pasan en verde.
- `scenario-map.toml` cubre cada identificador de escenario y apunta a `silver.deduplicated_products`.
- La comparación EXCEPT ALL bidireccional en pytest, DEV y CERTI devuelve 0 filas sobrantes y 0 faltantes.
- El lote sintético de 9 filas produce exactamente las 4 filas del oráculo: P-001, P-002, P-003 y P-005.
- Las filas con `product_id` nulo o vacío o con `price_usd` menor o igual que 0 no aparecen en la salida.
- Los empates exactos de `updated_at` en UTC se resuelven por mayor `price_usd` y luego por menor `name`.
- El diff de la PR 2 solo modifica rutas permitidas y no altera los contratos aprobados.
