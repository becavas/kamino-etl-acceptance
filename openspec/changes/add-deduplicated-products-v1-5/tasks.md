change: add-deduplicated-products-v1-5
unit: deduplicated_products

## Contexto

Unidad granular `deduplicated_products` del dominio `product_catalog`. Lee la tabla lógica
`bronze.raw_products` y publica únicamente `silver.deduplicated_products` con clave `product_id`,
cinco columnas no nulas y comparador `except_all`, todo en UTC y sin parámetros. Aplica TR-01
(trim, colapso de espacios y `product_id` en mayúsculas), QR-01 y QR-02 (rechazo de `product_id`
nulo o vacío y de `price_usd` nulo o menor o igual que 0), TR-02 (versión con `updated_at` UTC más
reciente) y TR-03 (desempate por mayor `price_usd` y luego menor `name`). Los contratos aprobados
en la PR 1 son `package.toml`, `data-scenarios.toml` y la capacidad OpenSpec `deduplicated-products`;
la PR 2 no puede modificarlos.

## Rutas permitidas

- `pipelines/product_catalog/deduplicated_products/src/**`
- `pipelines/product_catalog/deduplicated_products/tests/**`
- `pipelines/product_catalog/deduplicated_products/scenario-map.toml`
- `resources/deduplicated-products.job.yml`

## Rutas prohibidas

- `pipelines/product_catalog/deduplicated_products/package.toml`
- `pipelines/product_catalog/deduplicated_products/data-scenarios.toml`
- `openspec/specs/**`
- `.github/**`
- `schemas/**`
- `scripts/**`
- `tools/**`
- `pyproject.toml`
- `uv.lock`
- `databricks.yml`
- `pipelines/**` de otras unidades o dominios

## Pruebas requeridas

- [ ] T01: Escenario nominal-ratified-batch-9-rows: el lote de 9 filas produce exactamente P-001, P-002, P-003 y P-005 con EXCEPT ALL bidireccional en 0 filas.
- [ ] T02: Escenario nominal-clean-distinct-products: dos productos limpios y distintos se publican sin cambios.
- [ ] T03: Escenario edge-text-normalization: trim, colapso de espacios en product_id, name y category y product_id en mayúsculas.
- [ ] T04: Escenario edge-product-id-internal-spaces: los espacios internos consecutivos de product_id se colapsan a uno.
- [ ] T05: Escenario edge-price-bounds: se conservan 0.01 y 99999999.99 como DECIMAL(10,2).
- [ ] T06: Escenario duplicates-latest-version-wins: se conserva la versión con updated_at UTC más reciente.
- [ ] T07: Escenario duplicates-exact-copies: dos filas idénticas producen una sola fila.
- [ ] T08: Escenario duplicates-tie-higher-price: el empate de updated_at se resuelve por mayor price_usd numérico.
- [ ] T09: Escenario duplicates-tie-lowest-name: el empate de updated_at y price_usd se resuelve por menor name.
- [ ] T10: Escenario nulls-product-id-and-price: se rechazan product_id nulo y price_usd nulo.
- [ ] T11: Escenario rejection-empty-id-and-non-positive-price: se rechazan product_id vacío y price_usd igual a 0 o negativo.
- [ ] T12: Escenario rejection-all-invalid: si todas las filas son inválidas, la salida queda vacía.
- [ ] T13: Escenario temporal-utc-year-boundary: la versión de 2027-01-01T00:00:00Z prevalece sobre la de 2026-12-31T23:59:59Z.
- [ ] T14: Escenario temporal-utc-one-second-difference: un segundo UTC de diferencia decide la versión.
- [ ] T15: Contrato de salida: el esquema publicado coincide con las cinco columnas, tipos y nulabilidad de package.toml y product_id es único.

## Implementación

- [ ] I01: Leer la tabla lógica bronze.raw_products resolviendo el catálogo recibido mediante el argumento --catalog.
- [ ] I02: Aplicar TR-01 sobre product_id, name y category y convertir product_id a mayúsculas.
- [ ] I03: Aplicar QR-01 y QR-02 excluyendo filas con product_id nulo o vacío tras trim y price_usd nulo o menor o igual que 0.
- [ ] I04: Deduplicar por product_id con una ventana ordenada por updated_at UTC descendente, price_usd descendente y name ascendente, conservando la primera fila.
- [ ] I05: Proyectar las cinco columnas con los tipos STRING, DECIMAL(10,2) y TIMESTAMP declarados y escribir únicamente silver.deduplicated_products en formato Delta.
- [ ] I06: Fijar la zona horaria de la sesión Spark en UTC y no crear tablas ni archivos no declarados en package.toml.

## Criterios de verificación

- Las pruebas T01 a T15 fallan por aserción conductual antes de implementar y pasan después.
- Cada escenario de data-scenarios.toml figura al menos una vez en scenario-map.toml.
- La comparación EXCEPT ALL bidireccional devuelve 0 filas sobrantes y 0 faltantes en pytest, DEV y CERTI.
- La salida no contiene filas con product_id nulo o vacío ni con price_usd menor o igual que 0.
- silver.deduplicated_products tiene exactamente una fila por product_id.
- El diff de la PR 2 se limita a las rutas permitidas y no altera los contratos aprobados.
