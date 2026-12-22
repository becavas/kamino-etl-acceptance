change: add-deduplicated-products
unit: deduplicated_products

## Contexto

Alta de la unidad ETL granular `deduplicated_products` del dominio `product_catalog`. La unidad
lee la tabla lógica `bronze.raw_products` y publica `silver.deduplicated_products` con una fila
por `product_id`. El orden de procesamiento es limpiar (TR-01), validar con rechazo fila a fila
(QR-01 y QR-02) y deduplicar por el `updated_at` UTC más reciente (TR-02) con desempate por
mayor `price_usd` y, después, menor `name` limpio en orden lexicográfico (TR-03). Los contratos
aprobados en la PR 1 son `package.toml` y `data-scenarios.toml`; la PR 2 aporta pruebas,
trazabilidad e implementación sin modificarlos. El lote de 9 filas de DEV y CERTI y su oráculo
son precondiciones externas.

## Rutas permitidas

- `pipelines/product_catalog/deduplicated_products/tests/**`
- `pipelines/product_catalog/deduplicated_products/scenario-map.toml`
- `pipelines/product_catalog/deduplicated_products/src/**`
- `resources/deduplicated-products.job.yml`

## Rutas prohibidas

- `pipelines/product_catalog/deduplicated_products/package.toml`
- `pipelines/product_catalog/deduplicated_products/data-scenarios.toml`
- `openspec/changes/add-deduplicated-products/**`
- `openspec/specs/**`
- `.github/**`
- `scripts/**`
- `schemas/**`
- `tools/**`
- `pyproject.toml`
- `uv.lock`
- `databricks.yml`
- Cualquier otra unidad bajo `pipelines/**`

## Pruebas requeridas

- [ ] PT01: Escenario nominal-distinct-valid-products: tres productos válidos y distintos se publican sin cambios.
- [ ] PT02: Escenario edge-whitespace-and-case-normalization: trim, colapso de espacios y product_id en mayúsculas (TR-01) y aceptación del precio mínimo positivo.
- [ ] PT03: Escenario edge-empty-source: una fuente sin filas produce una salida sin filas.
- [ ] PT04: Escenario duplicates-latest-updated-at-wins: se conserva la versión con updated_at más reciente (TR-02).
- [ ] PT05: Escenario duplicates-after-normalization: códigos equivalentes tras TR-01 se deduplican como un único producto.
- [ ] PT06: Escenario duplicates-tie-broken-by-higher-price: empate de updated_at resuelto por mayor price_usd (TR-03).
- [ ] PT07: Escenario duplicates-tie-broken-by-lowest-name: empate de updated_at y price_usd resuelto por menor name limpio (TR-03).
- [ ] PT08: Escenario nulls-missing-product-id: la fila sin product_id se excluye (QR-01).
- [ ] PT09: Escenario nulls-missing-price: la fila sin price_usd se excluye (QR-02).
- [ ] PT10: Escenario rejection-blank-product-id: product_id vacío tras trim se rechaza (QR-01).
- [ ] PT11: Escenario rejection-non-positive-price: price_usd igual a 0 o negativo se rechaza (QR-02).
- [ ] PT12: Escenario rejection-before-deduplication: si la versión más reciente es inválida se conserva la anterior válida.
- [ ] PT13: Escenario temporal-utc-day-boundary: la comparación de updated_at en UTC respeta el cambio de día y de año.
- [ ] PT14: Escenario temporal-utc-one-second-difference: un segundo de diferencia en UTC prevalece sobre el desempate.
- [ ] PT15: Contrato de salida: la tabla resultante tiene exactamente las cinco columnas, tipos y nulabilidad de package.toml y product_id es único.
- [ ] PT16: Cada escenario compara la salida con su expected mediante EXCEPT ALL en ambos sentidos con 0 filas sobrantes y 0 faltantes.

## Implementación

- [ ] I01: Mapear en scenario-map.toml cada escenario de data-scenarios.toml a su prueba pytest con expected_red verdadero.
- [ ] I02: Implementar la lectura de bronze.raw_products resolviendo el catálogo recibido con el argumento catalog y nombres lógicos de dos niveles.
- [ ] I03: Implementar TR-01: trim y colapso de espacios internos en product_id, name y category, y product_id en mayúsculas.
- [ ] I04: Implementar QR-01 y QR-02 como filtros fila a fila previos a la deduplicación.
- [ ] I05: Implementar TR-02 y TR-03 con una ventana por product_id ordenada por updated_at UTC descendente, price_usd descendente y name ascendente, conservando la primera fila.
- [ ] I06: Convertir price_usd a DECIMAL(10,2) y updated_at a TIMESTAMP en UTC con la sesión fijada en UTC.
- [ ] I07: Escribir exclusivamente silver.deduplicated_products en Delta con el esquema declarado y sin crear otras tablas ni archivos.

## Criterios de verificación

- Todas las pruebas requeridas pasan en pytest y cada escenario declarado figura en scenario-map.toml.
- La comparación EXCEPT ALL bidireccional devuelve 0 filas sobrantes y 0 faltantes en pytest, DEV y CERTI.
- El lote sintético externo de 9 filas produce exactamente las 4 filas del oráculo: P-001, P-002, P-003 y P-005.
- Ninguna fila con product_id nulo o vacío tras trim, ni con price_usd nulo o menor o igual que 0, llega a la salida.
- Los empates exactos de updated_at en UTC se resuelven por mayor price_usd y después por menor name.
- package.toml y data-scenarios.toml permanecen idénticos a los aprobados en la PR 1.
- Solo se crea la tabla silver.deduplicated_products declarada en package.toml.
