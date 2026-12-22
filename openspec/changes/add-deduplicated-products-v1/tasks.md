change: add-deduplicated-products-v1
unit: deduplicated_products

## Contexto
Unidad granular deduplicated_products del dominio product_catalog. Lee bronze.raw_products y publica únicamente silver.deduplicated_products con clave primaria product_id y columnas product_id STRING, name STRING, category STRING, price_usd DECIMAL(10,2) y updated_at TIMESTAMP, todas no nulas. El proceso sigue el orden ratificado limpiar, validar y deduplicar: TR-01 limpia textos y pone product_id en mayúsculas; QR-01 y QR-02 excluyen filas con product_id nulo o vacío y con price_usd nulo o no positivo; TR-02 conserva la versión con updated_at UTC más reciente; TR-03 desempata por mayor price_usd y después por menor name limpio. El contrato aprobado está en package.toml y los escenarios sintéticos en data-scenarios.toml, ambos inmutables en PR 2. La verificación usa EXCEPT ALL en ambos sentidos.

## Rutas permitidas
- `pipelines/product_catalog/deduplicated_products/tests/**`
- `pipelines/product_catalog/deduplicated_products/scenario-map.toml`
- `pipelines/product_catalog/deduplicated_products/src/**`

## Rutas prohibidas
- `pipelines/product_catalog/deduplicated_products/package.toml`
- `pipelines/product_catalog/deduplicated_products/data-scenarios.toml`
- `openspec/specs/**`
- `openspec/changes/add-deduplicated-products-v1/**`
- `.github/**`
- `scripts/**`
- `schemas/**`
- `tools/**`
- `pyproject.toml`
- `uv.lock`
- `databricks.yml`
- Cualquier otra unidad bajo `pipelines/**`

## Pruebas requeridas
- [ ] T01: Escenario nominal-clean-distinct-products publica las tres filas válidas sin cambios.
- [ ] T02: Escenario nominal-integral-nine-row-batch publica exactamente P-001, P-002, P-003 y P-005 del lote de 9 filas.
- [ ] T03: Escenario edge-whitespace-and-case-normalization aplica trim, colapso de espacios y mayúsculas en product_id (TR-01) y acepta price_usd 0.01.
- [ ] T04: Escenario edge-empty-input produce una salida vacía con el esquema declarado.
- [ ] T05: Escenario duplicates-latest-updated-at-wins conserva una fila por product_id normalizado con el updated_at más reciente (TR-02).
- [ ] T06: Escenario duplicates-exact-tie-price-then-name desempata por mayor price_usd y después por menor name (TR-03).
- [ ] T07: Escenario nulls-product-id-and-price excluye filas con product_id nulo o price_usd nulo (QR-01, QR-02).
- [ ] T08: Escenario rejection-blank-id-and-non-positive-price excluye product_id vacío tras trim y precios cero o negativos (QR-01, QR-02).
- [ ] T09: Escenario rejection-before-deduplication publica la versión válida anterior cuando la más reciente se rechaza.
- [ ] T10: Escenario temporal-utc-boundaries-and-precedence resuelve en UTC el cambio de año, no depende del orden de entrada y prioriza updated_at sobre price_usd.
- [ ] T11: La salida tiene exactamente las columnas, tipos, nulabilidad y clave primaria única declaradas en package.toml.
- [ ] T12: Cada escenario se compara con su esperado mediante EXCEPT ALL en ambos sentidos con 0 filas sobrantes y 0 faltantes.
- [ ] T13: La ejecución solo crea o escribe silver.deduplicated_products y solo lee bronze.raw_products.

## Implementación
- [ ] I01: Leer bronze.raw_products con nombres lógicos de dos niveles y el catálogo recibido por parámetro de ejecución.
- [ ] I02: Aplicar TR-01: trim y colapso de espacios internos en product_id, name y category, y product_id en mayúsculas.
- [ ] I03: Aplicar QR-01 y QR-02 sobre las filas limpias, excluyendo product_id nulo o vacío y price_usd nulo o menor o igual que 0.
- [ ] I04: Deduplicar por product_id con una ventana determinista ordenada por updated_at UTC descendente, price_usd descendente y name ascendente (TR-02, TR-03).
- [ ] I05: Convertir la salida a STRING, DECIMAL(10,2) y TIMESTAMP en UTC y fijar la zona horaria de la sesión en UTC.
- [ ] I06: Escribir únicamente silver.deduplicated_products con las cinco columnas declaradas, sin tablas auxiliares ni de cuarentena.

## Criterios de verificación
- Las pruebas T01 a T13 pasan en pytest con el almacén local vacío.
- Los diez escenarios de data-scenarios.toml están cubiertos en scenario-map.toml con la tabla silver.deduplicated_products.
- La comparación EXCEPT ALL bidireccional devuelve 0 filas sobrantes y 0 faltantes en pytest, DEV y CERTI.
- No se crea ninguna tabla o archivo no declarado en package.toml.
- El diff de PR 2 se limita a las rutas permitidas y `openspec validate --all --strict` termina sin errores.
