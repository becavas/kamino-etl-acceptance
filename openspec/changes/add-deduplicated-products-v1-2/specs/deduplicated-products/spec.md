## Purpose
Publicar en la capa silver el catálogo sintético de productos limpio, validado y sin duplicados, con una única fila por product_id elegida según un orden temporal UTC y un desempate deterministas.

## ADDED Requirements

### Requirement: Fuente y salida declaradas
El sistema SHALL leer únicamente bronze.raw_products y escribir únicamente silver.deduplicated_products, con las columnas product_id STRING, name STRING, category STRING, price_usd DECIMAL(10,2) y updated_at TIMESTAMP, todas no nulas, y sin crear tablas auxiliares, de cuarentena ni de métricas.

#### Scenario: Productos válidos y distintos
- **WHEN** bronze.raw_products contiene filas válidas y limpias con product_id distintos
- **THEN** silver.deduplicated_products contiene exactamente esas filas con las cinco columnas declaradas

#### Scenario: Entrada vacía
- **WHEN** bronze.raw_products no contiene filas
- **THEN** silver.deduplicated_products queda vacía con el esquema declarado

### Requirement: Limpieza de textos (TR-01)
El sistema SHALL aplicar trim y colapsar los espacios internos consecutivos a un solo espacio en product_id, name y category, y SHALL normalizar product_id a mayúsculas antes de validar y deduplicar.

#### Scenario: Espacios sobrantes y minúsculas
- **WHEN** llega una fila con product_id "  p-010  ", name "  Wireless    Mouse  " y category "  Computer     Accessories "
- **THEN** se publica con product_id "P-010", name "Wireless Mouse" y category "Computer Accessories"

### Requirement: Rechazo por product_id ausente (QR-01)
El sistema SHALL excluir de la salida toda fila cuyo product_id sea nulo o quede vacío tras aplicar trim.

#### Scenario: product_id nulo o en blanco
- **WHEN** llegan filas con product_id nulo, vacío o formado solo por espacios
- **THEN** ninguna de esas filas aparece en silver.deduplicated_products

### Requirement: Rechazo por precio no válido (QR-02)
El sistema SHALL excluir de la salida toda fila cuyo price_usd sea nulo o menor o igual que 0, y SHALL aceptar cualquier precio positivo, incluido 0.01.

#### Scenario: Precio nulo, cero o negativo
- **WHEN** llegan filas con price_usd nulo, 0.00 o -3.50
- **THEN** ninguna de esas filas aparece en silver.deduplicated_products

#### Scenario: Precio positivo mínimo
- **WHEN** llega una fila válida con price_usd 0.01
- **THEN** la fila se publica con price_usd 0.01

### Requirement: Orden limpiar, validar y deduplicar
El sistema SHALL aplicar la limpieza TR-01, después los rechazos QR-01 y QR-02 y por último la deduplicación, de modo que una versión rechazada nunca desplace a una versión válida del mismo product_id.

#### Scenario: Versión más reciente inválida
- **WHEN** un product_id tiene una versión válida anterior y una versión más reciente con price_usd 0.00
- **THEN** se publica la versión válida anterior

### Requirement: Deduplicación por clave de negocio (TR-02)
El sistema SHALL conservar una sola fila por product_id normalizado, la de updated_at más reciente comparada en UTC, con independencia del orden de llegada de las filas.

#### Scenario: Varias versiones del mismo producto
- **WHEN** llegan tres versiones de P-020, incluidas variantes con minúsculas o espacios, con distinto updated_at
- **THEN** solo se publica la versión con updated_at más reciente

#### Scenario: Cambio de año en UTC
- **WHEN** llegan versiones de un producto con updated_at 2026-12-31T23:59:59Z y 2027-01-01T00:00:00Z en cualquier orden
- **THEN** se publica la versión de 2027-01-01T00:00:00Z

### Requirement: Desempate determinista (TR-03)
El sistema SHALL resolver un empate exacto de updated_at en UTC conservando la fila de mayor price_usd y, si el empate persiste, la de menor name limpio en orden lexicográfico; un updated_at posterior SHALL prevalecer siempre sobre un precio mayor.

#### Scenario: Empate de fecha resuelto por precio
- **WHEN** dos filas de P-030 tienen el mismo updated_at y price_usd 49.00 y 59.00
- **THEN** se publica la fila con price_usd 59.00

#### Scenario: Empate de fecha y precio resuelto por nombre
- **WHEN** dos filas de P-005 tienen el mismo updated_at y price_usd y name "Notebook B" y "Notebook A"
- **THEN** se publica la fila con name "Notebook A"

### Requirement: Verificación contra el oráculo
El sistema SHALL producir, para el lote sintético de 9 filas, exactamente las filas P-001, P-002, P-003 y P-005, y la comparación EXCEPT ALL en ambos sentidos SHALL devolver 0 filas sobrantes y 0 faltantes en pytest, DEV y CERTI.

#### Scenario: Lote integral de 9 filas
- **WHEN** se procesa el lote sintético de 9 filas con limpieza, duplicados, empates y rechazos
- **THEN** silver.deduplicated_products coincide con el oráculo de 4 filas sin sobrantes ni faltantes
