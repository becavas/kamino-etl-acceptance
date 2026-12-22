## Purpose
Publicar en la capa silver la tabla silver.deduplicated_products con el catálogo sintético de productos limpio, validado y deduplicado, con una única fila por product_id y orden temporal en UTC.

## ADDED Requirements

### Requirement: Fuente y salida declaradas
La unidad deduplicated_products SHALL leer únicamente bronze.raw_products y SHALL escribir únicamente silver.deduplicated_products con las columnas product_id STRING, name STRING, category STRING, price_usd DECIMAL(10,2) y updated_at TIMESTAMP, todas no nulas, y clave primaria product_id.

#### Scenario: Ejecución con un lote válido
- **WHEN** la unidad procesa un lote sintético válido de bronze.raw_products
- **THEN** solo se crea o actualiza la tabla silver.deduplicated_products
- **AND** la tabla contiene exactamente las cinco columnas declaradas con sus tipos

#### Scenario: Entrada vacía
- **WHEN** bronze.raw_products no contiene filas
- **THEN** silver.deduplicated_products queda sin filas y conserva el esquema declarado

### Requirement: Limpieza de textos
La unidad SHALL aplicar trim y colapsar espacios internos consecutivos a un solo espacio en product_id, name y category, y SHALL convertir product_id a mayúsculas antes de validar y deduplicar (TR-01).

#### Scenario: Espacios y minúsculas en la entrada
- **WHEN** llega una fila con product_id "  p-010  ", name "  Wireless    Mouse  " y category "  Computer     Accessories "
- **THEN** se publica con product_id "P-010", name "Wireless Mouse" y category "Computer Accessories"

### Requirement: Rechazo por product_id nulo o vacío
La unidad SHALL excluir de silver.deduplicated_products toda fila cuyo product_id sea nulo o quede vacío tras aplicar trim (QR-01).

#### Scenario: product_id nulo
- **WHEN** llega una fila sin product_id
- **THEN** la fila no aparece en silver.deduplicated_products

#### Scenario: product_id solo con espacios
- **WHEN** llega una fila con product_id "   "
- **THEN** la fila no aparece en silver.deduplicated_products

### Requirement: Rechazo por precio no positivo
La unidad SHALL excluir de silver.deduplicated_products toda fila cuyo price_usd sea nulo o menor o igual que 0 (QR-02).

#### Scenario: Precio cero, negativo o nulo
- **WHEN** llegan filas con price_usd 0.00, -3.50 o sin price_usd
- **THEN** ninguna de esas filas aparece en silver.deduplicated_products

#### Scenario: Precio positivo mínimo
- **WHEN** llega una fila válida con price_usd 0.01
- **THEN** la fila se publica con price_usd 0.01

### Requirement: Validación antes de deduplicar
La unidad SHALL aplicar las reglas QR-01 y QR-02 sobre las filas ya limpias y antes de deduplicar, siguiendo el orden ratificado de limpiar, validar y deduplicar, de modo que una fila rechazada nunca desplaza a una versión válida.

#### Scenario: Versión más reciente inválida
- **WHEN** un product_id tiene una versión válida anterior y una versión más reciente con price_usd 0.00
- **THEN** se publica la versión válida anterior

### Requirement: Deduplicación por la versión más reciente
La unidad SHALL publicar una sola fila por product_id normalizado y SHALL conservar la fila válida con updated_at UTC más reciente (TR-02).

#### Scenario: Varias versiones del mismo producto
- **WHEN** llegan filas con product_id "P-020", "p-020" y " P-020" con distinto updated_at
- **THEN** solo se publica una fila P-020, la de updated_at más reciente

#### Scenario: Filas idénticas repetidas
- **WHEN** llegan dos filas válidas idénticas
- **THEN** se publica una única fila

### Requirement: Desempate determinista
Ante un empate exacto de updated_at en UTC dentro de un product_id, la unidad SHALL conservar la fila de mayor price_usd y, si persiste el empate, la de menor name limpio en orden lexicográfico (TR-03).

#### Scenario: Empate de marca temporal con distinto precio
- **WHEN** dos filas de P-030 tienen el mismo updated_at y price_usd 49.00 y 59.00
- **THEN** se publica la fila con price_usd 59.00

#### Scenario: Empate de marca temporal y de precio
- **WHEN** filas de P-031 tienen el mismo updated_at y price_usd con names "Marker Pack Delta", "Marker Pack Alpha" y "Marker Pack Charlie"
- **THEN** se publica la fila con name "Marker Pack Alpha"

### Requirement: Contrato temporal UTC
La unidad SHALL interpretar, comparar y publicar updated_at en UTC, de forma que el resultado no dependa del orden de entrada ni de la zona horaria de la sesión.

#### Scenario: Cambio de año
- **WHEN** P-061 tiene versiones con updated_at 2026-12-31T23:59:59Z y 2027-01-01T00:00:00Z en cualquier orden de entrada
- **THEN** se publica la versión con updated_at 2027-01-01T00:00:00Z

#### Scenario: La marca temporal precede al precio
- **WHEN** P-062 tiene una versión con price_usd 50.00 a las 10:00:00Z y otra con price_usd 40.00 a las 10:00:01Z del mismo día
- **THEN** se publica la versión de las 10:00:01Z con price_usd 40.00

### Requirement: Verificación frente al oráculo
La salida SHALL coincidir con el oráculo esperado mediante EXCEPT ALL en ambos sentidos, con 0 filas sobrantes y 0 filas faltantes, en pytest, DEV y CERTI.

#### Scenario: Lote integral de 9 filas
- **WHEN** se procesa el lote sintético de 9 filas de bronze.raw_products
- **THEN** silver.deduplicated_products contiene exactamente las filas de P-001, P-002, P-003 y P-005 del oráculo
- **AND** EXCEPT ALL en ambos sentidos devuelve 0 filas
