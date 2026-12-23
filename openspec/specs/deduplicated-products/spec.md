# deduplicated-products Specification

## Purpose

Publicar en la capa silver el catálogo de productos limpio, validado y sin duplicados a partir
de bronze.raw_products, con una única fila por product_id elegida de forma determinista en UTC.

## Requirements

### Requirement: Fuente y salida declaradas
La unidad deduplicated_products SHALL leer únicamente la tabla lógica bronze.raw_products y
SHALL escribir únicamente la tabla lógica silver.deduplicated_products de la capa silver.

#### Scenario: Ejecución sobre un lote sintético
- **WHEN** la unidad procesa un lote sintético de bronze.raw_products
- **THEN** solo se crea o actualiza silver.deduplicated_products y ninguna otra tabla

### Requirement: Esquema de salida
La tabla silver.deduplicated_products SHALL contener exactamente las columnas product_id STRING,
name STRING, category STRING, price_usd DECIMAL(10,2) y updated_at TIMESTAMP, todas no nulas,
con product_id como clave primaria única.

#### Scenario: Estructura publicada
- **WHEN** finaliza la ejecución sobre cualquier lote válido
- **THEN** la salida tiene esas cinco columnas con esos tipos, sin nulos y sin product_id repetido

### Requirement: Limpieza de textos
El sistema SHALL aplicar trim y colapsar los espacios internos consecutivos a un solo espacio en
product_id, name y category, y SHALL normalizar product_id a mayúsculas (TR-01). La
deduplicación y el desempate SHALL usar los valores ya limpios.

#### Scenario: Código y textos con espacios y minúsculas
- **WHEN** llega una fila con product_id "   e-010  " y name "  Ergonomic    Office   Chair  "
- **THEN** se publica product_id "E-010" y name "Ergonomic Office Chair"

#### Scenario: Variantes del mismo código
- **WHEN** llegan filas con product_id "D-030", " d-030" y "D-030 "
- **THEN** se tratan como el mismo producto D-030 y se publica una sola fila

### Requirement: Rechazo de product_id nulo o vacío
El sistema SHALL rechazar toda fila cuyo product_id sea nulo o quede vacío tras aplicar trim
(QR-01); la fila rechazada no se publica en silver.deduplicated_products.

#### Scenario: product_id nulo
- **WHEN** llega una fila sin product_id junto con una fila válida
- **THEN** solo se publica la fila válida

#### Scenario: product_id compuesto solo por espacios
- **WHEN** llega una fila con product_id "    " o ""
- **THEN** la fila no aparece en la salida

### Requirement: Rechazo de precio nulo o no positivo
El sistema SHALL rechazar toda fila cuyo price_usd sea nulo o menor o igual que 0 (QR-02); la
fila rechazada no se publica en silver.deduplicated_products.

#### Scenario: Precio cero o negativo
- **WHEN** llegan filas con price_usd "0.00" y "-12.50"
- **THEN** ninguna de ellas aparece en la salida

#### Scenario: Precio mínimo positivo
- **WHEN** llega una fila válida con price_usd "0.01"
- **THEN** la fila se publica con price_usd 0.01

### Requirement: Filas rechazadas fuera de la deduplicación
Las filas rechazadas por QR-01 o QR-02 SHALL excluirse antes de deduplicar, de modo que nunca
desplacen a una versión válida del mismo product_id.

#### Scenario: Versión más reciente inválida
- **WHEN** un producto tiene una versión válida y otra posterior con price_usd "0.00"
- **THEN** se publica la versión válida anterior

### Requirement: Deduplicación por updated_at UTC
El sistema SHALL publicar una sola fila por product_id, la de updated_at más reciente evaluado
en UTC (TR-02), con independencia del orden de llegada de las filas.

#### Scenario: Tres versiones del mismo producto
- **WHEN** llegan tres filas válidas del mismo product_id con distinto updated_at
- **THEN** solo se publica la fila con updated_at más reciente

#### Scenario: Filas idénticas
- **WHEN** llegan dos filas idénticas del mismo product_id
- **THEN** se publica exactamente una fila

### Requirement: Desempate determinista
Ante empate exacto en updated_at UTC, el sistema SHALL conservar la fila de mayor price_usd y,
si persiste el empate, la de menor name limpio en orden lexicográfico (TR-03).

#### Scenario: Empate resuelto por precio
- **WHEN** tres filas del mismo product_id comparten updated_at con precios 24.99, 29.99 y 19.99
- **THEN** se publica la fila con price_usd 29.99

#### Scenario: Empate resuelto por nombre
- **WHEN** dos filas de P-005 comparten updated_at y price_usd con name "Notebook B" y "Notebook A"
- **THEN** se publica la fila con name "Notebook A"

### Requirement: Contrato temporal UTC
La unidad SHALL interpretar y publicar updated_at como TIMESTAMP en UTC, sin conversiones a la
zona horaria local de la sesión ni del entorno.

#### Scenario: Cambio de año en UTC
- **WHEN** llegan versiones con updated_at 2026-12-31T23:59:59Z y 2027-01-01T00:00:00Z
- **THEN** se publica la de 2027-01-01T00:00:00Z con esa misma marca en UTC

#### Scenario: Diferencia de un segundo
- **WHEN** dos versiones difieren en un segundo de updated_at y la posterior tiene menor precio
- **THEN** se publica la posterior

### Requirement: Verificación contra el oráculo
La salida SHALL coincidir con el oráculo esperado mediante EXCEPT ALL en ambos sentidos en
pytest, DEV y CERTI, con 0 filas sobrantes y 0 filas faltantes.

#### Scenario: Lote de referencia de nueve filas
- **WHEN** se procesa el lote sintético de 9 filas de bronze.raw_products
- **THEN** la salida contiene exactamente P-001, P-002, P-003 y P-005 y EXCEPT ALL devuelve 0 filas en ambos sentidos
