# deduplicated-products Specification

## Purpose

Publicar en la capa silver el catálogo sintético de productos de bronze.raw_products limpio, validado y sin duplicados, con una única fila por product_id y resultado determinista en UTC.

## Requirements

### Requirement: Contrato de fuente y salida
El sistema SHALL leer exclusivamente bronze.raw_products y escribir únicamente silver.deduplicated_products con las columnas product_id STRING, name STRING, category STRING, price_usd DECIMAL(10,2) y updated_at TIMESTAMP, todas no nulas, y con product_id como clave única.

#### Scenario: Productos limpios y distintos
- **WHEN** bronze.raw_products contiene dos filas válidas con product_id distinto
- **THEN** silver.deduplicated_products contiene exactamente esas dos filas con las cinco columnas declaradas

#### Scenario: Unicidad de la clave
- **WHEN** la entrada contiene varias filas válidas con el mismo product_id normalizado
- **THEN** la salida contiene una sola fila para ese product_id

### Requirement: Normalización de texto
El sistema SHALL aplicar trim y colapsar los espacios internos consecutivos a un solo espacio en product_id, name y category, y SHALL convertir product_id a mayúsculas antes de validar y deduplicar.

#### Scenario: Espacios sobrantes y minúsculas
- **WHEN** llega una fila con product_id "  p-201  ", name "  Mechanical    Keyboard " y category "  Computer   Peripherals "
- **THEN** se publica con product_id "P-201", name "Mechanical Keyboard" y category "Computer Peripherals"

#### Scenario: Espacios internos en el código
- **WHEN** llega una fila válida con product_id " p  202 "
- **THEN** se publica con product_id "P 202"

### Requirement: Rechazo de product_id inválido
El sistema SHALL excluir de silver.deduplicated_products toda fila cuyo product_id sea nulo o quede vacío tras aplicar trim (QR-01).

#### Scenario: Código nulo
- **WHEN** llega una fila sin product_id
- **THEN** esa fila no aparece en la salida

#### Scenario: Código vacío o solo espacios
- **WHEN** llegan filas con product_id "" o compuesto solo por espacios
- **THEN** ninguna de esas filas aparece en la salida

### Requirement: Rechazo de precio no positivo
El sistema SHALL excluir de silver.deduplicated_products toda fila cuyo price_usd sea nulo o menor o igual que 0 (QR-02), y SHALL conservar los precios positivos representables en DECIMAL(10,2).

#### Scenario: Precio nulo, cero o negativo
- **WHEN** llegan filas con price_usd ausente, "0.00" o "-3.50"
- **THEN** ninguna de esas filas aparece en la salida

#### Scenario: Precio positivo mínimo
- **WHEN** llega una fila válida con price_usd "0.01"
- **THEN** se publica con price_usd 0.01

#### Scenario: Todas las filas inválidas
- **WHEN** todas las filas de entrada incumplen QR-01 o QR-02
- **THEN** silver.deduplicated_products queda vacía

### Requirement: Deduplicación por versión más reciente
El sistema SHALL conservar, para cada product_id normalizado, solo el registro con updated_at UTC más reciente (TR-02).

#### Scenario: Tres versiones del mismo producto
- **WHEN** llegan tres filas con el mismo product_id normalizado y distinto updated_at
- **THEN** solo se publica la fila con updated_at más reciente, aunque otra versión tenga mayor price_usd

#### Scenario: Copias idénticas
- **WHEN** llegan dos filas idénticas del mismo producto
- **THEN** se publica una única fila

### Requirement: Desempate determinista
El sistema SHALL resolver un empate exacto de updated_at conservando el mayor price_usd por comparación numérica y, si persiste el empate, el menor name en orden lexicográfico (TR-03).

#### Scenario: Empate resuelto por precio
- **WHEN** dos filas de P-303 comparten updated_at con price_usd "9.90" y "10.00"
- **THEN** solo se publica la fila con price_usd 10.00

#### Scenario: Empate resuelto por nombre
- **WHEN** dos filas de P-005 comparten updated_at y price_usd con name "Desk Lamp" y "Ceiling Lamp"
- **THEN** solo se publica la fila con name "Ceiling Lamp"

### Requirement: Contrato temporal UTC
El sistema SHALL interpretar, ordenar y publicar updated_at en UTC, sin aplicar zonas horarias locales.

#### Scenario: Cambio de año en UTC
- **WHEN** P-601 tiene versiones con updated_at 2026-12-31T23:59:59Z y 2027-01-01T00:00:00Z
- **THEN** se publica la versión de 2027-01-01T00:00:00Z con ese mismo valor UTC

#### Scenario: Diferencia de un segundo
- **WHEN** P-602 tiene versiones con updated_at 2026-12-10T12:00:00Z y 2026-12-10T12:00:01Z
- **THEN** se publica la versión de 12:00:01Z sin aplicar los desempates de precio ni de nombre

### Requirement: Verificación frente al oráculo
El sistema SHALL producir, para el lote sintético ratificado de 9 filas, exactamente las 4 filas del oráculo (P-001, P-002, P-003 y P-005), y la comparación EXCEPT ALL bidireccional en pytest, DEV y CERTI SHALL devolver 0 filas sobrantes y 0 filas faltantes.

#### Scenario: Lote ratificado de 9 filas
- **WHEN** se procesa el lote ratificado de 9 filas en bronze.raw_products
- **THEN** silver.deduplicated_products contiene solo P-001, P-002, P-003 y P-005 y la comparación EXCEPT ALL en ambos sentidos devuelve 0 filas
