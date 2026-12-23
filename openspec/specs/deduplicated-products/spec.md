# deduplicated-products Specification

## Purpose

Publicar en la capa silver el catálogo de productos limpio, validado y deduplicado por product_id a partir de los registros sintéticos de bronze.raw_products, con selección determinista en UTC.

## Requirements

### Requirement: Salida silver.deduplicated_products
El sistema SHALL publicar únicamente la tabla silver.deduplicated_products con las columnas product_id (STRING), name (STRING), category (STRING), price_usd (DECIMAL(10,2)) y updated_at (TIMESTAMP UTC), todas no nulas, y con una sola fila por product_id.

#### Scenario: Productos distintos y válidos
- **WHEN** bronze.raw_products contiene filas válidas con product_id distintos
- **THEN** silver.deduplicated_products contiene una fila por cada product_id con las cinco columnas declaradas

### Requirement: Limpieza de texto
El sistema SHALL aplicar trim y colapsar los espacios internos consecutivos a un solo espacio en product_id, name y category, y SHALL normalizar product_id a mayúsculas (TR-01).

#### Scenario: Espacios sobrantes y minúsculas
- **WHEN** llega una fila con product_id " p-010 ", name "  Desk   Lamp " y category " Home    Office"
- **THEN** se publica con product_id "P-010", name "Desk Lamp" y category "Home Office"

### Requirement: Rechazo de product_id nulo o vacío
El sistema SHALL excluir de la salida toda fila cuyo product_id sea nulo o quede vacío tras aplicar trim (QR-01).

#### Scenario: product_id ausente
- **WHEN** llega una fila sin product_id junto a una fila válida
- **THEN** solo se publica la fila válida

#### Scenario: product_id formado solo por espacios
- **WHEN** llega una fila cuyo product_id contiene únicamente espacios
- **THEN** la fila no se publica

### Requirement: Rechazo de precio no positivo
El sistema SHALL excluir de la salida toda fila cuyo price_usd sea nulo o menor o igual que 0 (QR-02).

#### Scenario: Precio nulo, cero o negativo
- **WHEN** llegan filas con price_usd ausente, 0.00 o -3.50
- **THEN** ninguna de ellas se publica

#### Scenario: Precio mínimo positivo
- **WHEN** llega una fila válida con price_usd 0.01
- **THEN** la fila se publica con price_usd 0.01

### Requirement: Orden de limpieza, validación y deduplicación
El sistema SHALL limpiar las filas, después excluir las rechazadas y finalmente deduplicar las restantes, según el orden "limpiar, validar y deduplicar" del objetivo ratificado.

#### Scenario: Versión más reciente rechazada
- **WHEN** la versión más reciente de un product_id tiene price_usd 0.00 y una versión anterior es válida
- **THEN** se publica la versión anterior válida

#### Scenario: Claves equivalentes tras la limpieza
- **WHEN** llegan las claves "p-021" y " P-021 " con distinto updated_at
- **THEN** se tratan como el mismo product_id "P-021" y solo se publica la versión más reciente

### Requirement: Deduplicación por updated_at UTC
El sistema SHALL conservar, para cada product_id, el registro con updated_at UTC más reciente (TR-02), con independencia del orden de llegada de las filas.

#### Scenario: Varias versiones del mismo producto
- **WHEN** llegan tres filas del mismo product_id con distinto updated_at en orden no cronológico
- **THEN** solo se publica la fila con updated_at más reciente

#### Scenario: Cambio de día y de año en UTC
- **WHEN** dos versiones tienen updated_at "2026-12-31T23:59:59Z" y "2027-01-01T00:00:00Z"
- **THEN** se publica la versión de "2027-01-01T00:00:00Z"

### Requirement: Desempate determinista
El sistema SHALL resolver los empates exactos de updated_at en UTC conservando el registro de mayor price_usd en comparación numérica y, si persiste el empate, el de menor name en orden lexicográfico (TR-03).

#### Scenario: Empate resuelto por precio
- **WHEN** dos versiones comparten updated_at y tienen price_usd 9.50 y 10.00
- **THEN** se publica la versión con price_usd 10.00

#### Scenario: Empate resuelto por nombre
- **WHEN** dos versiones comparten updated_at y price_usd y tienen name "Beta Mug" y "Alpha Mug"
- **THEN** se publica la versión con name "Alpha Mug"

### Requirement: Verificación contra el oráculo
El sistema SHALL producir, para el lote sintético de 9 filas, exactamente las filas del oráculo P-001, P-002, P-003 y P-005, y la comparación EXCEPT ALL bidireccional en pytest, DEV y CERTI SHALL devolver 0 filas sobrantes y 0 faltantes.

#### Scenario: Lote de aceptación de nueve filas
- **WHEN** se procesa el lote sintético de 9 filas con duplicados, empates y filas inválidas
- **THEN** la salida contiene solo P-001, P-002, P-003 y P-005 y EXCEPT ALL en ambos sentidos devuelve 0 filas
