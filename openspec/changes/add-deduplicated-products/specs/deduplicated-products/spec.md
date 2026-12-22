## ADDED Requirements

### Requirement: Contrato de salida de silver.deduplicated_products
La unidad `deduplicated_products` SHALL leer exclusivamente la tabla lógica `bronze.raw_products` y SHALL escribir exclusivamente la tabla lógica `silver.deduplicated_products` con las columnas `product_id` (STRING), `name` (STRING), `category` (STRING), `price_usd` (DECIMAL(10,2)) y `updated_at` (TIMESTAMP en UTC), todas no anulables, y con una única fila por `product_id`.

#### Scenario: Productos distintos y válidos se publican íntegros
- **WHEN** la fuente contiene filas válidas y ya limpias con valores distintos de `product_id`
- **THEN** la salida contiene exactamente una fila por cada `product_id` con los mismos valores de `name`, `category`, `price_usd` y `updated_at`

#### Scenario: Fuente vacía
- **WHEN** la fuente no contiene filas
- **THEN** la salida no contiene filas

### Requirement: Limpieza de texto y normalización del código (TR-01)
La unidad SHALL aplicar trim y colapsar los espacios internos consecutivos a un solo espacio en `product_id`, `name` y `category`, y SHALL normalizar `product_id` a mayúsculas antes de validar y deduplicar.

#### Scenario: Espacios sobrantes y código en minúsculas
- **WHEN** una fila válida tiene `product_id` con espacios en los extremos y en minúsculas, y `name` y `category` con espacios en los extremos y espacios internos consecutivos
- **THEN** la fila publicada tiene `product_id` en mayúsculas sin espacios sobrantes y `name` y `category` sin espacios en los extremos y con un solo espacio entre palabras

### Requirement: Rechazo de filas inválidas (QR-01 y QR-02)
La unidad SHALL excluir de `silver.deduplicated_products` toda fila cuyo `product_id` sea nulo o quede vacío tras aplicar trim (QR-01) y toda fila cuyo `price_usd` sea nulo o menor o igual que 0 (QR-02). El rechazo SHALL aplicarse fila a fila antes de la deduplicación.

#### Scenario: Código de producto nulo
- **WHEN** una fila de la fuente no tiene `product_id`
- **THEN** esa fila no aparece en la salida y las demás filas válidas se publican

#### Scenario: Código de producto vacío tras trim
- **WHEN** el `product_id` de una fila está formado solo por espacios
- **THEN** esa fila no aparece en la salida

#### Scenario: Precio nulo
- **WHEN** una fila de la fuente no tiene `price_usd`
- **THEN** esa fila no aparece en la salida

#### Scenario: Precio cero o negativo
- **WHEN** el `price_usd` de una fila es 0 o negativo
- **THEN** esa fila no aparece en la salida

#### Scenario: La versión más reciente es inválida
- **WHEN** la versión más reciente de un `product_id` tiene `price_usd` igual a 0 y existe una versión anterior válida del mismo producto
- **THEN** la salida contiene la versión anterior válida

### Requirement: Deduplicación por la versión UTC más reciente (TR-02)
La unidad SHALL deduplicar por el `product_id` normalizado y SHALL conservar el registro con el `updated_at` más reciente, comparado en UTC.

#### Scenario: Varias versiones del mismo producto
- **WHEN** existen varias filas válidas con el mismo `product_id` y distintos `updated_at`
- **THEN** la salida conserva únicamente la fila con el `updated_at` más reciente

#### Scenario: Duplicados que solo coinciden tras normalizar
- **WHEN** dos filas válidas tienen códigos que difieren solo en mayúsculas o espacios sobrantes
- **THEN** se tratan como el mismo `product_id` y la salida conserva solo la fila con el `updated_at` más reciente

#### Scenario: Cambio de día en UTC
- **WHEN** dos versiones del mismo producto tienen `updated_at` a las 23:59:59 UTC de un día y a las 00:00:00 UTC del día siguiente
- **THEN** la salida conserva la versión del día siguiente aunque tenga un precio menor

### Requirement: Desempate determinista (TR-03)
Ante un empate exacto de `updated_at` en UTC, la unidad SHALL conservar el registro de mayor `price_usd` y, si el empate persiste, SHALL conservar el registro de menor `name` limpio en orden lexicográfico.

#### Scenario: Empate de marca temporal resuelto por precio
- **WHEN** dos filas válidas del mismo `product_id` tienen idéntico `updated_at` y distinto `price_usd`
- **THEN** la salida conserva la fila de mayor `price_usd`

#### Scenario: Empate de marca temporal y precio resuelto por nombre
- **WHEN** dos filas válidas del mismo `product_id` tienen idénticos `updated_at` y `price_usd` y distinto `name`
- **THEN** la salida conserva la fila cuyo `name` limpio es menor en orden lexicográfico

### Requirement: Verificación bidireccional contra el oráculo
La salida de la unidad SHALL coincidir con el oráculo esperado mediante una comparación EXCEPT ALL en ambos sentidos, con 0 filas sobrantes y 0 filas faltantes, en pytest, DEV y CERTI.

#### Scenario: Lote sintético de nueve filas
- **WHEN** se procesa el lote sintético externo de 9 filas cargado en `bronze.raw_products`
- **THEN** la salida contiene exactamente las 4 filas del oráculo, correspondientes a P-001, P-002, P-003 y P-005, y la comparación EXCEPT ALL bidireccional devuelve 0 filas en cada sentido
