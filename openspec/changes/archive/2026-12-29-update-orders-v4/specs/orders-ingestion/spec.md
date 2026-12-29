## MODIFIED Requirements

### Requirement: Contrato de columnas de bronze.orders
El sistema SHALL publicar bronze.orders como tabla Delta con las columnas order_id STRING, customer_id STRING, order_date DATE, order_status STRING, net_amount_usd DECIMAL(12,2), updated_at TIMESTAMP, order_status_group STRING e is_high_value BOOLEAN, todas NOT NULL, y order_id sin repetir.

#### Scenario: Esquema publicado
- **WHEN** termina una ejecución
- **THEN** bronze.orders tiene exactamente esas ocho columnas, tipos y nulidad, y ningún order_id repetido

### Requirement: Carga incremental de archivos de pedidos
El sistema SHALL incorporar cada archivo CSV del volumen landing.orders_files una sola vez, calcular la salida sobre todas las filas de los archivos ya incorporados, incluidas order_status_group e is_high_value, y fusionarla en bronze.orders por order_id con DeltaTable.merge: actualiza las filas existentes y añade las nuevas. Repetir la ejecución sin archivos nuevos SHALL dejar la tabla sin cambios.

#### Scenario: Un segundo archivo añade pedidos nuevos
- **WHEN** tras cargar el primer archivo llega un segundo archivo con pedidos nuevos
- **THEN** bronze.orders contiene los pedidos de ambos archivos y los del primero no cambian

#### Scenario: Reejecución sin archivos nuevos
- **WHEN** se repite la ejecución sin que haya llegado ningún archivo nuevo
- **THEN** el contenido de bronze.orders es idéntico al de la ejecución anterior

#### Scenario: Un archivo posterior actualiza un pedido existente
- **WHEN** un archivo posterior trae una versión más reciente de un order_id ya publicado
- **THEN** bronze.orders conserva una sola fila de ese order_id con la versión más reciente y su order_status_group e is_high_value recalculados

## ADDED Requirements

### Requirement: Marca de pedido de importe alto
El sistema SHALL calcular is_high_value sobre la fila ya deduplicada por TR-04: verdadero si net_amount_usd es mayor o igual que 100.00 y falso en otro caso. is_high_value SHALL quedar siempre informado.

#### Scenario: Importe en el umbral
- **WHEN** se publica un pedido con net_amount_usd 100.00, también si llegó como "100"
- **THEN** su is_high_value es verdadero

#### Scenario: Importe por debajo del umbral
- **WHEN** se publica un pedido con net_amount_usd 99.99
- **THEN** su is_high_value es falso

#### Scenario: Marca de la versión ganadora
- **WHEN** dos versiones de un order_id tienen el mismo updated_at e importes 99.99 y 100.00
- **THEN** se publica la de 100.00 con is_high_value verdadero

### Requirement: Migración de bronze.orders con is_high_value
Sobre una bronze.orders ya publicada con el contrato de siete columnas, el sistema SHALL añadir is_high_value antes de la primera fusión de la ejecución, también si no hay archivos nuevos, y SHALL rellenarla en las filas existentes con la misma regla de TR-07 aplicada a su net_amount_usd, sin alterar sus claves ni sus demás valores, incluida order_status_group, y dejarla NOT NULL.

#### Scenario: Filas publicadas antes del cambio
- **WHEN** bronze.orders tiene filas del contrato de siete columnas, alguna con un order_id ausente de los archivos, y se ejecuta la tarea sin archivos nuevos
- **THEN** esas filas conservan claves y valores, incluido order_status_group, reciben is_high_value según TR-07 y ninguna queda nula

#### Scenario: Migración seguida de un archivo nuevo
- **WHEN** bronze.orders tiene filas del contrato de siete columnas y llega un archivo con pedidos nuevos
- **THEN** las filas históricas quedan migradas y los pedidos nuevos se fusionan con su is_high_value
