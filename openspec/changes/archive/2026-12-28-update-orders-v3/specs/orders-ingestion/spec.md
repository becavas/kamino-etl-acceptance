## MODIFIED Requirements

### Requirement: Contrato de columnas de bronze.orders
El sistema SHALL publicar bronze.orders como tabla Delta con las columnas order_id STRING, customer_id STRING, order_date DATE, order_status STRING, net_amount_usd DECIMAL(12,2), updated_at TIMESTAMP y order_status_group STRING, todas NOT NULL, y order_id sin repetir.

#### Scenario: Esquema publicado
- **WHEN** termina una ejecución
- **THEN** bronze.orders tiene exactamente esas siete columnas, tipos y nulidad, y ningún order_id repetido

### Requirement: Carga incremental de archivos de pedidos
El sistema SHALL incorporar cada archivo CSV del volumen landing.orders_files una sola vez, calcular la salida sobre todas las filas de los archivos ya incorporados, incluida order_status_group, y fusionarla en bronze.orders por order_id con DeltaTable.merge: actualiza las filas existentes y añade las nuevas. Repetir la ejecución sin archivos nuevos SHALL dejar la tabla sin cambios.

#### Scenario: Un segundo archivo añade pedidos nuevos
- **WHEN** tras cargar el primer archivo llega un segundo archivo con pedidos nuevos
- **THEN** bronze.orders contiene los pedidos de ambos archivos y los del primero no cambian

#### Scenario: Reejecución sin archivos nuevos
- **WHEN** se repite la ejecución sin que haya llegado ningún archivo nuevo
- **THEN** el contenido de bronze.orders es idéntico al de la ejecución anterior

#### Scenario: Un archivo posterior actualiza un pedido existente
- **WHEN** un archivo posterior trae una versión más reciente de un order_id ya publicado
- **THEN** bronze.orders conserva una sola fila de ese order_id con la versión más reciente y su order_status_group recalculado

## ADDED Requirements

### Requirement: Agrupación del estado del pedido
El sistema SHALL calcular order_status_group a partir de order_status ya normalizado por TR-02: OPEN si es PENDING, CONFIRMED o UNKNOWN; CLOSED si es SHIPPED o DELIVERED; CANCELLED si es CANCELLED; OTHER en cualquier otro caso. order_status_group SHALL quedar siempre informado.

#### Scenario: Estados abiertos
- **WHEN** se publica un pedido con order_status PENDING, CONFIRMED o UNKNOWN, incluido un estado en blanco sustituido por UNKNOWN
- **THEN** su order_status_group es OPEN

#### Scenario: Estados cerrados y cancelados
- **WHEN** se publica un pedido con order_status SHIPPED o DELIVERED, o con order_status CANCELLED
- **THEN** su order_status_group es CLOSED en el primer caso y CANCELLED en el segundo

#### Scenario: Estado fuera de la lista
- **WHEN** se publica un pedido con order_status RETURNED
- **THEN** su order_status_group es OTHER

### Requirement: Migración de bronze.orders con order_status_group
Sobre una bronze.orders ya publicada con el contrato de seis columnas, el sistema SHALL añadir order_status_group antes de la primera fusión de la ejecución, también si no hay archivos nuevos, y SHALL rellenarla en las filas existentes con la misma clasificación de TR-06 aplicada a su order_status, sin alterar sus claves ni sus demás valores, y dejarla NOT NULL.

#### Scenario: Filas publicadas antes del cambio
- **WHEN** bronze.orders tiene filas del contrato anterior, alguna con un order_id ausente de los archivos, y se ejecuta la tarea sin archivos nuevos
- **THEN** esas filas conservan claves y valores, reciben order_status_group según TR-06 y ninguna queda nula

#### Scenario: Migración seguida de un archivo nuevo
- **WHEN** bronze.orders tiene filas del contrato anterior y llega un archivo con pedidos nuevos
- **THEN** las filas históricas quedan migradas y los pedidos nuevos se fusionan con su order_status_group
