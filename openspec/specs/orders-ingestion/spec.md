# orders-ingestion Specification

## Purpose

Incorporar en bronze.orders los pedidos que llegan como archivos CSV al volumen landing.orders_files, con una fila por order_id, claves normalizadas, horas en UTC y sin volver a procesar un archivo ya cargado.

## Requirements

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

### Requirement: Normalización de claves de pedido y cliente
El sistema SHALL quitar los espacios laterales de order_id y customer_id y pasarlos a mayúsculas antes de deduplicar y publicar.

#### Scenario: Claves con espacios y minúsculas
- **WHEN** llega una fila con order_id "  ord-e001 " y customer_id " cus-e001"
- **THEN** se publica con order_id "ORD-E001" y customer_id "CUS-E001"

### Requirement: Estado de pedido por defecto
El sistema SHALL guardar UNKNOWN en order_status cuando el valor falta o queda vacío.

#### Scenario: Estado ausente
- **WHEN** llega una fila válida sin order_status
- **THEN** se publica con order_status "UNKNOWN"

### Requirement: Rechazo de filas inválidas
El sistema SHALL excluir de bronze.orders, antes de deduplicar, toda fila cuyo order_id o customer_id sea nulo o quede vacío tras quitar los espacios, cuyo net_amount_usd no se pueda convertir a DECIMAL(12,2), cuyo order_date no sea una fecha válida o cuyo updated_at no sea una fecha y hora válida con zona. Un valor ausente no se puede convertir.

#### Scenario: Claves nulas o en blanco
- **WHEN** una fila no trae order_id, no trae customer_id o trae customer_id formado solo por espacios
- **THEN** esa fila no llega a bronze.orders

#### Scenario: Importe, fecha u hora no convertibles
- **WHEN** una fila trae net_amount_usd "abc" o "12345678901.00", order_date "2026-13-40" o "2026-02-30", o updated_at sin zona
- **THEN** esa fila no llega a bronze.orders y las filas válidas del mismo archivo sí se publican

#### Scenario: La versión rechazada no desplaza a la válida
- **WHEN** la versión más reciente de un order_id trae un importe no convertible y una versión anterior es válida
- **THEN** se publica la versión anterior válida

### Requirement: Horas de actualización en UTC
El sistema SHALL fijar la sesión Spark en UTC, leer updated_at con su zona (Z o un desfase como -05:00) mediante el formato yyyy-MM-dd'T'HH:mm:ssXXX y guardarlo como TIMESTAMP del mismo instante en UTC.

#### Scenario: Desfase que cruza la medianoche UTC
- **WHEN** llega updated_at "2026-12-25T23:30:00-05:00"
- **THEN** se publica updated_at 2026-12-26T04:30:00 UTC

#### Scenario: Comparación por instante
- **WHEN** dos versiones de un order_id traen "2026-12-20T10:00:00Z" y "2026-12-20T06:00:00-05:00"
- **THEN** gana la segunda, que corresponde a 11:00 UTC

### Requirement: Una fila por pedido
El sistema SHALL conservar una sola fila por order_id normalizado: la de updated_at más reciente y, si empatan, la de net_amount_usd mayor.

#### Scenario: Versiones con distinto updated_at
- **WHEN** llegan tres versiones de un order_id con distinto updated_at
- **THEN** solo se publica la de updated_at más reciente, aunque otra tenga mayor importe

#### Scenario: Empate de updated_at
- **WHEN** dos versiones de un order_id tienen el mismo updated_at e importes 20.00 y 25.50
- **THEN** solo se publica la de net_amount_usd 25.50

### Requirement: Contrato de columnas de bronze.orders
El sistema SHALL publicar bronze.orders como tabla Delta con las columnas order_id STRING, customer_id STRING, order_date DATE, order_status STRING, net_amount_usd DECIMAL(12,2), updated_at TIMESTAMP, order_status_group STRING e is_high_value BOOLEAN, todas NOT NULL, y order_id sin repetir.

#### Scenario: Esquema publicado
- **WHEN** termina una ejecución
- **THEN** bronze.orders tiene exactamente esas ocho columnas, tipos y nulidad, y ningún order_id repetido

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
