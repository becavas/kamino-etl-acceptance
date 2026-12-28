## MODIFIED Requirements

### Requirement: Contrato de columnas de bronze.orders
El sistema SHALL publicar bronze.orders como tabla Delta con las columnas order_id STRING, customer_id STRING, order_date DATE, order_status STRING, net_amount_usd DECIMAL(12,2), updated_at TIMESTAMP y order_status_group STRING, todas NOT NULL, y order_id sin repetir.

#### Scenario: Esquema publicado
- **WHEN** termina una ejecución
- **THEN** bronze.orders tiene exactamente esas columnas, tipos y nulidad, y ningún order_id repetido

## ADDED Requirements

### Requirement: Grupo de estado del pedido
El sistema SHALL calcular order_status_group sobre el valor de order_status ya normalizado por TR-02 de la fila publicada: OPEN si es PENDING, CONFIRMED o UNKNOWN; CLOSED si es SHIPPED o DELIVERED; CANCELLED si es CANCELLED; OTHER en cualquier otro caso. order_status_group SHALL quedar siempre informado.

#### Scenario: Estados abiertos
- **WHEN** se publican pedidos con order_status PENDING, CONFIRMED o UNKNOWN
- **THEN** su order_status_group es "OPEN"

#### Scenario: Estados cerrados
- **WHEN** se publican pedidos con order_status SHIPPED o DELIVERED
- **THEN** su order_status_group es "CLOSED"

#### Scenario: Estado cancelado
- **WHEN** se publica un pedido con order_status CANCELLED
- **THEN** su order_status_group es "CANCELLED"

#### Scenario: Estado ausente o en blanco
- **WHEN** llega una fila válida sin order_status o con order_status formado solo por espacios
- **THEN** se publica con order_status "UNKNOWN" y order_status_group "OPEN"

#### Scenario: Estado no reconocido
- **WHEN** se publica un pedido con order_status "RETURNED", "ON_HOLD" o "BACKORDERED"
- **THEN** su order_status_group es "OTHER"

#### Scenario: El grupo sigue a la versión ganadora
- **WHEN** varias versiones de un order_id tienen estados de grupos distintos
- **THEN** order_status_group corresponde al order_status de la versión que conserva la deduplicación

#### Scenario: Un archivo posterior cambia el grupo
- **WHEN** un archivo posterior trae una versión más reciente de un order_id publicado con un estado de otro grupo
- **THEN** la fila de ese order_id se actualiza con el nuevo order_status y su order_status_group

### Requirement: Migración de las filas ya publicadas
Cuando bronze.orders ya existe con el esquema entregado de seis columnas, el sistema SHALL añadir order_status_group antes del primer MERGE, rellenarlo en todas las filas publicadas con la regla del grupo de estado aplicada a su order_status y aplicar NOT NULL. La migración SHALL conservar las claves y los demás valores de esas filas, incluidas las ausentes de los archivos nuevos, y ejecutarse aunque no haya archivos nuevos.

#### Scenario: Filas históricas reciben el grupo
- **WHEN** bronze.orders contiene filas publicadas con la v1 y llega un archivo que no trae algunas de sus claves
- **THEN** esas filas conservan sus seis valores y reciben order_status_group calculado desde su order_status, sin nulos

#### Scenario: Migración sin archivos nuevos
- **WHEN** la v2 se ejecuta sobre bronze.orders con el esquema de seis columnas y no hay archivos nuevos
- **THEN** la tabla pasa a las siete columnas con order_status_group NOT NULL y las filas conservan sus valores

#### Scenario: Reejecución tras la migración
- **WHEN** se repite la ejecución una vez completada la migración y sin archivos nuevos
- **THEN** el contenido y el esquema de bronze.orders no cambian
