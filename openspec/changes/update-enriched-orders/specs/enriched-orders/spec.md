## MODIFIED Requirements

### Requirement: Contrato de orígenes y salida
El sistema SHALL leer exclusivamente bronze.orders y bronze.customers y SHALL escribir únicamente silver.enriched_orders con las columnas order_id STRING, customer_id STRING, order_date DATE, order_status STRING, net_amount_usd DECIMAL(12,2), is_known_customer BOOLEAN, updated_at TIMESTAMP e is_active_customer BOOLEAN, todas no nulas, con order_id como clave única; las siete primeras SHALL conservar la semántica entregada en v1.

#### Scenario: Pedidos con y sin cliente
- **WHEN** bronze.orders contiene dos pedidos y solo el cliente de uno de ellos existe en bronze.customers
- **THEN** silver.enriched_orders contiene exactamente dos filas con las ocho columnas declaradas

#### Scenario: Sin pedidos
- **WHEN** bronze.orders está vacía y bronze.customers contiene clientes
- **THEN** silver.enriched_orders queda vacía

## ADDED Requirements

### Requirement: Marca de cliente activo
El sistema SHALL fijar is_active_customer en verdadero cuando al menos un registro de bronze.customers coincide con el customer_id del pedido tras TR-02 y tiene is_active verdadero, y en falso cuando el cliente no existe o solo tiene registros con is_active falso o nulo; los registros repetidos o contradictorios SHALL producir un único resultado por pedido (TR-07).

#### Scenario: Cliente activo
- **WHEN** el cliente del pedido tiene un registro con is_active verdadero
- **THEN** el pedido se publica con is_known_customer verdadero e is_active_customer verdadero

#### Scenario: Cliente inactivo o ausente
- **WHEN** el cliente del pedido solo tiene registros con is_active falso o no existe tras TR-02
- **THEN** el pedido se publica con is_active_customer falso

#### Scenario: Estado nulo
- **WHEN** el cliente del pedido solo tiene registros con is_active nulo o falso
- **THEN** el pedido se publica con is_known_customer verdadero e is_active_customer falso, nunca nulo

#### Scenario: Estados contradictorios
- **WHEN** el cliente tiene varios registros tras TR-02, uno con is_active verdadero y otros falsos o nulos
- **THEN** cada pedido de ese cliente se publica una sola vez con is_active_customer verdadero

#### Scenario: Registro activo descartado
- **WHEN** el único registro activo no tiene customer_id y el cliente del pedido tiene un registro inactivo
- **THEN** el pedido se publica con is_known_customer verdadero e is_active_customer falso

#### Scenario: Registro activo anterior a uno inactivo
- **WHEN** el cliente tiene un registro activo antiguo y otro inactivo con updated_at posterior
- **THEN** el pedido se publica con is_active_customer verdadero

### Requirement: Reemplazo completo con entradas modificadas
Cada corrida SHALL reemplazar por completo silver.enriched_orders con el resultado del conjunto actual de entradas: un pedido retirado SHALL desaparecer, un pedido modificado SHALL aparecer una vez con sus valores actuales y un pedido nuevo SHALL aparecer una vez, sin filas obsoletas ni repetidas (TR-06).

#### Scenario: Pedido retirado
- **WHEN** una segunda corrida se ejecuta sin un pedido presente en la primera
- **THEN** silver.enriched_orders ya no contiene ese order_id

#### Scenario: Pedido modificado
- **WHEN** una segunda corrida recibe un pedido con valores o estado de cliente distintos a los de la primera
- **THEN** silver.enriched_orders contiene ese order_id una sola vez con los valores actuales

#### Scenario: Pedido nuevo
- **WHEN** una segunda corrida recibe un order_id que no existía en la primera
- **THEN** silver.enriched_orders contiene ese order_id una sola vez

#### Scenario: Comparación con el oráculo de la segunda corrida
- **WHEN** termina la segunda corrida con entradas modificadas
- **THEN** EXCEPT ALL en ambos sentidos contra el oráculo de esa corrida devuelve cero filas
