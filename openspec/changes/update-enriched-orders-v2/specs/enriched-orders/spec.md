## MODIFIED Requirements

### Requirement: Contrato de orígenes y salida
El sistema SHALL leer exclusivamente bronze.orders y bronze.customers y SHALL escribir únicamente silver.enriched_orders con las columnas order_id STRING, customer_id STRING, order_date DATE, order_status STRING, net_amount_usd DECIMAL(12,2), is_known_customer BOOLEAN, updated_at TIMESTAMP e is_active_customer BOOLEAN, todas no nulas, con order_id como clave única.

#### Scenario: Pedidos con y sin cliente
- **WHEN** bronze.orders contiene dos pedidos y solo el cliente de uno de ellos existe en bronze.customers
- **THEN** silver.enriched_orders contiene exactamente dos filas con las ocho columnas declaradas

#### Scenario: Sin pedidos
- **WHEN** bronze.orders está vacía y bronze.customers contiene clientes
- **THEN** silver.enriched_orders queda vacía

#### Scenario: Salida con la columna de cliente activo
- **WHEN** se publica silver.enriched_orders
- **THEN** su esquema contiene las ocho columnas declaradas, con is_active_customer BOOLEAN no nula como última columna, y los siete campos entregados en la v1 conservan su nombre, tipo y nulabilidad

### Requirement: Reescritura idempotente
El sistema SHALL reescribir silver.enriched_orders entera en cada corrida a partir de los orígenes, y repetir la corrida con los mismos datos SHALL producir la misma tabla (TR-05). Cada corrida SHALL reemplazar por completo la salida anterior con el resultado del conjunto actual de entradas: un pedido retirado desaparece, uno modificado aparece una vez con sus valores actuales y uno nuevo aparece una vez (TR-06).

#### Scenario: Repetición con los mismos datos
- **WHEN** se repite la corrida sin cambios en bronze.orders ni en bronze.customers
- **THEN** silver.enriched_orders contiene exactamente las mismas filas

#### Scenario: Filas previas reemplazadas
- **WHEN** silver.enriched_orders contiene filas de una corrida anterior que ya no derivan de los orígenes
- **THEN** tras la nueva corrida solo quedan las filas derivadas de los orígenes actuales

#### Scenario: Pedido retirado
- **WHEN** un pedido publicado en la primera corrida ya no está en bronze.orders en la segunda
- **THEN** tras la segunda corrida silver.enriched_orders no contiene ninguna fila con ese order_id

#### Scenario: Pedido modificado
- **WHEN** entre la primera y la segunda corrida cambian order_status y updated_at de un pedido y su cliente pasa de activo a inactivo
- **THEN** tras la segunda corrida el pedido aparece una sola vez con sus valores actuales e is_active_customer falso

#### Scenario: Pedido nuevo
- **WHEN** en la segunda corrida bronze.orders contiene un pedido que no existía en la primera
- **THEN** tras la segunda corrida el pedido aparece una sola vez

#### Scenario: Segunda corrida frente a su oráculo
- **WHEN** la segunda corrida termina con entradas modificadas
- **THEN** la comparación EXCEPT ALL en ambos sentidos contra el oráculo de la segunda corrida da 0 filas sobrantes y 0 faltantes

## ADDED Requirements

### Requirement: Marca de cliente activo
El sistema SHALL fijar is_active_customer en verdadero cuando al menos un registro de bronze.customers coincide con el customer_id del pedido tras TR-02 y tiene is_active verdadero, y en falso cuando el cliente no existe o solo tiene registros con is_active falso o nulo, sin depender del updated_at del cliente; los registros repetidos o contradictorios SHALL NOT duplicar el pedido (TR-07).

#### Scenario: Cliente activo e inactivo
- **WHEN** un pedido tiene un cliente con is_active verdadero y otro un cliente con is_active falso
- **THEN** el primero se publica con is_active_customer verdadero y el segundo con is_known_customer verdadero e is_active_customer falso

#### Scenario: Cliente ausente
- **WHEN** el customer_id de un pedido no coincide con ningún cliente tras TR-02
- **THEN** el pedido se publica con is_known_customer falso e is_active_customer falso

#### Scenario: Registro activo solo tras normalizar
- **WHEN** el único registro activo del cliente tiene customer_id " cu-251  " y el pedido tiene "CU-251"
- **THEN** el pedido se publica con is_active_customer verdadero

#### Scenario: Estados contradictorios
- **WHEN** el cliente de dos pedidos tiene registros repetidos con is_active verdadero y falso
- **THEN** cada pedido se publica una sola vez con is_active_customer verdadero

#### Scenario: Solo registros falsos o nulos
- **WHEN** el cliente del pedido solo tiene registros con is_active falso o nulo
- **THEN** el pedido se publica con is_known_customer verdadero e is_active_customer falso

#### Scenario: Registro activo descartado
- **WHEN** un registro con is_active verdadero no tiene customer_id y el cliente válido del pedido está inactivo
- **THEN** el registro descartado no activa el pedido e is_active_customer es falso

#### Scenario: Registro activo que no es el más reciente
- **WHEN** el cliente tiene un registro activo antiguo y otro inactivo con updated_at posterior
- **THEN** el pedido se publica con is_active_customer verdadero y su propio updated_at en UTC
