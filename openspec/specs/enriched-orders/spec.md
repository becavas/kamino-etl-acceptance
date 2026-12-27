# enriched-orders Specification

## Purpose

Publicar en la capa silver, en silver.enriched_orders, una fila por cada pedido de bronze.orders indicando en is_known_customer si su cliente existe en bronze.customers, y comprobar la calidad de esa salida en un paso propio que hace fallar la corrida si no se cumple.

## Requirements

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

### Requirement: Copia del pedido sin cambios
El sistema SHALL publicar una fila por cada order_id de bronze.orders con order_id, customer_id, order_date, order_status, net_amount_usd y updated_at sin cambios (TR-01); los clientes sin pedidos SHALL NOT generar filas.

#### Scenario: Valores copiados tal como llegan
- **WHEN** llegan pedidos con net_amount_usd "0.00" y "9999999999.99" y order_status "UNKNOWN"
- **THEN** se publican con esos mismos valores en todas sus columnas de origen

#### Scenario: Cliente sin pedidos
- **WHEN** bronze.customers contiene un cliente que no aparece en ningún pedido
- **THEN** silver.enriched_orders no contiene ninguna fila para ese cliente

### Requirement: Normalización y descarte de clientes
El sistema SHALL quitar los espacios laterales del customer_id de bronze.customers y pasarlo a mayúsculas antes del cruce, y SHALL descartar los clientes cuyo customer_id quede nulo o vacío (TR-02).

#### Scenario: Cliente con espacios o minúsculas
- **WHEN** bronze.customers contiene customer_id "  cu-201 " y un pedido tiene customer_id "CU-201"
- **THEN** el pedido se publica con is_known_customer verdadero

#### Scenario: Cliente sin customer_id
- **WHEN** el único cliente de bronze.customers no tiene customer_id
- **THEN** ningún pedido se marca como de cliente conocido por ese cliente

#### Scenario: Cliente con customer_id vacío
- **WHEN** bronze.customers contiene clientes con customer_id "" o "   "
- **THEN** esos clientes se descartan y no reconocen ningún pedido

### Requirement: Marca de cliente conocido
El sistema SHALL fijar is_known_customer en verdadero cuando el customer_id del pedido coincide con algún cliente de bronze.customers tras TR-02, esté activo o no, y en falso cuando no coincide con ninguno; un cliente repetido SHALL NOT duplicar el pedido (TR-03).

#### Scenario: Cliente inexistente
- **WHEN** el customer_id de un pedido no coincide con ningún cliente tras TR-02
- **THEN** el pedido se publica una vez con is_known_customer falso

#### Scenario: Cliente inactivo
- **WHEN** el cliente del pedido existe con is_active falso
- **THEN** el pedido se publica con is_known_customer verdadero

#### Scenario: Cliente con atributos nulos
- **WHEN** el cliente del pedido existe con customer_id válido y el resto de columnas nulas
- **THEN** el pedido se publica con is_known_customer verdadero

#### Scenario: Cliente repetido
- **WHEN** bronze.customers contiene varias filas con el mismo customer_id tras TR-02
- **THEN** cada pedido de ese cliente se publica una sola vez con is_known_customer verdadero

#### Scenario: Bronze.customers vacía
- **WHEN** bronze.customers no contiene filas
- **THEN** cada pedido se publica una vez con is_known_customer falso

### Requirement: Marcas temporales en UTC
El sistema SHALL trabajar en UTC y SHALL publicar el updated_at del pedido como el mismo instante expresado en UTC, sin alterar order_date ni depender del updated_at del cliente.

#### Scenario: Desfase con cambio de día
- **WHEN** un pedido tiene updated_at "2026-12-13T01:15:00+02:00" y order_date "2026-12-13"
- **THEN** se publica con updated_at "2026-12-12T23:15:00Z" y order_date "2026-12-13"

#### Scenario: Cliente actualizado después del pedido
- **WHEN** el cliente del pedido tiene un updated_at posterior al del pedido
- **THEN** el pedido se publica con is_known_customer verdadero y su propio updated_at en UTC

### Requirement: Dos tareas de transformación y control
El sistema SHALL ejecutar una tarea que transforma y escribe silver.enriched_orders y una segunda tarea, dependiente de la primera, que comprueba la calidad de esa salida sin escribir nada (TR-04).

#### Scenario: Orden de las tareas
- **WHEN** se lanza el Job de la unidad
- **THEN** la tarea de control se ejecuta solo después de terminar la de transformación

#### Scenario: Control sin escrituras
- **WHEN** la tarea de control termina
- **THEN** no ha creado ni modificado ninguna tabla

### Requirement: Rechazo por calidad de la salida
La tarea de control SHALL hacer fallar la corrida si encuentra en silver.enriched_orders un order_id repetido o un valor nulo en cualquier columna (QR-01).

#### Scenario: order_id repetido
- **WHEN** silver.enriched_orders contiene dos filas con el mismo order_id
- **THEN** la tarea de control falla y la corrida termina con error

#### Scenario: Valor nulo
- **WHEN** silver.enriched_orders contiene una fila con un valor nulo en alguna columna
- **THEN** la tarea de control falla y la corrida termina con error

#### Scenario: Salida válida
- **WHEN** silver.enriched_orders no tiene order_id repetidos ni valores nulos
- **THEN** la tarea de control termina con éxito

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
