## Purpose

Publicar en la capa gold la dimensión de clientes depurada gold.dim_customer, con una fila vigente por cliente válido de bronze.customers, y el hecho de ventas completadas gold.fact_sales, donde cada venta de silver.enriched_orders toma el segmento y el país de la dimensión producida en la misma corrida.

## ADDED Requirements

### Requirement: Contrato de orígenes y salidas
El sistema SHALL leer exclusivamente bronze.customers y silver.enriched_orders y SHALL escribir únicamente gold.dim_customer, con clave customer_id, y gold.fact_sales, con clave order_id, con las columnas, tipos y nulabilidad declarados en package.toml y sin valores nulos.

#### Scenario: Clientes y ventas válidos
- **WHEN** bronze.customers contiene dos clientes válidos y silver.enriched_orders una venta completada de cada uno
- **THEN** gold.dim_customer contiene dos filas y gold.fact_sales dos filas con sus columnas declaradas

#### Scenario: Orígenes vacíos
- **WHEN** bronze.customers y silver.enriched_orders están vacías
- **THEN** gold.dim_customer y gold.fact_sales quedan vacías

### Requirement: Limpieza de texto de la dimensión
El sistema SHALL quitar los espacios laterales de customer_id, customer_name, customer_segment y country_code, SHALL reducir a uno los espacios repetidos dentro de customer_name y SHALL pasar a mayúsculas customer_id, customer_segment y country_code (TR-01).

#### Scenario: Valores con espacios y minúsculas
- **WHEN** llega un cliente con customer_id "  cs-201 ", customer_name "  Carla   Ruiz  Gomez ", customer_segment " retail " y country_code " es "
- **THEN** gold.dim_customer lo publica como "CS-201", "Carla Ruiz Gomez", "RETAIL" y "ES"

### Requirement: Valores por defecto de la dimensión
El sistema SHALL guardar STANDARD en customer_segment cuando falta o queda vacío tras quitar espacios y SHALL guardar false en is_active cuando falta (TR-02).

#### Scenario: Segmento vacío
- **WHEN** un cliente válido tiene customer_segment "" o "   "
- **THEN** se publica con customer_segment "STANDARD"

#### Scenario: Segmento y actividad ausentes
- **WHEN** un cliente válido no tiene customer_segment ni is_active
- **THEN** se publica con customer_segment "STANDARD" e is_active false

### Requirement: Rechazo de clientes inválidos
El sistema SHALL excluir de gold.dim_customer los clientes con customer_id nulo o vacío tras quitar espacios (QR-01), con country_code que no queda formado por exactamente dos letras tras limpiarlo (QR-02), con customer_name nulo o vacío tras quitar espacios (QR-03) o con updated_at nulo (QR-04).

#### Scenario: Clave o nombre en blanco
- **WHEN** llegan clientes con customer_id "   " o con customer_name "   "
- **THEN** ninguno de ellos llega a gold.dim_customer

#### Scenario: País inválido
- **WHEN** llegan clientes con country_code "E1", "E" o "ESP"
- **THEN** ninguno de ellos llega a gold.dim_customer

#### Scenario: Atributos obligatorios nulos
- **WHEN** llegan clientes sin customer_id, sin customer_name, sin updated_at o sin country_code
- **THEN** ninguno de ellos llega a gold.dim_customer y un cliente válido del mismo lote sí llega

### Requirement: Versión vigente por cliente
El sistema SHALL publicar una fila por customer_id entre las filas no rechazadas: la de updated_at UTC más reciente y, si empatan, la de customer_name menor en orden alfabético (TR-03).

#### Scenario: Cliente repetido
- **WHEN** un customer_id llega con dos versiones de distinto updated_at
- **THEN** gold.dim_customer contiene solo la versión de updated_at más reciente

#### Scenario: Empate de updated_at
- **WHEN** un customer_id llega con dos versiones del mismo updated_at y customer_name "Elena Mora" y "Beatriz Mora"
- **THEN** gold.dim_customer contiene solo la versión de "Beatriz Mora"

#### Scenario: Variantes tras normalizar la clave
- **WHEN** llegan " cs-321", "CS-321  " y "Cs-321" con distinto updated_at
- **THEN** gold.dim_customer contiene una sola fila "CS-321" con la versión más reciente

#### Scenario: Versión reciente rechazada
- **WHEN** la versión más reciente de un cliente se rechaza y una anterior es válida
- **THEN** gold.dim_customer contiene la versión anterior válida

### Requirement: Hecho de ventas completadas
El sistema SHALL publicar en gold.fact_sales solo los pedidos con order_status COMPLETED, net_amount_usd mayor que cero y customer_id presente en la gold.dim_customer de la misma corrida, tomando de ella customer_segment y country_code y del pedido el resto de columnas sin cambios (TR-04).

#### Scenario: Venta con segmento vigente
- **WHEN** un cliente repetido tiene una venta completada y su versión vigente tiene customer_segment "WHOLESALE" y country_code "PT"
- **THEN** la venta se publica una sola vez con customer_segment "WHOLESALE" y country_code "PT"

#### Scenario: Pedidos excluidos
- **WHEN** llegan pedidos PENDING o CANCELLED, pedidos COMPLETED con importe "0.00" o "-10.00" y pedidos de un cliente ausente de la dimensión
- **THEN** ninguno de ellos llega a gold.fact_sales

#### Scenario: Cliente rechazado aunque marcado como conocido
- **WHEN** un pedido COMPLETED tiene is_known_customer true y su cliente se rechaza en la dimensión
- **THEN** el pedido no llega a gold.fact_sales

#### Scenario: Importes límite
- **WHEN** llegan ventas completadas con net_amount_usd "0.01" y "9999999999.99"
- **THEN** se publican con esos mismos importes y el resto de columnas del pedido sin cambios

### Requirement: Marcas temporales en UTC
El sistema SHALL trabajar en UTC, SHALL comparar updated_at por instante UTC y SHALL publicar updated_at en las dos salidas como el mismo instante expresado en UTC, sin alterar order_date.

#### Scenario: Desfase con cambio de día
- **WHEN** una venta tiene updated_at "2026-12-13T01:15:00+02:00" y order_date "2026-12-13"
- **THEN** se publica con updated_at "2026-12-12T23:15:00Z" y order_date "2026-12-13"

#### Scenario: Versión elegida por instante
- **WHEN** un cliente tiene versiones "2026-11-20T23:00:00-03:00" y "2026-11-21T01:00:00Z"
- **THEN** gold.dim_customer publica la primera con updated_at "2026-11-21T02:00:00Z"

#### Scenario: Mismo instante con distinto desfase
- **WHEN** dos versiones tienen updated_at "2026-11-25T12:00:00+02:00" y "2026-11-25T10:00:00Z"
- **THEN** empatan y se publica la de customer_name menor

### Requirement: Dos tareas encadenadas
El sistema SHALL ejecutar una tarea que construye gold.dim_customer y una segunda tarea, dependiente de la primera, que construye gold.fact_sales leyendo la dimensión que acaba de producir la primera (TR-05).

#### Scenario: Orden de las tareas
- **WHEN** se lanza el Job de la unidad
- **THEN** la tarea del hecho se ejecuta solo después de terminar la de la dimensión

#### Scenario: Hecho sobre la dimensión de la corrida
- **WHEN** la tarea del hecho se ejecuta
- **THEN** toma customer_segment y country_code de la gold.dim_customer escrita en esa misma corrida

### Requirement: Reescritura idempotente
El sistema SHALL reescribir gold.dim_customer y gold.fact_sales enteras en cada corrida a partir de los orígenes, y repetir la corrida con los mismos datos SHALL producir las mismas tablas (TR-06).

#### Scenario: Repetición con los mismos datos
- **WHEN** se repite la corrida sin cambios en bronze.customers ni en silver.enriched_orders
- **THEN** gold.dim_customer y gold.fact_sales contienen exactamente las mismas filas

#### Scenario: Filas previas reemplazadas
- **WHEN** las salidas contienen filas de una corrida anterior que ya no derivan de los orígenes
- **THEN** tras la nueva corrida solo quedan las filas derivadas de los orígenes actuales
