# customer-sales-mart Specification

## Purpose

Publicar en la capa gold la dimensión de clientes depurada gold.dim_customer, con una fila vigente por cliente válido, y el hecho de ventas completadas gold.fact_sales, donde cada venta toma el segmento y el país de la dimensión producida en la misma corrida.

## Requirements

### Requirement: Contrato de orígenes y salidas
El sistema SHALL leer exclusivamente bronze.customers y silver.enriched_orders y SHALL escribir únicamente gold.dim_customer, con clave customer_id, y gold.fact_sales, con clave order_id, con las columnas, tipos y nulabilidad declarados en package.toml y sin valores nulos.

#### Scenario: Corrida nominal
- **WHEN** bronze.customers contiene dos clientes válidos y silver.enriched_orders dos pedidos COMPLETED de ellos y uno SHIPPED
- **THEN** gold.dim_customer contiene dos filas y gold.fact_sales contiene exactamente las dos ventas COMPLETED

#### Scenario: Orígenes vacíos
- **WHEN** bronze.customers y silver.enriched_orders están vacías
- **THEN** gold.dim_customer y gold.fact_sales quedan vacías

### Requirement: Limpieza de atributos del cliente
El sistema SHALL quitar los espacios laterales de customer_id, customer_name, customer_segment y country_code, SHALL reducir a uno los espacios repetidos dentro de customer_name y SHALL pasar a mayúsculas customer_id, customer_segment y country_code (TR-01).

#### Scenario: Texto con espacios y minúsculas
- **WHEN** llega un cliente con customer_id "  cs-201 ", customer_name "  Elena   Gomez  Rey ", customer_segment " retail " y country_code " es "
- **THEN** la dimensión publica "CS-201", "Elena Gomez Rey", "RETAIL" y "ES"

### Requirement: Valores por defecto del cliente
El sistema SHALL guardar STANDARD cuando customer_segment sea nulo o quede vacío tras quitar los espacios y SHALL guardar false cuando is_active sea nulo (TR-02).

#### Scenario: Segmento ausente o vacío
- **WHEN** un cliente válido llega con customer_segment nulo, "" o "   "
- **THEN** la dimensión publica customer_segment "STANDARD"

#### Scenario: Actividad ausente
- **WHEN** un cliente válido llega con is_active nulo
- **THEN** la dimensión publica is_active false

### Requirement: Rechazo de clientes inválidos
El sistema SHALL excluir de la dimensión los clientes cuyo customer_id o customer_name sean nulos o queden vacíos tras quitar los espacios (QR-01, QR-03), cuyo country_code no quede formado por exactamente dos letras tras limpiarlo (QR-02) o cuyo updated_at sea nulo (QR-04).

#### Scenario: Clave o nombre vacíos
- **WHEN** llegan clientes con customer_id "" o "   " o con customer_name "   "
- **THEN** ninguno de ellos llega a gold.dim_customer

#### Scenario: País que no tiene dos letras
- **WHEN** llegan clientes con country_code "ESP", "E1", " e " o nulo
- **THEN** ninguno de ellos llega a gold.dim_customer

#### Scenario: País válido tras limpiar
- **WHEN** llega un cliente válido con country_code " pt "
- **THEN** la dimensión lo publica con country_code "PT"

#### Scenario: Fecha ausente
- **WHEN** llega un cliente con updated_at nulo
- **THEN** no llega a gold.dim_customer

### Requirement: Versión vigente del cliente
El sistema SHALL publicar una sola fila por customer_id entre las filas no rechazadas: la de updated_at UTC más reciente y, si empatan, la de customer_name menor en orden alfabético (TR-03).

#### Scenario: Varias versiones del cliente
- **WHEN** llegan tres versiones del mismo customer_id normalizado con distinto updated_at
- **THEN** solo se publica la de updated_at más reciente

#### Scenario: Empate de updated_at
- **WHEN** llegan dos versiones del mismo cliente con el mismo updated_at y customer_name "Lucia Soto" y "Beatriz Soto"
- **THEN** se publica la versión de "Beatriz Soto"

#### Scenario: Versión más reciente rechazada
- **WHEN** la versión más reciente de un cliente tiene country_code "XYZ" y otra anterior es válida
- **THEN** se publica la versión válida anterior

#### Scenario: Filas idénticas
- **WHEN** un cliente llega repetido de forma idéntica
- **THEN** la dimensión lo publica una sola vez

### Requirement: Ventas completadas del hecho
El sistema SHALL incluir en gold.fact_sales solo los pedidos con order_status igual a COMPLETED, net_amount_usd mayor que cero y customer_id presente en la dimensión de la misma corrida, tomando de ella customer_segment y country_code y del pedido el resto de columnas sin cambios (TR-04).

#### Scenario: Importe y estado
- **WHEN** un cliente válido tiene pedidos COMPLETED de 0.00, -5.00, 0.01 y 9999999999.99 y uno CANCELLED de 50.00
- **THEN** solo llegan al hecho los pedidos de 0.01 y 9999999999.99

#### Scenario: Cliente ausente de la dimensión
- **WHEN** un pedido COMPLETED pertenece a un cliente rechazado o inexistente en bronze.customers
- **THEN** no llega a gold.fact_sales

#### Scenario: Segmento vigente
- **WHEN** un cliente tiene varias versiones y un pedido COMPLETED
- **THEN** la venta usa customer_segment y country_code de la versión publicada en la dimensión

#### Scenario: Cliente sin pedidos
- **WHEN** un cliente válido no tiene pedidos
- **THEN** llega a la dimensión y no genera filas en el hecho

### Requirement: Marcas temporales en UTC
El sistema SHALL trabajar en UTC, SHALL publicar updated_at como el mismo instante expresado en UTC en ambas salidas, SHALL comparar versiones por ese instante y SHALL NOT alterar order_date.

#### Scenario: Desfase con cambio de día
- **WHEN** un pedido COMPLETED tiene updated_at "2026-12-13T01:15:00+02:00" y order_date "2026-12-13"
- **THEN** la venta se publica con updated_at "2026-12-12T23:15:00Z" y order_date "2026-12-13"

#### Scenario: Más reciente por instante
- **WHEN** dos versiones del cliente tienen updated_at "2026-11-20T10:00:00+05:00" y "2026-11-20T08:00:00Z"
- **THEN** se publica la versión de "2026-11-20T08:00:00Z"

#### Scenario: Empate con desfases distintos
- **WHEN** dos versiones del cliente tienen updated_at "2026-11-25T12:00:00+01:00" y "2026-11-25T11:00:00Z"
- **THEN** se consideran empatadas y gana el customer_name menor en orden alfabético

### Requirement: Dos tareas encadenadas
El sistema SHALL ejecutar una tarea que construye gold.dim_customer y una segunda tarea, dependiente de la primera, que construye gold.fact_sales leyendo la dimensión que acaba de producir la primera (TR-05).

#### Scenario: Orden de las tareas
- **WHEN** se lanza el Job de la unidad
- **THEN** la tarea del hecho se ejecuta solo después de terminar la de la dimensión

#### Scenario: Hecho sobre la dimensión nueva
- **WHEN** la tarea del hecho se ejecuta
- **THEN** toma customer_segment y country_code de la gold.dim_customer escrita en la misma corrida

### Requirement: Reescritura idempotente
El sistema SHALL reescribir gold.dim_customer y gold.fact_sales enteras en cada corrida a partir de los orígenes, y repetir la corrida con los mismos datos SHALL producir las mismas tablas (TR-06).

#### Scenario: Repetición con los mismos datos
- **WHEN** se repite la corrida sin cambios en bronze.customers ni en silver.enriched_orders
- **THEN** las dos salidas contienen exactamente las mismas filas

#### Scenario: Filas previas reemplazadas
- **WHEN** las salidas contienen filas de una corrida anterior que ya no derivan de los orígenes
- **THEN** tras la nueva corrida solo quedan las filas derivadas de los orígenes actuales
