# orders Specification

## Purpose

Incorporar en la capa bronze, en bronze.orders, los pedidos que llegan como archivos CSV al volumen landing.orders_files, con una única fila por order_id, claves normalizadas, horas en UTC, filas inválidas excluidas y carga incremental que no vuelve a procesar un archivo ya cargado.

## Requirements

### Requirement: Contrato de origen y salida
El sistema SHALL leer exclusivamente los archivos CSV del volumen landing.orders_files y escribir únicamente bronze.orders con las columnas order_id STRING, customer_id STRING, order_date DATE, order_status STRING, net_amount_usd DECIMAL(12,2) y updated_at TIMESTAMP, todas no nulas, con order_id como clave única.

#### Scenario: Pedidos válidos y distintos
- **WHEN** un archivo contiene dos pedidos válidos con order_id distinto
- **THEN** bronze.orders contiene exactamente esas dos filas con las seis columnas declaradas

#### Scenario: Unicidad de la clave
- **WHEN** la entrada contiene varias filas válidas con el mismo order_id normalizado
- **THEN** bronze.orders contiene una sola fila para ese order_id

### Requirement: Normalización de claves
El sistema SHALL quitar los espacios laterales de order_id y customer_id y SHALL pasarlos a mayúsculas antes de validar y deduplicar (TR-01).

#### Scenario: Claves con espacios y minúsculas
- **WHEN** llega una fila válida con order_id "  o-2001 " y customer_id " c-201  "
- **THEN** se publica con order_id "O-2001" y customer_id "C-201"

### Requirement: Estado desconocido
El sistema SHALL guardar UNKNOWN en order_status cuando el valor falta o queda vacío tras quitar los espacios (TR-02).

#### Scenario: Estado ausente
- **WHEN** llega una fila válida sin order_status
- **THEN** se publica con order_status "UNKNOWN"

#### Scenario: Estado formado solo por espacios
- **WHEN** llega una fila válida con order_status "   "
- **THEN** se publica con order_status "UNKNOWN"

### Requirement: Rechazo de claves inválidas
El sistema SHALL excluir de bronze.orders toda fila cuyo order_id o customer_id sea nulo o quede vacío tras quitar los espacios (QR-01).

#### Scenario: Clave ausente
- **WHEN** llegan una fila sin order_id y otra sin customer_id
- **THEN** ninguna de las dos aparece en bronze.orders

#### Scenario: Clave formada solo por espacios
- **WHEN** llegan filas con order_id o customer_id formado solo por espacios
- **THEN** ninguna de esas filas aparece en bronze.orders

### Requirement: Rechazo de valores no convertibles
El sistema SHALL excluir de bronze.orders toda fila cuyo net_amount_usd no se pueda convertir a DECIMAL(12,2) (QR-02), cuyo order_date no sea una fecha válida (QR-03) o cuyo updated_at no sea una fecha y hora válida con zona (QR-04), incluidos los valores ausentes.

#### Scenario: Importe no convertible o fuera de rango
- **WHEN** llegan filas con net_amount_usd "abc" o "12345678901.00"
- **THEN** ninguna de esas filas aparece en bronze.orders

#### Scenario: Fecha inválida
- **WHEN** llega una fila con order_date "2026-13-40"
- **THEN** esa fila no aparece en bronze.orders

#### Scenario: Hora sin zona o mal formada
- **WHEN** llegan filas con updated_at "2026-12-10T10:15:00" o "not-a-timestamp"
- **THEN** ninguna de esas filas aparece en bronze.orders

#### Scenario: Todas las filas inválidas
- **WHEN** todas las filas de la entrada incumplen alguna regla de rechazo
- **THEN** bronze.orders no recibe ninguna fila de esa entrada

### Requirement: Marcas temporales en UTC
El sistema SHALL leer updated_at con su zona, sea Z o un desfase como -05:00, y SHALL guardarlo convertido a UTC (TR-03).

#### Scenario: Desfase negativo
- **WHEN** llega una fila válida con updated_at "2026-12-12T08:30:00-05:00"
- **THEN** se publica con updated_at "2026-12-12T13:30:00Z"

#### Scenario: Desfase positivo con cambio de día
- **WHEN** llega una fila válida con updated_at "2026-12-13T01:15:00+02:00"
- **THEN** se publica con updated_at "2026-12-12T23:15:00Z"

### Requirement: Una fila por pedido
El sistema SHALL conservar una sola fila por order_id normalizado, la de updated_at UTC más reciente y, si empatan, la de net_amount_usd mayor (TR-04).

#### Scenario: Versión más reciente
- **WHEN** llegan dos versiones válidas del mismo order_id con updated_at distinto
- **THEN** solo se publica la de updated_at UTC más reciente

#### Scenario: Orden por instante UTC
- **WHEN** llegan versiones con updated_at "2026-12-14T09:00:00+02:00" y "2026-12-14T08:00:00Z"
- **THEN** se publica la de "2026-12-14T08:00:00Z", porque la otra equivale a 07:00 UTC

#### Scenario: Empate de hora
- **WHEN** dos versiones del mismo order_id tienen el mismo instante UTC, aunque se escriban con zonas distintas
- **THEN** se publica la de net_amount_usd mayor

#### Scenario: Copias idénticas
- **WHEN** llegan dos filas idénticas del mismo pedido
- **THEN** se publica una sola fila

### Requirement: Carga incremental de archivos
El sistema SHALL incorporar cada archivo del volumen una sola vez; un archivo nuevo SHALL actualizar por order_id las filas existentes y añadir las nuevas, y repetir la ejecución sin archivos nuevos SHALL dejar bronze.orders sin cambios (TR-05).

#### Scenario: Segundo archivo
- **WHEN** tras cargar un primer archivo llega un segundo archivo con pedidos nuevos
- **THEN** bronze.orders contiene los pedidos de ambos archivos, cada uno una sola vez

#### Scenario: Actualización por order_id
- **WHEN** un archivo nuevo trae un order_id que ya existe en bronze.orders
- **THEN** la fila existente se actualiza y no se duplica

#### Scenario: Repetición sin archivos nuevos
- **WHEN** se repite la ejecución sin archivos nuevos en el volumen
- **THEN** bronze.orders no cambia
