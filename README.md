# Repositorio autónomo de ETL

Contratos y código viven en `pipelines/<domain>/<unit>/`. Este semillero no contiene unidades,
datos, cambios de OpenSpec ni recursos de Job. El alta aprobada añade esos artefactos después.
Los mensajes y documentos se redactan en español; los identificadores, en inglés.

Preparación: Python 3.13, Java 17, uv 0.13.9, Node 22 (>=22.20.0), OpenSpec 2.4.1 y Databricks CLI 0.267.0.
`uv.lock` fija las dependencias; se usa exclusivamente `uv sync --frozen` y `uv run --frozen`. Spark y Delta están fijados en 4.0.0.
Los dos CI copian `tools/openspec/package.json` y `package-lock.json` a `$RUNNER_TEMP/openspec-install/tools/openspec/`, instalan desde ese directorio temporal raíz con `npm ci --prefix tools/openspec --ignore-scripts --no-audit --no-fund` y añaden su `node_modules/.bin` al PATH mediante `GITHUB_PATH`. El lockfile v3 fija OpenSpec y todas sus dependencias con integridad; la instalación temporal evita que las dependencias entren en el diff del carril. No se versiona `node_modules`. La resolución previa de npm contra el registro oficial se reubicó y regeneró mediante npm en modo offline el 2026-12-22 (el registro estaba bloqueado en el entorno de revisión). Se verificaron las 66 entradas con integridad y la instalación `npm ci --ignore-scripts` bajo Node 22, incluido un recorrido local de OpenSpec.
`ci-pr2.yml` descarga los JAR de Delta de Maven Central, los comprueba por SHA-256 y los pasa a las
pruebas con `ETL_DELTA_JARS`.

Los ocho programas de `scripts/` son autónomos y explican su interfaz mediante `--help`.
`emit_evidence.py` también aloja las utilidades comunes para no duplicarlas.
Los contratos se validan con los cinco esquemas versionados en `schemas/`.
Las tareas Markdown comienzan con `change: <change>` y `unit: <unit>` y contienen las seis
secciones: Contexto, Rutas permitidas, Rutas prohibidas, Pruebas requeridas, Implementación
y Criterios de verificación. Las tareas son `- [ ] T1: Descripción`; las rutas usan viñetas.
TOML no representa `null`: en una fila sintética, una columna ausente representa un nulo.

`ci-pr1.yml` atiende ramas `proposal/<domain>/<unit>/<change>`; `ci-pr2.yml`, ramas
`product/<domain>/<unit>/<change>`. Ambos se ejecutan al abrir o actualizar una PR a `main` y no
necesitan variables: comparan el diff completo con la base. PR 1 solo admite el carril de la
propuesta. PR 2 admite los carriles del producto y no permite cambiar los contratos aprobados.
El control de cada agente y las huellas los comprueba la fábrica antes de abrir la PR.

Los workflows impiden cambios a sus propios programas, esquemas, dependencias y configuración.
Actualizar esos archivos exige una PR de mantenimiento revisada mediante otro procedimiento.
Las pruebas usan un almacén local vacío. Al terminar, otro proceso revisa qué tablas y archivos se
crearon y rechaza los que no estén declarados en `package.toml`. No es un aislamiento frente a
código hostil que escriba en rutas absolutas: eso depende de los permisos del entorno.

Crear Environments `dev` y `certi`; CERTI requiere revisión humana. En **Settings > Environments > <env>** configura `DATABRICKS_CATALOG` como Environment variable y `DATABRICKS_HOST`,
`DATABRICKS_SQL_WAREHOUSE_ID`, `DATABRICKS_DEPLOY_CLIENT_ID` y `DATABRICKS_READER_CLIENT_ID`
como Environment secrets (identidades distintas). En este repositorio público se usan secretos
para enmascarar esos valores en los logs. Configurar las políticas federadas usando el subject
real del Environment. El lector tiene USE SCHEMA y SELECT en bronze, silver y expected, más
USE CATALOG; despliegue carece de permisos sobre expected.
El bundle recibe el catálogo mediante `BUNDLE_VAR_catalog`. Los jobs usan `spark_python_task`
con `--catalog`; las tablas declaradas son nombres lógicos de dos niveles.

DEV y CERTI se despachan con commit completo esperado, correlación, dominio y unidad.
Primero validan HEAD limpio, despliegan y ejecutan; luego comparan mediante EXCEPT ALL en ambos
sentidos sobre versiones Delta fijadas. El lote y su oráculo son precondiciones externas.
Solo se suben conteos y metadatos en `factory-evidence-<stage>.json`, nombre exigido por el
contrato de interoperabilidad. Ningún programa llama a un servicio de registro externo.
El script de rollback despliega sin ejecutar el Job; PROD y su workflow quedan fuera del semillero.

OpenSpec aplica deltas y archiva conjuntamente con `openspec archive <change> --yes`.
Las operaciones `apply` y `archive` del programa reflejan esa misma operación oficial y emiten
los dos subpasos; no existe un comando de aplicación independiente en el CLI consultado.

Fuentes oficiales consultadas el 2026-12-22:
- Variables y secretos de Actions: https://docs.github.com/en/actions/concepts/workflows-and-actions/variables
- Instalación npm reproducible: https://docs.npmjs.com/cli/commands/npm-ci/
- Lockfile npm: https://docs.npmjs.com/cli/v11/configuring-npm/package-lock-json/
- Manifest de OpenSpec 2.4.1: https://github.com/Fission-AI/OpenSpec/blob/v2.4.1/package.json

Fuentes oficiales consultadas el 2026-12-21:
- Actions: https://docs.github.com/en/actions/reference/workflows-and-actions/workflow-syntax
- uv: https://docs.astral.sh/uv/guides/integration/github/
- pytest: https://docs.pytest.org/en/stable/reference/exit-codes.html
- Ruff: https://docs.astral.sh/ruff/configuration/
- Spark: https://spark.apache.org/docs/4.0.0/sql-ref-syntax-qry-select-setops.html
- Delta: https://docs.delta.io/quick-start/
- Contextos de Actions: https://docs.github.com/en/actions/reference/workflows-and-actions/contexts
- OpenSpec: https://github.com/Fission-AI/OpenSpec/blob/v2.4.1/docs/cli.md
- Bundles: https://docs.databricks.com/aws/en/dev-tools/bundles/settings
- CLI: https://learn.microsoft.com/en-us/azure/databricks/dev-tools/cli/bundle-commands
- OIDC: https://docs.databricks.com/aws/en/dev-tools/auth/provider-github
- SQL: https://docs.databricks.com/api/statement-execution/v1/execute-statement

SHA verificados siguiendo el enlace del commit en cada release oficial (2026-12-21):
- checkout v4.2.2: https://github.com/actions/checkout/releases/tag/v4.2.2
- setup-java v4.7.1: https://github.com/actions/setup-java/releases/tag/v4.7.1
- setup-node v4.4.0: https://github.com/actions/setup-node/releases/tag/v4.4.0
- setup-uv v10.4.0: https://github.com/astral-sh/setup-uv/releases/tag/v10.4.0
- upload-artifact v4.6.2: https://github.com/actions/upload-artifact/releases/tag/v4.6.2
- setup-cli v0.267.0: https://github.com/databricks/setup-cli/releases/tag/v0.267.0
