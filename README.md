# Repositorio autónomo de ETL

Contratos y código viven en `pipelines/<domain>/<unit>/`. Este semillero no contiene unidades,
datos, cambios de OpenSpec ni recursos de Job. El alta aprobada añade esos artefactos después.
Los mensajes y documentos se redactan en español; los identificadores, en inglés.

Preparación: Python 3.13, Java 17, uv 0.13.9, Node 22 (>=22.20.0), OpenSpec 2.4.1 y Databricks CLI 1.32.0.
`uv.lock` fija las dependencias; se usa exclusivamente `uv sync --frozen` y `uv run --frozen`. Spark y Delta están fijados en 4.0.0.
Los dos CI copian `tools/openspec/package.json` y `package-lock.json` a `$RUNNER_TEMP/openspec-install/tools/openspec/`, instalan desde ese directorio temporal raíz con `npm ci --prefix tools/openspec --ignore-scripts --no-audit --no-fund` y añaden su `node_modules/.bin` al PATH mediante `GITHUB_PATH`. El lockfile v3 fija OpenSpec y todas sus dependencias con integridad; la instalación temporal evita que las dependencias entren en el diff del carril. No se versiona `node_modules`. La resolución previa de npm contra el registro oficial se reubicó y regeneró mediante npm en modo offline el 2026-12-22 (el registro estaba bloqueado en el entorno de revisión). Se verificaron las 66 entradas con integridad y la instalación `npm ci --ignore-scripts` bajo Node 22, incluido un recorrido local de OpenSpec.
`ci-pr2.yml` descarga los JAR de Delta de Maven Central, los comprueba por SHA-256 y los pasa a las
pruebas con `ETL_DELTA_JARS`.

`scripts/` contiene 12 archivos Python. Once son programas con interfaz `--help`.

| Archivo | Función |
| --- | --- |
| `check_pr.py` | Ejecuta las comprobaciones de PR 1 y PR 2. |
| `deploy_databricks_bundle.py` | Despliega el bundle y ejecuta el Job aprobado. |
| `emit_evidence.py` | Ensambla la evidencia y aloja utilidades comunes. |
| `load_acceptance_dataset.py` | Carga los datos de aceptación en DEV. |
| `run_openspec_step.py` | Valida o archiva cambios de OpenSpec. |
| `run_quality_gates.py` | Ejecuta los controles de calidad. |
| `table_names.py` | Proporciona la regla de nombres físicos de tabla como módulo compartido. |
| `unit_names.py` | Comprueba bloques generados, llamadas de migración y recursos del bundle. |
| `validate_etl_contracts.py` | Valida contratos, escenarios y archivos CSV de aceptación. |
| `validate_lane.py` | Comprueba las rutas y contenidos permitidos en cada PR. |
| `verify_ci_manifest.py` | Coteja los archivos gestionados con el manifiesto de distribución. |
| `verify_data_except_all.py` | Contrasta las filas resultantes con las esperadas. |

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
Ambos comprueban también el SHA-256 de los 29 archivos gestionados de la plantilla, incluido
este README. El log señala las rutas que faltan o difieren. El manifiesto queda protegido por
el control del diff y se excluye de su propia lista de huellas.

Actualizar el CI exige una PR de mantenimiento revisada mediante otro procedimiento. Copia
`templates/etl-ci` desde el commit de origen aprobado de la fábrica y reemplaza el manifiesto
del repositorio ETL con la salida de este comando, ejecutado desde la fábrica:

```sh
python3 tools/factory/build_ci_manifest.py COMMIT_ORIGEN > /ruta/al/repo-etl/kamino-ci-manifest.json
```

El generador lee el contenido del commit. El valor `REPLACE_WITH_FACTORY_COMMIT` identifica el
manifiesto del semillero y el CI exige sustituirlo por el SHA antes de distribuirlo.
Desde el repositorio ETL, `python3 scripts/verify_ci_manifest.py` comprueba la copia antes de
abrir la PR de mantenimiento. Al editar el semillero en la fábrica, genera de nuevo sus
huellas con `python3 tools/factory/build_ci_manifest.py --working-tree > templates/etl-ci/kamino-ci-manifest.json`.

Las pruebas usan un almacén local vacío. Al terminar, otro proceso revisa qué tablas y archivos se
crearon y rechaza los que no estén declarados en `package.toml`. No es un aislamiento frente a
código hostil que escriba en rutas absolutas: eso depende de los permisos del entorno.

Crear Environments `dev` y `certi`; CERTI requiere revisión humana. En **Settings > Environments > <env>** configura `DATABRICKS_CATALOG` como Environment variable y `DATABRICKS_HOST`,
`DATABRICKS_SQL_WAREHOUSE_ID`, `DATABRICKS_DEPLOY_CLIENT_ID` y `DATABRICKS_READER_CLIENT_ID`
como Environment secrets (identidades distintas). En este repositorio público se usan secretos
para enmascarar esos valores en los logs. Configurar las políticas federadas usando el subject
real del Environment. El lector tiene USE SCHEMA y SELECT en bronze, silver y expected, más
USE CATALOG; despliegue carece de permisos sobre expected.
Los contratos 0.2 necesitan además el Environment `dev-loader`, con `DATABRICKS_CATALOG=alderaan` como
variable y `DATABRICKS_HOST`, `DATABRICKS_SQL_WAREHOUSE_ID`, `DATABRICKS_LOADER_CLIENT_ID`,
`DATABRICKS_DEPLOY_CLIENT_ID` y `DATABRICKS_READER_CLIENT_ID` como secretos. El cargador es una tercera
identidad: usa `USE CATALOG` y `CREATE SCHEMA` en `alderaan` y el warehouse de DEV, y nada en el catálogo de
negocio. Los identificadores de despliegue y lector solo sirven para darles permisos.
`dev-loader` solo admite la rama `main` y tiene otra variable, `DATASET_DISPATCHER`: el login de la única
identidad que puede despachar cargas. Sin ella, la carga falla. Su política federada exige además el workflow
`deploy-dev.yml` de `main`, lo que obliga a personalizar el `sub` de todo el repositorio.
El bundle recibe el catálogo mediante `BUNDLE_VAR_catalog`. Los jobs usan `spark_python_task`
con `--catalog`; las tablas declaradas son nombres lógicos de dos niveles.

DEV y CERTI se despachan con commit completo esperado, correlación, dominio y unidad.
Las entradas `fault_injection_id` y `fault_code` son opcionales y simulan un 503 al lanzar el Job:
el bundle se despliega de verdad y el Job no llega a lanzarse. Solo se aceptan en DEV, con `databricks_unavailable`, si la variable de repositorio
`ACCEPTANCE_FAULT_INJECTION` vale `enabled`; en cualquier otro caso el run falla con `invalid_input`.
Definirla solo en el repositorio de aceptación. La evidencia marca el fallo en `fault_injection`, y
repetir el mismo run en GitHub ya no lo inyecta.
Primero validan HEAD limpio, despliegan y ejecutan; luego comparan mediante EXCEPT ALL en ambos
sentidos sobre versiones Delta fijadas. En 0.1, el lote y su oráculo son precondiciones externas.
Solo se suben conteos y metadatos en `factory-evidence-<stage>.json`, nombre exigido por el
contrato de interoperabilidad. Ningún programa llama a un servicio de registro externo.
Si falla `databricks bundle validate`, `deploy` o `run`, el programa sale con código 1 y escribe
el fragmento `deployment.json` fallido con `error_code: deployment_failed`, o
`databricks_unavailable` si la CLI muestra un código HTTP 429 o 5xx o un error de transporte de su
cliente HTTP (conexión fallida o tiempo agotado). Lo mismo vale para las consultas del lector
independiente. El texto libre no cuenta: si la API devuelve un mensaje, la CLI puede omitir el
código HTTP, y entonces el fallo conserva el código de su operación. Un Job que termina mal es
siempre `deployment_failed`. La evidencia solo lleva
una causa de la lista cerrada de `emit_evidence.py`: qué acción falló y la clase del error (permiso,
autenticación, recurso inexistente, cuota, configuración del bundle, red, tiempo de espera, límite
de peticiones, error del servidor, bloqueo o sin clasificar). El texto de la CLI nunca llega a la evidencia: queda en el log del run, con las
líneas Error o, en su defecto, las cinco últimas líneas no vacías, hasta 800 caracteres. En ese log
se eliminan las colas Config/Env y se ocultan URLs, hosts de Databricks, correos, UUID,
identificadores largos, credenciales reconocibles y rutas absolutas; puede contener IP, identidades
OIDC y rutas relativas. Se conserva el texto no sensible entre comillas, incluido el código y la
descripción de los errores OAuth2 de Go. [Formato oficial de `RetrieveError.Error()`](https://github.com/golang/oauth2/blob/master/token.go) (consulta 2026-12-23).
Si el run falla antes de terminar la preparación (checkout, uv, dependencias, JAR o CLI), un paso
con `jq`, sin dependencias del repositorio, emite la evidencia mínima con `environment_setup_failed`;
si la PR modifica la configuración protegida del CI, con `ci_config_changed`. Ese diff parte del
ancestro común de `main` y la PR, así que un avance de `main` no cuenta como cambio de la PR. Si no
hay un ancestro único o Git falla, el código es `ci_merge_base_unavailable`. Límite aceptado: si falta
el propio head de la PR, falla antes el checkout y el código es `environment_setup_failed`.
`pull_request` ejecuta el workflow que trae la PR, así que una que lo modifique puede quitar esta
protección. Por eso la fábrica repite el control al recibir el resultado: pide a GitHub los archivos de
la PR y, si alguno está en una ruta protegida, falla el paso con `ci_config_changed` aunque el CI
saliera en verde. Si cambia la lista de rutas en los workflows, cambiarla también en
`src/factory/worker/ci_guard.py` de la fábrica.
Límite conocido de la CLI 1.32.0: cuando falla el Job, `bundle run` devuelve el `StateMessage` del run; la excepción de la tarea puede seguir sin verse en ese log. [Código oficial](https://github.com/databricks/cli/blob/v1.32.0/bundle/run/jobs.go) (consulta 2026-12-23).

**Contratos 0.2 en DEV.** En `deploy-dev.yml`, la entrada `dossier_schema` elige los jobs: vacía corre
`deploy` (0.1); con valor corren los de 0.2, que trabajan sobre el expediente `alderaan.<dossier_schema>`.

| Job | Environment | Qué hace |
|---|---|---|
| `load_1` | `dev-loader` | Carga la entrada, el primer archivo y toda la respuesta esperada |
| `deploy_run` | `dev` | Despliega y ejecuta; con un solo lote, también verifica |
| `load_2` | `dev-loader` | Con dos lotes, sube el segundo archivo |
| `run_2` | `dev` | Con dos lotes, ejecuta otra vez y verifica |
| `evidence` | Ninguno | Une los fragmentos y publica la evidencia, también si algo falló |

- `load_acceptance_dataset.py` solo carga los contratos aprobados: compara los del commit con los de
  `contracts_commit_sha`, el merge de la PR 1, y anota su huella en `load__manifest`. Una carga terminada
  no se repite, y un expediente con otra huella no se reescribe (`dataset_conflict`).
- El cargador y sus dependencias salen de la rama por defecto. El commit despachado se descarga en `approved/`
  y solo aporta contratos y escenarios. Antes de abrir la sesión se comprueba quién despachó y que los dos
  commits son merges de las PR `proposal/…` y `product/…` de la unidad.
- `evidence` solo publica `completed` si tiene todas las cargas del expediente; si no, `data_precondition_failed`.
- Despliegue lee las entradas `in__`, pero no la respuesta esperada `exp__`.
- Si al empezar `deploy_run` falta el expediente, el run falla con `data_precondition_failed` sin desplegar.
- El Job se lanza con `jobs run-now` y se espera con `jobs get-run`, 720 s como máximo por corrida y
  reservando margen en los 30 minutos del runner para verificar y publicar la evidencia; cada orden de
  la CLI y cada pausa se limitan al tiempo restante. Prioriza `status.termination_details.code` y
  reconoce `state.result_state` (incluido `TIMEDOUT`) cuando falta `status`. Si es `incremental_merge`,
  corre dos veces.
- El fragmento `deployment` se escribe también si el Job falla o vence el plazo, conservando el último
  detalle por tarea.
- Cada salida se compara con su respuesta esperada: primero columnas, tipos y nulidad; después, filas.
  Si Databricks cae a mitad de la verificación, se emiten las salidas ya calculadas y se conserva
  `databricks_unavailable`.
- El lector y despliegue necesitan `USE CATALOG` en `alderaan`; el resto lo concede el cargador.

**Contratos 0.2 en CERTI.** `promote-certi.yml` tiene dos jobs:
- `check_contract` comprueba el contrato del commit sin Environment ni credenciales. Si falla, `deploy` no
  empieza y no se pide la aprobación.
- `deploy` despliega el commit aprobado y ejecuta el Job una vez sobre las tablas reales. Después comprueba
  cada salida contra su contrato: columnas, tipos, nulidad, clave sin repetir y obligatorias sin nulos.
  No usa expediente ni respuesta esperada.

Fuentes oficiales de los contratos 0.2, consultadas el 2026-12-24:
- `jobs run-now` y `jobs get-run`: https://learn.microsoft.com/en-us/azure/databricks/dev-tools/cli/reference/jobs-commands
- API de Jobs (`runs/get`): https://docs.databricks.com/api/jobs/v2/get-run
- `COPY INTO`: https://learn.microsoft.com/en-us/azure/databricks/sql/language-manual/delta-copy-into
- Archivos en volúmenes: https://learn.microsoft.com/en-us/azure/databricks/volumes/volume-files
- Permisos de volúmenes: https://learn.microsoft.com/en-us/azure/databricks/volumes/privileges
- `databricks fs`: https://learn.microsoft.com/en-us/azure/databricks/dev-tools/cli/reference/fs-commands
- Parámetros SQL: https://learn.microsoft.com/en-us/azure/databricks/sql/language-manual/sql-ref-parameter-marker
- OIDC de GitHub: https://learn.microsoft.com/en-us/azure/databricks/dev-tools/auth/provider-github

Consultadas el 2026-12-25:
- Claims y `sub` de OIDC: https://docs.github.com/en/actions/reference/security/oidc
- Ramas de un Environment: https://docs.github.com/en/actions/reference/workflows-and-actions/deployments-and-environments
- PR de un commit: https://docs.github.com/en/rest/commits/commits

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
- download-artifact v4.3.0: https://github.com/actions/download-artifact/releases/tag/v4.3.0 (consultado el 2026-12-24)
- setup-cli v1.32.0: https://github.com/databricks/setup-cli/releases/tag/v1.32.0 (consultado el 2026-12-23). La versión 0.267.0 no servía: rechaza la restricción `= 0.267.0` y su descarga de Terraform falla con «openpgp: key expired».
