# Investment Pipeline

Pipeline ETL desarrollado en Python para obtener precios diarios de acciones desde Alpha Vantage, transformarlos con pandas, validarlos y cargarlos en BigQuery o archivos CSV.

El proyecto demuestra integración con APIs REST, procesamiento de datos financieros, cargas incrementales, validación de calidad, Docker y preparación para ejecución batch en Google Cloud.

## Architecture

```mermaid
flowchart LR
	A[Alpha Vantage API] --> B[Extraction]
	B --> C[Raw JSON]
	B --> D[Transformation with pandas]
	D --> E[Incremental filtering]
	E --> F[Data validation]
	F --> G[Quality CSV files]
	F --> H[BigQuery]
	F --> I[Processed CSV]
```

El contenedor se inicia mediante:

```text
python -m src.main
```

La configuración concreta de Cloud Run Jobs, Artifact Registry y Cloud Scheduler no está declarada en archivos de infraestructura dentro de este repositorio.

## Project Overview

Para cada símbolo configurado, el pipeline:

1. Solicita datos diarios a Alpha Vantage.
2. Guarda la respuesta original como JSON.
3. Convierte la respuesta en un `DataFrame`.
4. Normaliza fechas y columnas numéricas.
5. Consulta en BigQuery la última fecha cargada para ese símbolo.
6. Filtra los registros ya cargados.
7. Ejecuta validaciones de estructura, nulos, duplicados, tipos y fechas.
8. Guarda archivos de calidad.
9. Consolida los registros válidos.
10. Carga los datos a BigQuery, CSV o ambos según `LOAD_TARGET`.

El caso de uso está orientado a construir una base de precios históricos para análisis de mercado e inversiones.

## Data Pipeline

### Configuration

`src/config.py` carga variables desde `.env` mediante `python-dotenv` y valida las variables mínimas de Alpha Vantage. Cuando `LOAD_TARGET` es `bigquery` o `all`, también valida `PROJECT_ID`, `DATASET_ID` y `TABLE_ID`.

### Data Extraction

`src/extract/alpha_vantage.py` define `AlphaVantageClient` y realiza una petición HTTP `GET` usando los parámetros:

```text
function
symbol
apikey
```

La respuesta debe contener `Time Series (Daily)`. También se procesan errores HTTP, mensajes de error de Alpha Vantage y respuestas inesperadas.

### Raw Data Storage

`src/load/raw_loader.py` conserva la respuesta original en:

```text
data/raw/<symbol>_raw.json
```

### Transformation

`src/transform/prices.py` transforma `Time Series (Daily)` en un `DataFrame`:

- Transpone la estructura JSON.
- Convierte el índice en `date`.
- Convierte `date` a datetime.
- Convierte precios y volumen a tipos numéricos.
- Añade `symbol` e `ingestion_date`.
- Ordena las columnas para la carga final.

Columnas resultantes:

```text
date, symbol, open, high, low, close, volume, ingestion_date
```

El timestamp de ingestión usa UTC con zona horaria.

### Incremental Loading

`src/incremental/incremental_loader.py` conserva únicamente registros cuya fecha sea posterior a la última fecha almacenada:

```text
date > last_loaded_date
```

La última fecha se obtiene por símbolo mediante `MAX(date)` en BigQuery. Si no existe una fecha previa, se conservan todos los registros obtenidos.

No existe una primary key ni una restricción unique declarada en BigQuery.

### Validation

`src/validation/validator.py` valida:

- Columnas requeridas.
- Valores nulos.
- Registros duplicados.
- Tipos numéricos.
- Tipo datetime de `date`.

Los duplicados se detectan y generan un warning, pero no se eliminan automáticamente. Los registros con valores nulos se separan en `valid_df` y `rejected_df`.

### Quality Outputs

Los archivos se guardan en `data/quality/`:

```text
valid_records.csv
rejected_records.csv
quality_report.json
```

El reporte contiene `execution_time`, `total_records`, `valid_records`, `rejected_records` y `success_rate`.

### Final Load

`src/load/load_manager.py` soporta tres destinos:

| `LOAD_TARGET` | Comportamiento |
|---|---|
| `csv` | Guarda `data/processed/stock_prices.csv` |
| `bigquery` | Carga los registros en BigQuery |
| `all` | Guarda CSV y carga BigQuery |

## Business / Data Logic

### Symbols and Dates

`SYMBOLS` se separa por comas, elimina espacios y convierte cada símbolo a mayúsculas.

Alpha Vantage devuelve observaciones para días con datos de mercado. El pipeline no implementa un calendario bursátil específico para días sin mercado.

Las fechas se convierten a datetime con pandas y se comparan con la fecha máxima almacenada por símbolo.

### Repeated Executions

En ejecuciones posteriores, los registros con fecha menor o igual a la última fecha almacenada se descartan.

Si la consulta de BigQuery falla, `get_last_loaded_date` registra el error y devuelve `None`. En ese escenario el pipeline puede interpretar la ejecución como una carga inicial.

### API Rate Limits

`src/extract/retry.py` reintenta `RateLimitException` hasta tres veces, esperando dos segundos entre intentos. Además, `main.py` espera un segundo después de procesar cada símbolo correctamente.

## Data Model

### BigQuery Schema

| Column | BigQuery Type | Description | Source |
|---|---|---|---|
| `date` | `DATE` | Fecha de negociación | Alpha Vantage |
| `symbol` | `STRING` | Símbolo de la acción | `SYMBOLS` |
| `open` | `FLOAT` | Precio de apertura | Alpha Vantage |
| `high` | `FLOAT` | Precio máximo del día | Alpha Vantage |
| `low` | `FLOAT` | Precio mínimo del día | Alpha Vantage |
| `close` | `FLOAT` | Precio de cierre | Alpha Vantage |
| `volume` | `INTEGER` | Volumen negociado | Alpha Vantage |
| `ingestion_date` | `TIMESTAMP` | Momento de procesamiento | Pipeline |

El identificador de la tabla se construye como:

```text
PROJECT_ID.DATASET_ID.TABLE_ID
```

La tabla se configura con:

- Particionamiento diario por `date`.
- Clustering por `symbol`.
- `WRITE_DISPOSITION` configurable, con valor predeterminado `WRITE_APPEND`.

No se define una primary key ni una unique constraint. La combinación lógica esperada para una observación es `symbol + date`, pero no está declarada como restricción.

## API Integration

El proveedor utilizado es Alpha Vantage. El endpoint se obtiene de `BASE_URL` y la función de consulta de `FUNCTION`, normalmente compatible con series diarias.

La autenticación utiliza `ALPHA_VANTAGE_API_KEY`, que nunca debe publicarse.

La respuesta esperada contiene:

```text
Time Series (Daily)
```

Cada observación contiene valores equivalentes a `open`, `high`, `low`, `close` y `volume`.

## Google Cloud Architecture

### BigQuery

BigQuery es el destino analítico implementado en el código. El cargador:

1. Crea un cliente mediante `bigquery.Client(project=PROJECT_ID)`.
2. Verifica o crea el dataset.
3. Verifica o crea la tabla.
4. Consulta la última fecha por símbolo.
5. Carga el `DataFrame` con `load_table_from_dataframe`.

La autenticación se basa en Application Default Credentials. En Cloud Run se espera utilizar la Service Account asignada al entorno, sin copiar un JSON dentro de la imagen.

### Cloud Run

El Dockerfile es compatible con un proceso batch como Cloud Run Jobs, pero el repositorio no contiene una definición declarativa del Job, región, recursos o Service Account.

### Artifact Registry

No existe configuración de Artifact Registry dentro del repositorio. La publicación de imágenes debe configurarse externamente.

### Cloud Scheduler

No existe una configuración verificable de Cloud Scheduler. No se pueden confirmar desde este repositorio la frecuencia, timezone, endpoint, método HTTP o autenticación.

### Cloud Storage

Cloud Storage no se utiliza en el código.

## Docker

El `Dockerfile` utiliza `python:3.12-slim`, define `/app` como directorio de trabajo, instala `requirements.txt`, copia el proyecto y ejecuta:

```dockerfile
CMD ["python", "-m", "src.main"]
```

No se expone ningún puerto porque se trata de un proceso batch.

Construcción:

```powershell
docker build -t investment-pipeline .
```

Ejecución local con un JSON montado externamente:

```powershell
docker run --rm --env-file .env --mount "type=bind,source=$((Get-Location).Path)\credentials\service_account.json,target=/run/secrets/gcp-key.json,readonly" --env GOOGLE_APPLICATION_CREDENTIALS=/run/secrets/gcp-key.json investment-pipeline
```

`.dockerignore` excluye `.env`, archivos `.env.*`, `credentials/`, JSON, datos generados y entornos virtuales.

## Configuration

| Variable | Required | Description |
|---|---:|---|
| `ALPHA_VANTAGE_API_KEY` | Sí | Credencial de Alpha Vantage |
| `BASE_URL` | Sí | URL del endpoint de Alpha Vantage |
| `FUNCTION` | Sí | Función de consulta de Alpha Vantage |
| `SYMBOLS` | Sí | Símbolos separados por comas |
| `PROJECT_NAME` | No | Nombre lógico del proyecto |
| `ENVIRONMENT` | No | Entorno de ejecución |
| `LOAD_TARGET` | No | `csv`, `bigquery` o `all`; predeterminado `csv` |
| `BQ_LOCATION` | No | Ubicación de BigQuery; predeterminada `US` |
| `PROJECT_ID` | Condicional | Proyecto de Google Cloud |
| `DATASET_ID` | Condicional | Dataset de BigQuery |
| `TABLE_ID` | Condicional | Tabla de BigQuery |
| `WRITE_DISPOSITION` | No | Estrategia de escritura; predeterminada `WRITE_APPEND` |

`PROJECT_ID`, `DATASET_ID` y `TABLE_ID` son obligatorias cuando `LOAD_TARGET` es `bigquery` o `all`.

Ejemplo sin valores reales:

```env
ALPHA_VANTAGE_API_KEY=
BASE_URL=
FUNCTION=
SYMBOLS=
PROJECT_NAME=
ENVIRONMENT=
LOAD_TARGET=
BQ_LOCATION=
PROJECT_ID=
DATASET_ID=
TABLE_ID=
WRITE_DISPOSITION=
```

El archivo `.env.example` debe mantenerse alineado con los nombres que realmente consume `src/config.py`.

## Local Development

### Prerequisites

- Python 3.12.
- Docker, si se ejecutará en contenedor.
- API key de Alpha Vantage.
- Acceso a BigQuery si se utiliza `LOAD_TARGET=bigquery` o `all`.
- Application Default Credentials o un archivo de credenciales montado externamente.

### Virtual Environment

Windows PowerShell:

```powershell
python -m venv venv
.\venv\Scripts\Activate.ps1
```

Linux/macOS:

```bash
python3 -m venv venv
source venv/bin/activate
```

### Install Dependencies

```powershell
pip install -r requirements.txt
```

### Environment Variables

Crea `.env` en la raíz del proyecto. No lo publiques en GitHub.

Para usar credenciales locales mediante un archivo externo:

```powershell
$env:GOOGLE_APPLICATION_CREDENTIALS = "C:\path\to\service_account.json"
```

El JSON debe permanecer fuera del repositorio y fuera de la imagen Docker.

### Run

El entry point real es:

```powershell
python -m src.main
```

## Deployment

El repositorio contiene el Dockerfile necesario para empaquetar la aplicación.

### Build

```powershell
docker build -t investment-pipeline .
```

### Tag and Push

El nombre concreto del registro no está declarado en el repositorio. La estructura general es:

```powershell
docker tag investment-pipeline <REGION>-docker.pkg.dev/<PROJECT_ID>/<REPOSITORY>/investment-pipeline:latest
docker push <REGION>-docker.pkg.dev/<PROJECT_ID>/<REPOSITORY>/investment-pipeline:latest
```

### Cloud Run Job

La definición concreta del Job no está en el repositorio. Un comando genérico de actualización es:

```powershell
gcloud run jobs update <JOB_NAME> --image=<IMAGE_URI> --region=<REGION> --service-account=<SERVICE_ACCOUNT_EMAIL>
```

Las variables de entorno deben configurarse en el Job sin incluir secretos en la imagen.

### Execute and Logs

```powershell
gcloud run jobs execute <JOB_NAME> --region=<REGION> --wait
```

```powershell
gcloud logging read "resource.type=cloud_run_job AND resource.labels.job_name=<JOB_NAME>" --project=<PROJECT_ID> --limit=50 --order=desc
```

Los nombres concretos del Job, proyecto y región deben sustituirse por la configuración real del entorno.

## Scheduling

No existe una implementación verificable de scheduling en el repositorio.

No pueden confirmarse desde los archivos actuales:

- Frecuencia.
- Timezone.
- Endpoint.
- Método de ejecución.
- Service Account.
- Permisos.

Cloud Scheduler puede añadirse posteriormente para ejecutar el Job, pero no debe considerarse una funcionalidad implementada en este código.

## Error Handling & Reliability

Implementado:

- `raise_for_status()` para errores HTTP.
- Detección de mensajes de error de Alpha Vantage.
- Reintentos para límites de API.
- Creación automática de dataset y tabla ante `NotFound`.
- Logging de errores y tracebacks.
- Contador de símbolos procesados correctamente y con error.

No implementado:

- Backoff exponencial.
- Reintentos generales para errores HTTP.
- Circuit breaker.
- Alertas.
- Métricas.
- Recuperación transaccional de cargas parciales.

Un error consultando la última fecha en BigQuery se registra y devuelve `None`, por lo que puede provocar una carga inicial repetida.

## Data Quality

Controles implementados:

- Columnas requeridas.
- Valores nulos.
- Duplicados.
- Tipos numéricos.
- Tipo datetime de `date`.
- Separación de válidos y rechazados.
- Archivos CSV de calidad.
- Reporte JSON.

No se implementan actualmente:

- Eliminación automática de duplicados.
- Validación de precios positivos.
- Validación de relaciones entre `low`, `high`, `open` y `close`.
- Validación de volumen no negativo.
- Restricciones de unicidad en BigQuery.
- Validación de continuidad temporal.

## Security

Prácticas observables:

- Configuración mediante variables de entorno.
- `.gitignore` excluye `.env`, `credentials/` y archivos JSON.
- `.dockerignore` excluye secretos y datos generados.
- Las credenciales locales pueden montarse fuera de la imagen.
- BigQuery utiliza Application Default Credentials.

No se deben publicar API keys, tokens, archivos JSON de Service Account ni valores reales de `.env`.

Si un secreto fue incluido previamente en Git o en una imagen, debe revocarse y reemplazarse; eliminarlo del archivo actual no elimina su presencia del historial.

Para producción se recomienda utilizar Secret Manager y una Service Account con privilegios mínimos.

## Observability

`src/utils/logger.py` configura logging con nivel `INFO` y formato:

```text
timestamp | level | message
```

Se registran el inicio y final del pipeline, símbolos procesados, intentos de extracción, límites de API, cantidades de registros, resultados de validación, creación de recursos BigQuery, filas cargadas y excepciones.

No existe configuración propia de métricas, alertas o dashboards dentro del repositorio.

## Project Structure

```text
Investment_pipeline/
├── .dockerignore
├── .env.example
├── .gitignore
├── Dockerfile
├── README.md
├── requirements.txt
├── src/
│   ├── config.py
│   ├── exceptions.py
│   ├── main.py
│   ├── extract/
│   │   ├── alpha_vantage.py
│   │   └── retry.py
│   ├── incremental/
│   │   └── incremental_loader.py
│   ├── load/
│   │   ├── bigquery_loader.py
│   │   ├── csv_loader.py
│   │   ├── load_manager.py
│   │   └── raw_loader.py
│   ├── quality/
│   │   ├── __init__.py
│   │   └── quality_report.py
│   ├── transform/
│   │   └── prices.py
│   ├── utils/
│   │   └── logger.py
│   └── validation/
│       ├── __init__.py
│       └── validator.py
└── test/
```

El directorio `test/` existe, pero no contiene pruebas implementadas verificables.

## Example Output

Ejemplo de estructura de un registro procesado:

```text
date: 2026-07-28
symbol: AAPL
open: 340.03
high: 342.89
low: 335.60
close: 340.08
volume: 51859042
ingestion_date: 2026-07-29T06:39:29+00:00
```

## Technologies

- Python 3.12.
- pandas.
- requests.
- python-dotenv.
- Alpha Vantage API.
- Google Cloud BigQuery.
- Application Default Credentials.
- Docker.
- JSON y CSV.
- SQL parametrizado para consultas BigQuery.

Cloud Run Jobs, Artifact Registry y Cloud Scheduler no están representados mediante archivos de infraestructura en este repositorio.

## Future Improvements

Estas mejoras no forman parte de la implementación actual:

- Añadir pruebas unitarias y de integración.
- Alinear `.env.example` con `ALPHA_VANTAGE_API_KEY`, que es el nombre consumido por el código.
- Evitar inicializar BigQuery cuando el destino es únicamente CSV.
- Añadir una clave lógica `symbol + date` y deduplicación explícita.
- Corregir el cálculo del reporte para incluir registros rechazados reales.
- Sustituir `datetime.utcnow()` restante en `quality_report.py` por un datetime UTC con zona horaria.
- Añadir backoff exponencial y reintentos para errores HTTP transitorios.
- Añadir validaciones financieras de rangos y valores negativos.
- Añadir configuración declarativa para Cloud Run, IAM y Scheduler.
- Utilizar Secret Manager.
- Incorporar CI/CD, métricas y alertas.
- Utilizar Terraform para infraestructura reproducible.

## Portfolio Value

El proyecto demuestra capacidades prácticas en:

- Integración con una API REST financiera.
- Construcción de un pipeline ETL en Python.
- Transformación de JSON a estructuras tabulares.
- Procesamiento con pandas.
- Cargas incrementales por fecha.
- Validación de calidad de datos.
- Generación de archivos de auditoría.
- Modelado de tablas en BigQuery.
- Particionamiento y clustering.
- Uso de Application Default Credentials.
- Empaquetado de aplicaciones batch con Docker.
- Separación entre código, configuración, secretos y datos generados.

Estas capacidades son relevantes para posiciones de Data Analyst, Data Engineer, Analytics Engineer y Cloud Data. El repositorio no demuestra actualmente CI/CD, infraestructura como código, monitoreo avanzado ni automatización verificable con Cloud Scheduler.