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

---

## Financial News Ingestion Pipeline

A partir de esta actualización, el repositorio incluye un pipeline **independiente** para ingesta histórica e incremental de noticias financieras en BigQuery (`investment_data.financial_news`), diseñado para convivir sin fricción con el pipeline existente de `stock_prices` y preparar el consumo futuro desde `investment-ai-lab`.

### News Architecture

```mermaid
flowchart LR
    S[Cloud Scheduler<br/>15 20 * * * America/Bogota] --> J[Cloud Run Job<br/>financial-news-ingestion]
    J --> R[Yahoo Finance RSS<br/>?s=TICKER]
    R --> N[Normalizer & Ticker Resolver<br/>UTC + Canonical URL + SHA-256]
    N --> V[NewsValidator & Deduplication<br/>news_id + symbol]
    V --> ST[Staging Table<br/>TTL 1h]
    ST --> M[BigQuery MERGE<br/>investment_data.financial_news]
```

Entry point:

```text
python -m src.news_main
```

### Provider Selection & Justification

1. **Alpha Vantage `NEWS_SENTIMENT` (evaluado y descartado para v1):** se validó directamente con la API key existente y respondió `"This is a premium endpoint. You may subscribe to any of the premium plans..."`. No se adquirieron suscripciones.
2. **Yahoo Finance RSS (`yahoo_finance_rss`, seleccionado):** gratuito, sin API key, sin tarjeta de crédito, devuelve URLs directas a los medios originales (a diferencia de los redirects ofuscados de Google News RSS), `guid` único por artículo, fechas RFC-2822 en UTC y resúmenes cortos seguros para indexación/RAG.

**Limitaciones conocidas de `yahoo_finance_rss`:**
- Cada consulta devuelve únicamente la ventana reciente (~15–20 titulares por símbolo); no admite rango histórico por query string. La ejecución diaria va acumulando el histórico en BigQuery.
- No incluye puntuación de sentimiento nativa (`sentiment` y `sentiment_label` se almacenan como `NULL` para futuro enriquecimiento desde `investment-ai-lab` u otro proveedor).
- Es un feed público no contractual; el cliente aplica `User-Agent`, timeout, delay entre símbolos y reintentos con backoff exponencial ante HTTP 429/5xx.
- No almacena artículos completos protegidos por copyright (solo metadatos, enlace canónico y resumen breve).

### BigQuery Schema (`portfolio-camilo-alegre.investment_data.financial_news`)

- **Ubicación:** `us-central1`
- **Particionamiento:** `DAY` por `published_at`
- **Clustering:** `symbol`, `provider`
- **Grano lógico:** una fila por `(news_id, symbol)` para optimizar consultas por ticker sin perder identidad multi-ticker.

| Campo | Tipo | Modo | Descripción |
|---|---|---|---|
| `news_id` | `STRING` | `REQUIRED` | Hash SHA-256 determinístico (`provider + source_article_id`, o fallback `url + title + published_at`) |
| `provider` | `STRING` | `REQUIRED` | Proveedor (`yahoo_finance_rss`) |
| `source_article_id` | `STRING` | `NULLABLE` | Identificador original del proveedor (`guid`) |
| `symbol` | `STRING` | `REQUIRED` | Ticker asociado |
| `title` | `STRING` | `REQUIRED` | Titular normalizado |
| `summary` | `STRING` | `NULLABLE` | Resumen breve limpio de HTML |
| `source` | `STRING` | `NULLABLE` | Medio o dominio canónico |
| `url` | `STRING` | `REQUIRED` | URL canónica sin parámetros de tracking |
| `published_at` | `TIMESTAMP` | `REQUIRED` | Fecha/hora de publicación en UTC |
| `category` | `STRING` | `NULLABLE` | Categoría opcional |
| `language` | `STRING` | `NULLABLE` | Código ISO de idioma (ej. `en`) |
| `sentiment` | `FLOAT64` | `NULLABLE` | Puntuación opcional de sentimiento |
| `sentiment_label` | `STRING` | `NULLABLE` | Etiqueta opcional de sentimiento |
| `ingestion_date` | `DATE` | `REQUIRED` | Fecha UTC de ingesta |
| `ingested_at` | `TIMESTAMP` | `REQUIRED` | Timestamp UTC de ingesta |

### Incremental Strategy & Deduplication

- **Checkpoint por símbolo:** consulta `MAX(published_at)` en BigQuery filtrando por `symbol` y `provider`.
- **Ventana de solapamiento (`NEWS_OVERLAP_MINUTES=120`):** resta 2 horas al último `published_at` para capturar publicaciones tardías sin perder registros.
- **Deduplicación en batch:** elimina duplicados por `(news_id, symbol)` conservando el registro con el resumen más completo.
- **Upsert idempotente (`MERGE`):** carga el batch en una tabla staging temporal (`TTL = 1 hora`), ejecuta `MERGE` por `(news_id, symbol)` insertando solo registros nuevos y actualizando únicamente si cambió contenido relevante, y elimina la tabla staging en `finally`.
- Reejecutar la misma ventana no genera duplicados.

### News Environment Variables

| Variable | Default | Descripción |
|---|---|---|
| `NEWS_PROVIDER` | `yahoo_finance_rss` | Proveedor de noticias |
| `NEWS_SYMBOLS` | `SYMBOLS` / 8 tickers | Tickers separados por coma |
| `NEWS_LOOKBACK_DAYS` | `7` | Ventana inicial en días cuando no hay checkpoint |
| `NEWS_OVERLAP_MINUTES` | `120` | Solapamiento incremental en minutos |
| `NEWS_MAX_RESULTS` | `50` | Límite de artículos por símbolo |
| `NEWS_BATCH_SIZE` | `200` | Tamaño de lote para BigQuery |
| `NEWS_REQUEST_TIMEOUT` | `15` | Timeout HTTP en segundos |
| `NEWS_RATE_LIMIT_DELAY` | `0.5` | Pausa entre símbolos en segundos |
| `NEWS_START_DATE` / `NEWS_END_DATE` | `None` | Rango ISO opcional para backfill/reejecución |
| `GCP_PROJECT_ID` | `PROJECT_ID` | Proyecto GCP |
| `BIGQUERY_DATASET` | `investment_data` | Dataset BigQuery |
| `BIGQUERY_NEWS_TABLE` | `financial_news` | Tabla destino |
| `BQ_LOCATION` | `us-central1` | Región BigQuery (autoajustada al dataset real) |
| `NEWS_LOAD_TARGET` | `bigquery` | `bigquery`, `csv`, `all` o `none` |

### Local Execution & Tests

```powershell
# Tests unitarios (sin llamadas externas)
.\venv\Scripts\python.exe -m unittest test.test_news_pipeline -v

# Test de integración real (Yahoo Finance RSS + BigQuery + idempotencia)
.\venv\Scripts\python.exe -m test.test_news_integration

# Ejecución local en modo dry-run
.\venv\Scripts\python.exe -m src.news_main --symbols NVDA,AAPL --dry-run

# Ejecución local cargando a BigQuery
.\venv\Scripts\python.exe -m src.news_main
```

### Docker (`Dockerfile.news`)

```powershell
# Construir imagen (usuario no root appuser, sin .env ni credenciales)
docker build -f Dockerfile.news -t us-central1-docker.pkg.dev/portfolio-camilo-alegre/investment-pipeline/financial-news-ingestion:v1.0.0 .

# Probar localmente en modo dry-run
docker run --rm -e NEWS_SYMBOLS=NVDA,MSFT -e NEWS_MAX_RESULTS=5 us-central1-docker.pkg.dev/portfolio-camilo-alegre/investment-pipeline/financial-news-ingestion:v1.0.0 python -m src.news_main --dry-run --load-target none

# Publicar en Artifact Registry
docker push us-central1-docker.pkg.dev/portfolio-camilo-alegre/investment-pipeline/financial-news-ingestion:v1.0.0
```

### GCP Deployment

- **Artifact Registry:** `us-central1-docker.pkg.dev/portfolio-camilo-alegre/investment-pipeline/financial-news-ingestion:v1.0.0`
- **Cloud Run Job:** `financial-news-ingestion` (`us-central1`, `1 vCPU`, `512Mi`, timeout `600s`, retries `2`)
- **Service Account del Job:** `financial-news-sa@portfolio-camilo-alegre.iam.gserviceaccount.com`
  - `roles/bigquery.jobUser` (proyecto)
  - `WRITER` únicamente sobre el dataset `investment_data`
- **Cloud Scheduler:** `financial-news-daily-815pm` (`us-central1`, `15 20 * * *`, `America/Bogota`)
  - Autenticación OAuth usando `cloud-scheduler-invoker@portfolio-camilo-alegre.iam.gserviceaccount.com`
  - Permiso `roles/run.invoker` exclusivamente sobre el Job `financial-news-ingestion`
- **Secret Manager:** no requerido para `yahoo_finance_rss` (feed público sin API key). No se almacenaron secretos en código, Git ni Docker.

```powershell
# Ejecutar manualmente el Cloud Run Job
gcloud run jobs execute financial-news-ingestion --region=us-central1 --project=portfolio-camilo-alegre --wait

# Ver logs estructurados
gcloud logging read "resource.type=cloud_run_job AND resource.labels.job_name=financial-news-ingestion" --project=portfolio-camilo-alegre --limit=20 --order=desc

# Disparar manualmente el Scheduler
gcloud scheduler jobs run financial-news-daily-815pm --location=us-central1 --project=portfolio-camilo-alegre
```

### Structured Observability

Cada ejecución emite eventos JSON (`news_ingestion_started` y `news_ingestion_completed`) a `stdout` con: `execution_id`, `provider`, `symbols`, `window_start`, `window_end`, `fetched`, `filtered_out_window`, `valid`, `rejected`, `duplicates`, `inserted`, `updated`, `duration_seconds`, `errors` y `status`.

### Cost Estimate

- **Yahoo Finance RSS:** \$0/mes.
- **BigQuery:** dentro del free tier (10 GB almacenamiento / 1 TB consultas mensuales; < 1 MB/mes estimado).
- **Cloud Run Jobs:** ~20–30 s/día con 1 vCPU / 512Mi (~15 min/mes) → dentro del free tier de Cloud Run Jobs.
- **Cloud Scheduler:** 1 job adicional (free tier incluye 3 jobs/mes en la cuenta) → \$0/mes si no se excede el cupo.
- **Artifact Registry:** reutiliza el repositorio `investment-pipeline` existente (tarifa mínima por almacenamiento si supera 0.5 GB gratuitos).

### Validation SQL Queries

**Noticias recientes por ticker**
```sql
SELECT *
FROM `portfolio-camilo-alegre.investment_data.financial_news`
WHERE symbol = 'NVDA'
ORDER BY published_at DESC
LIMIT 20;
```

**Noticias dentro de un rango de fechas**
```sql
SELECT *
FROM `portfolio-camilo-alegre.investment_data.financial_news`
WHERE symbol = 'NVDA'
  AND DATE(published_at) BETWEEN '2026-12-01' AND '2026-12-30'
ORDER BY published_at DESC;
```

**Volumen de noticias por día**
```sql
SELECT
    symbol,
    DATE(published_at) AS publication_date,
    COUNT(*) AS news_count
FROM `portfolio-camilo-alegre.investment_data.financial_news`
GROUP BY symbol, publication_date
ORDER BY publication_date DESC;
```

### Troubleshooting

- **BigQuery 404 Dataset not found in location US:** el dataset `investment_data` vive en `us-central1`. `BigQueryNewsRepository` auto-ajusta `self.location` al location real del dataset.
- **HTTP 429 / Timeout del proveedor:** aumentar `NEWS_RATE_LIMIT_DELAY` o `NEWS_RETRY_BACKOFF_SECONDS`.
- **Registros no insertados en reejecución:** comportamiento esperado por diseño idempotente (`MERGE` sobre `(news_id, symbol)`).

---

## Financial News Title Translation Pipeline (`financial-news-translation`)

Proceso batch **independiente** encargado exclusivamente de traducir al español (`es`) el campo `title` de artículos únicos (`news_id`) en `investment_data.financial_news`, manteniendo intactos los títulos originales y sin traducir resúmenes.

### Translation Architecture

```mermaid
flowchart LR
    S[Cloud Scheduler<br/>30 20 * * * America/Bogota<br/>Pendiente de habilitar API] --> J[Cloud Run Job<br/>financial-news-translation]
    J --> N[BigQuery: financial_news<br/>SELECT DISTINCT news_id]
    J --> Q[BigQuery: translation_usage_monthly<br/>Reserva atómica transaccional]
    J --> T[Google Cloud Translation v3 NMT<br/>Sin LLM / Sin Gemini]
    T --> V[Translation Validator<br/>Tickers + cifras + HTML + vacíos]
    V --> W[BigQuery MERGE<br/>financial_news_translations]
```

Entry point:

```text
python -m src.translation_main
```

### Provider, Free Tier & Strict Cost Control

- **Proveedor:** Google Cloud Translation v3 estándar (**NMT**), invocando `POST https://translation.googleapis.com/v3/projects/{project}/locations/global:translateText` con `mimeType: "text/plain"`. **No utiliza LLM ni Gemini API.**
- **Cuota gratuita publicada:** primeros **500.000 caracteres/mes** para NMT (aplicados como crédito mensual estándar de US\$10). Referencia: https://cloud.google.com/products/translate/pricing
- **Límite operativo interno:** `TRANSLATION_MONTHLY_CHAR_LIMIT=450000` (margen de seguridad de 50.000 caracteres bajo la cuota gratuita). La configuración rechaza cualquier valor superior a `TRANSLATION_FREE_TIER_LIMIT` (500.000).
- **Safety gate:** `TRANSLATION_ENABLED` tiene valor predeterminado `false`. No realiza llamadas externas hasta habilitar explícitamente `translate.googleapis.com` y fijar `TRANSLATION_ENABLED=true`.
- **Contabilización persistente y resistente a concurrencia:** antes de cada llamada API, `BigQueryTranslationRepository.reserve_chars()` ejecuta una transacción BigQuery (`BEGIN TRANSACTION ... UPDATE ... COMMIT TRANSACTION`) sobre `translation_usage_monthly`:
  - Verifica atómicamente `chars_used + chars_reserved + char_count <= LEAST(chars_limit, @chars_limit)`.
  - Si se alcanza el límite, detiene el proceso (`STOPPED_QUOTA_LIMIT`), deja los artículos restantes pendientes y reanuda automáticamente en el siguiente período mensual `YYYY-MM` (UTC).
  - En errores ambiguos (timeout / HTTP 5xx), contabiliza conservadoramente los caracteres como consumidos para nunca subestimar el gasto.
  - En errores previos al procesamiento (HTTP 403 API deshabilitada, 400, etc.), libera la reserva sin cargarla a `chars_used`.

### BigQuery Tables

**1. `portfolio-camilo-alegre.investment_data.financial_news_translations`** (clave lógica única `news_id`, clustering por `translation_status, news_id`):

| Campo | Tipo | Modo | Descripción |
|---|---|---|---|
| `news_id` | `STRING` | `REQUIRED` | ID único del artículo (clave lógica sin duplicar por ticker) |
| `title_es` | `STRING` | `NULLABLE` | Título traducido al español (o original si `skipped` por estar en `es`) |
| `translation_status` | `STRING` | `REQUIRED` | `pending`, `translated`, `skipped` o `failed` |
| `translation_provider` | `STRING` | `NULLABLE` | `google_cloud_translate_nmt` |
| `source_language` | `STRING` | `NULLABLE` | Idioma detectado/declarado |
| `char_count` | `INT64` | `NULLABLE` | Caracteres contabilizados para este artículo |
| `billing_period` | `STRING` | `NULLABLE` | Período UTC `YYYY-MM` |
| `attempt_count` | `INT64` | `NULLABLE` | Número de intentos |
| `translated_at` | `TIMESTAMP` | `NULLABLE` | Momento UTC de traducción exitosa |
| `error_message` | `STRING` | `NULLABLE` | Motivo de error o de omisión (`skipped`) |
| `ingested_at` | `TIMESTAMP` | `NULLABLE` | Timestamp UTC de creación del registro |
| `updated_at` | `TIMESTAMP` | `REQUIRED` | Última actualización UTC |

**2. `portfolio-camilo-alegre.investment_data.translation_usage_monthly`** (ledger mensual persistente):

| Campo | Tipo | Modo | Descripción |
|---|---|---|---|
| `billing_period` | `STRING` | `REQUIRED` | Período mensual UTC `YYYY-MM` |
| `provider` | `STRING` | `REQUIRED` | Proveedor |
| `chars_used` | `INT64` | `REQUIRED` | Caracteres confirmados/conservadoramente consumidos |
| `chars_reserved` | `INT64` | `REQUIRED` | Caracteres reservados en vuelo |
| `chars_limit` | `INT64` | `REQUIRED` | Límite operativo aplicable |
| `requests_count` | `INT64` | `REQUIRED` | Total de solicitudes enviadas |
| `updated_at` | `TIMESTAMP` | `REQUIRED` | Última actualización UTC |

### Translation Environment Variables

| Variable | Default | Descripción |
|---|---|---|
| `TRANSLATION_ENABLED` | `false` | Safety gate obligatorio para habilitar llamadas reales |
| `TRANSLATION_PROVIDER` | `google_cloud_translate_nmt` | Proveedor (no admite LLM/Gemini) |
| `TRANSLATION_LOCATION` | `global` | Ubicación de Cloud Translation v3 |
| `TRANSLATION_TARGET_LANG` | `es` | Idioma destino |
| `TRANSLATION_MONTHLY_CHAR_LIMIT` | `450000` | Límite operativo mensual |
| `TRANSLATION_FREE_TIER_LIMIT` | `500000` | Cuota gratuita publicada |
| `TRANSLATION_BATCH_SIZE` | `50` | Tamaño de lote lógico |
| `TRANSLATION_MAX_ARTICLES_PER_RUN` | `500` | Máximo de artículos por ejecución |
| `TRANSLATION_MAX_RETRIES` | `3` | Reintentos por errores transitorios (429/5xx/timeout) |
| `TRANSLATION_MAX_FAILED_ATTEMPTS` | `3` | Máximo de reintentos automáticos por artículo fallido |
| `BIGQUERY_TRANSLATIONS_TABLE` | `financial_news_translations` | Tabla destino de traducciones |
| `BIGQUERY_TRANSLATION_USAGE_TABLE` | `translation_usage_monthly` | Tabla de control de cuota |

### Execution & Tests

```powershell
# Tests unitarios (sin llamadas reales ni cargos)
.\venv\Scripts\python.exe -m unittest test.test_translation_pipeline -v

# Dry-run contra BigQuery real (no llama a Cloud Translation)
.\venv\Scripts\python.exe -m src.translation_main --dry-run

# Test de integración real (OPT-IN explícito, requiere API habilitada)
$env:ALLOW_LIVE_TRANSLATION_TEST = "true"
$env:TRANSLATION_ENABLED = "true"
.\venv\Scripts\python.exe -m test.test_translation_integration
```

### Docker (`Dockerfile.translation`)

```powershell
docker build -f Dockerfile.translation -t us-central1-docker.pkg.dev/portfolio-camilo-alegre/investment-pipeline/financial-news-translation:v1.0.0 .

# Ejecución segura en dry-run
docker run --rm -e TRANSLATION_ENABLED=false -e GCP_PROJECT_ID=portfolio-camilo-alegre us-central1-docker.pkg.dev/portfolio-camilo-alegre/investment-pipeline/financial-news-translation:v1.0.0 python -m src.translation_main --dry-run
```

### Deployment & Recommended Schedule (Pendiente de habilitar `translate.googleapis.com`)

> La API `translate.googleapis.com` **no está habilitada** en `portfolio-camilo-alegre`. No se ha activado automáticamente para respetar la restricción de no habilitar APIs sin autorización explícita.

Una vez autorizado:
1. Habilitar `translate.googleapis.com`.
2. Crear Service Account dedicada (`financial-news-translator-sa`) con:
   - `roles/bigquery.jobUser` (proyecto)
   - `READER` en `financial_news` y `WRITER` en `financial_news_translations` / `translation_usage_monthly` (o `WRITER` en `investment_data`)
   - `roles/cloudtranslate.user` (proyecto)
3. Desplegar Cloud Run Job `financial-news-translation` en `us-central1` con `TRANSLATION_ENABLED=true`.
4. Configurar Cloud Scheduler `financial-news-translation-daily-830pm` con `schedule="30 20 * * *"` (`America/Bogota`, 15 min después de `financial-news-daily-815pm`).

### Validation SQL Query (Join Original + Translation)

```sql
SELECT
    n.news_id,
    n.symbol,
    n.title AS title_original,
    t.title_es,
    t.translation_status,
    n.published_at
FROM `portfolio-camilo-alegre.investment_data.financial_news` n
LEFT JOIN `portfolio-camilo-alegre.investment_data.financial_news_translations` t
    ON t.news_id = n.news_id
ORDER BY n.published_at DESC
LIMIT 20;
```