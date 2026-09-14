from google.cloud import bigquery
from google.api_core.exceptions import NotFound

from src.config import (
    BQ_LOCATION,
    PROJECT_ID,
    DATASET_ID,
    TABLE_ID,
    WRITE_DISPOSITION,
)

from src.utils.logger import logger




class BigQueryLoader:

    def __init__(self):
        self.client = bigquery.Client(project=PROJECT_ID)
        self.dataset_id = f"{PROJECT_ID}.{DATASET_ID}"
        self.table_id = (f"{PROJECT_ID}.{DATASET_ID}.{TABLE_ID}")

    def create_dataset_if_not_exists(self):

        try:

            self.client.get_dataset(self.dataset_id)
            logger.info(f"El dataset {self.dataset_id} ya existe.")

        except NotFound:

            logger.info(f"Creando dataset {self.dataset_id}...")
            dataset = bigquery.Dataset(self.dataset_id)
            dataset.location = BQ_LOCATION
            self.client.create_dataset(dataset)
            logger.info(f"Dataset {self.dataset_id} creado correctamente.")
    
    def get_schema(self):

        return [
            bigquery.SchemaField("date","DATE"),
            bigquery.SchemaField("symbol","STRING"),
            bigquery.SchemaField("open","FLOAT"),
            bigquery.SchemaField("high","FLOAT"),
            bigquery.SchemaField("low","FLOAT"),
            bigquery.SchemaField("close","FLOAT"),
            bigquery.SchemaField("volume","INTEGER"),
            bigquery.SchemaField("ingestion_date","TIMESTAMP")
        ]

    def create_table_if_not_exists(self):
        try:
            self.client.get_table(self.table_id)
            logger.info(f"La tabla {self.table_id} ya existe.")

        except NotFound:

            logger.info("Creando tabla...")
            table = bigquery.Table(
                self.table_id,
                schema=self.get_schema()
            )
            table.time_partitioning = bigquery.TimePartitioning(
                type_=bigquery.TimePartitioningType.DAY,
                field="date"
            )
            table.clustering_fields = ["symbol"]
            
            self.client.create_table(table)
            logger.info(f"Tabla creada: {self.table_id}")
            
    def get_last_loaded_date(self, symbol):
        self.create_dataset_if_not_exists()
        self.create_table_if_not_exists()
        
        query = f"""
            SELECT
                MAX(date) AS last_date
            FROM
                `{self.table_id}`
            WHERE
                symbol = @symbol
        """

        job_config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter(
                    "symbol",
                    "STRING",
                    symbol
                )
            ]
        )

        try:

            result = self.client.query(
                query,
                job_config=job_config
            ).result()
            row = next(result)
            if row.last_date is None:
                logger.info(f"No existen registros previos para {symbol}.")
                return None
            
            return row.last_date

        except Exception as e:
            logger.error(f"No fue posible obtener la última fecha para {symbol}: {e}")
            return None     
        
                

    def load(self, df):
        """
        Carga un DataFrame a BigQuery.
        Si la tabla no existe, la crea automáticamente.
        """
        # Verificar Dataset
        self.create_dataset_if_not_exists()
        
        # Verificar que exista la tabla
        self.create_table_if_not_exists()

        logger.info("Iniciando carga a BigQuery...")

        # Configuración del trabajo de carga
        job_config = bigquery.LoadJobConfig(
            schema=self.get_schema(),
            write_disposition=WRITE_DISPOSITION
        )

        # Ejecutar carga
        job = self.client.load_table_from_dataframe(
            df,
            self.table_id,
            job_config=job_config
        )

        # Esperar a que termine
        job.result()
        table = self.client.get_table(self.table_id)
        logger.info(f"Filas totales en la tabla: {table.num_rows}")

        logger.info(f"Se cargaron {job.output_rows} filas en BigQuery.")
        
         
