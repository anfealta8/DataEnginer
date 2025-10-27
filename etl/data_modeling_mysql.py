import polars as pl
import mysql.connector
from mysql.connector import Error
import logging
import os
import math # Necesario para la división por lotes

# --- CONFIGURACIÓN ---
DATABASE_NAME = "logs_warehouse"
PARQUET_PATH = './data/output/final_aggregated_logs.parquet' # Archivo de entrada consolidado
HOST = "192.168.39.116" # Asegúrate que esta IP/Host es correcta para tu MySQL
USER = "root" 
PASSWORD = "Claro2023" 
BATCH_SIZE = 100000 # Nuevo: Tamaño del lote para la carga de Fact_Log_Metrics

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

def get_db_connection(database=None):
    """Establece y devuelve la conexión a MySQL."""
    try:
        conn = mysql.connector.connect(
            host=HOST,
            user=USER,
            password=PASSWORD,
            database=database,
            charset='utf8mb4',
            collation='utf8mb4_unicode_ci'
        )
        return conn
    except Error as e:
        # Intenta conectar sin base de datos si falla la primera vez
        if database and e.errno == 1049: # Error 1049: Unknown database
             logging.warning(f"La base de datos '{database}' no existe. Intentando conectar sin base de datos para crearla.")
             return get_db_connection(database=None)
        logging.error(f"Error al conectar a MySQL: {e}")
        return None

def setup_database():
    """Crea la base de datos si no existe."""
    conn = get_db_connection()
    if conn is None:
        return False
        
    try:
        cursor = conn.cursor()
        cursor.execute(f"CREATE DATABASE IF NOT EXISTS {DATABASE_NAME} CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci")
        conn.commit()
        logging.info(f"Base de datos '{DATABASE_NAME}' asegurada/creada.")
        return True
    except Error as e:
        logging.error(f"Error al crear/asegurar la base de datos: {e}")
        return False
    finally:
        if conn and conn.is_connected():
            conn.close()

def create_star_schema(conn):
    """Crea las tablas de Dimensión y Hechos."""
    cursor = conn.cursor()

    # Dimensión de Tiempo (Log Time)
    dim_time_sql = f"""
    CREATE TABLE IF NOT EXISTS dim_log_time (
        log_hour DATETIME PRIMARY KEY,
        log_date DATE NOT NULL,
        hour_of_day TINYINT NOT NULL
    );
    """
    # Dimensión de Endpoint
    dim_endpoint_sql = f"""
    CREATE TABLE IF NOT EXISTS dim_endpoint (
        endpoint_id INT AUTO_INCREMENT PRIMARY KEY,
        endpoint_path VARCHAR(255) UNIQUE NOT NULL
    );
    """
    
    # Tabla de Hechos (Agregación de logs)
    fact_metrics_sql = f"""
    CREATE TABLE IF NOT EXISTS fact_log_metrics (
        metric_id BIGINT AUTO_INCREMENT PRIMARY KEY,
        log_hour DATETIME NOT NULL,
        endpoint_id INT NOT NULL,
        request_count INT NOT NULL,
        error_500_count INT NOT NULL,
        avg_response_time_ms DECIMAL(10, 3),
        
        FOREIGN KEY (log_hour) REFERENCES dim_log_time(log_hour),
        FOREIGN KEY (endpoint_id) REFERENCES dim_endpoint(endpoint_id)
    );
    """

    try:
        logging.info("Creando Dimensión de Tiempo...")
        cursor.execute(dim_time_sql)
        logging.info("Creando Dimensión de Endpoint...")
        cursor.execute(dim_endpoint_sql)
        logging.info("Creando Tabla de Hechos (Fact Metrics)...")
        cursor.execute(fact_metrics_sql)
        conn.commit()
        logging.info("Esquema Star creado exitosamente.")
    except Error as e:
        logging.error(f"Error al crear el esquema: {e}")

def load_data_to_star(conn, df_metrics: pl.DataFrame):
    """Carga los datos de Polars a las tablas Star de MySQL."""
    cursor = conn.cursor()

    try:
        # --- 1. Carga de Dim_Log_Time ---
        logging.info("Preparando datos para Dim_Log_Time...")
        df_time = df_metrics.select([
            pl.col('log_hour'),
            pl.col('log_hour').dt.date().alias('log_date'),
            pl.col('log_hour').dt.hour().alias('hour_of_day')
        ]).unique(subset=['log_hour']).sort('log_hour')
        
        logging.info(f"Cargando {df_time.height} filas únicas en dim_log_time...")
        time_data = df_time.rows()
        insert_time_query = """
        INSERT IGNORE INTO dim_log_time (log_hour, log_date, hour_of_day) 
        VALUES (%s, %s, %s)
        """
        cursor.executemany(insert_time_query, time_data)
        logging.info("Carga de Dim_Log_Time finalizada.")

        # --- 2. Carga de Dim_Endpoint ---
        logging.info("Preparando datos para Dim_Endpoint...")
        df_endpoint = df_metrics.select('endpoint').unique().sort('endpoint')
        endpoint_paths = df_endpoint.rows()
        
        logging.info(f"Cargando {df_endpoint.height} endpoints únicos en dim_endpoint...")
        insert_endpoint_query = """
        INSERT IGNORE INTO dim_endpoint (endpoint_path) 
        VALUES (%s)
        """
        cursor.executemany(insert_endpoint_query, endpoint_paths)
        conn.commit() # Asegurar que los endpoints se guarden antes del look-up
        logging.info("Carga de Dim_Endpoint finalizada.")
        
        # --- 3. Carga de Fact_Log_Metrics (CON BATCHING) ---
        logging.info("Preparando datos para Fact_Log_Metrics...")

        # Obtener mapeo de endpoint_path a endpoint_id desde MySQL (JOIN LOOKUP)
        cursor.execute("SELECT endpoint_path, endpoint_id FROM dim_endpoint")
        endpoint_map = {path: id for path, id in cursor.fetchall()}

        # Mapeo de Python puro para máxima compatibilidad (solución a problemas de Polars)
        endpoint_list = df_metrics['endpoint'].to_list()
        endpoint_id_list = [endpoint_map.get(endpoint) for endpoint in endpoint_list]
        
        # Insertar la nueva columna mapeada directamente
        df_fact = df_metrics.with_columns(
            pl.Series(name="endpoint_id", values=endpoint_id_list, dtype=pl.Int32)
        )
        
        # Seleccionar las columnas para la tabla de hechos y filtrar nulos
        df_fact = df_fact.select([
            pl.col('log_hour'),
            pl.col('endpoint_id'),
            pl.col('request_count'),
            pl.col('error_500_count'),
            pl.col('avg_response_time_ms'),
        ]).filter(pl.col('endpoint_id').is_not_null() & pl.col('log_hour').is_not_null())
            
        fact_data = df_fact.rows()
        
        total_rows = len(fact_data)
        if total_rows == 0:
            logging.warning("No se encontraron filas válidas para cargar en Fact_Log_Metrics después del filtro.")
            return

        # Lógica de carga por lotes (BATCHING)
        num_batches = math.ceil(total_rows / BATCH_SIZE)
        logging.info(f"Cargando {total_rows} filas en fact_log_metrics usando {num_batches} lotes de hasta {BATCH_SIZE} filas.")
        
        insert_fact_query = """
        INSERT INTO fact_log_metrics 
        (log_hour, endpoint_id, request_count, error_500_count, avg_response_time_ms) 
        VALUES (%s, %s, %s, %s, %s)
        """
        
        for i in range(num_batches):
            start = i * BATCH_SIZE
            end = min((i + 1) * BATCH_SIZE, total_rows)
            batch = fact_data[start:end]
            
            try:
                # Cargar el lote actual
                cursor.executemany(insert_fact_query, batch)
                conn.commit() # Commit después de cada lote
                logging.info(f"  -> Lote {i + 1}/{num_batches} ({len(batch)} filas) cargado exitosamente.")
                
            except Error as e:
                # Si un lote falla, hacer rollback solo del lote fallido y continuar (o romper si es crítico)
                conn.rollback() 
                logging.error(f"Error en Lote {i + 1}/{num_batches} ({len(batch)} filas). Deteniendo la carga de hechos: {e}")
                return # Detener la carga de hechos

        logging.info("Carga de Fact_Log_Metrics finalizada.")
        logging.info("Carga de datos al esquema Star completada exitosamente.")

    except Error as e:
        conn.rollback()
        logging.error(f"Error durante la carga de datos a Fact_Log_Metrics: {e}")
    except Exception as e:
        logging.error(f"Error inesperado durante el procesamiento de Polars/carga: {e}")

def main():
    if not os.path.exists(PARQUET_PATH):
        logging.error(f"Error: Archivo de logs consolidado no encontrado en {PARQUET_PATH}. Ejecute consolidate_logs.py primero.")
        return

    # 1. Preparar la Base de Datos
    if not setup_database():
        return

    # 2. Leer y Diagnosticar datos
    try:
        df_metrics = pl.read_parquet(PARQUET_PATH) 
    except Exception as e:
        logging.error(f"Error al leer el archivo Parquet: {e}")
        return

    # Diagnóstico para confirmar la corrección del ETL
    log_hour_nulls = df_metrics.filter(pl.col('log_hour').is_null()).height
    logging.info(f"\n--- Diagnóstico Parquet ---")
    logging.info(f"Filas totales en Parquet: {df_metrics.height}")
    logging.info(f"Nulos en 'log_hour': {log_hour_nulls}")
    logging.info(f"---------------------------\n")

    if log_hour_nulls > 0:
        logging.error(f"ADVERTENCIA: Se encontraron {log_hour_nulls} nulos en 'log_hour'. La corrección del ETL no fue aplicada correctamente. Deteniendo la carga.")
        return

    # 3. Conectar a la base de datos específica y crear el esquema
    conn = get_db_connection(database=DATABASE_NAME)
    if conn is None:
        logging.error("No se pudo establecer conexión final a la base de datos.")
        return

    try:
        logging.info(f"Intentando conectar a MySQL en: {HOST}/{DATABASE_NAME}")
        create_star_schema(conn)
        load_data_to_star(conn, df_metrics)
    finally:
        if conn and conn.is_connected():
            conn.close()

if __name__ == '__main__':
    main()
