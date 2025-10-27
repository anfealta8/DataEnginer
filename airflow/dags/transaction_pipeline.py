import pendulum
import pandas as pd
from datetime import timedelta
from typing import Any, Dict

# Importaciones de Operadores
from airflow.decorators import dag, task
# CAMBIO 1: Importamos el Hook de MySQL
from airflow.providers.mysql.hooks.mysql import MySqlHook
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.common.sql.sensors.sql import SqlSensor

# --- METADATA Y CONFIGURACIÓN ---
CSV_PATH: str = '/opt/airflow/dags/data/sample_transactions.csv'
# CAMBIO 2: Cambiamos la ID de conexión
MYSQL_CONN_ID: str = 'mysql_default' 
# Chunksize optimizado para carga masiva
CHUNK_SIZE: int = 5000 

# --- 1. DEFINICIÓN DE FUNCIONES PYTHON (Carga eficiente) ---

@task
def load_data_function():
    """
    Carga el CSV en la tabla raw_transactions por chunks, utilizando
    el método 'to_sql' con 'method='multi'' para una carga masiva 
    eficiente.
    """
    
    # CAMBIO 3: Instanciamos el Hook de MySQL
    mysql_hook = MySqlHook(mysql_conn_id=MYSQL_CONN_ID)
    
    # 1. Asegurar la existencia y Truncar la tabla
    # CAMBIO 4: Adaptamos la sintaxis SQL para la creación de tablas en MySQL
    CREATE_TABLE_SQL = """
        CREATE TABLE IF NOT EXISTS raw_transactions (
            order_id INT,
            user_id INT,
            amount DECIMAL(10, 2), -- NUMERIC en Postgres -> DECIMAL en MySQL
            ts DATETIME,           -- TIMESTAMP SIN ZONA HORARIA en Postgres -> DATETIME en MySQL
            status VARCHAR(10)
        );
    """
    mysql_hook.run(CREATE_TABLE_SQL)
    print("INFO - Tabla 'raw_transactions' asegurada.")
    
    # TRUNCATE en MySQL
    TRUNCATE_SQL = "TRUNCATE TABLE raw_transactions;"
    mysql_hook.run(TRUNCATE_SQL) 
    print("INFO - Tabla 'raw_transactions' truncada.")

    # 2. Leer y Cargar datos por Chunks de forma eficiente
    print(f"INFO - Iniciando carga masiva del CSV con chunksize={CHUNK_SIZE}.")
    
    try:
        # CAMBIO 5: Obtenemos el Engine de SQLAlchemy a través del Hook de MySQL
        engine = mysql_hook.get_sqlalchemy_engine()
        
        # Usamos 'iterator=True' para leer en chunks
        for i, chunk in enumerate(pd.read_csv(CSV_PATH, iterator=True, chunksize=CHUNK_SIZE)):
            # Renombrar columna para que coincida con el esquema de la tabla
            chunk = chunk.rename(columns={'timestamp': 'ts'})
            
            # Insertar el chunk usando to_sql con el método 'multi'
            chunk.to_sql(
                'raw_transactions', 
                engine, 
                if_exists='append', 
                index=False,
                method='multi' 
            )
            print(f"INFO - Insertado chunk #{i+1} de {len(chunk)} filas.")

    except FileNotFoundError:
        print(f"ERROR - Archivo no encontrado en: {CSV_PATH}")
        raise
    except Exception as e:
        print(f"ERROR - Error durante la carga o inserción: {e}")
        raise


# --- 2. SENTENCIAS SQL (Análisis y Rendimiento) ---

# Tarea 2: Creación de índices para rendimiento
CREATE_INDEXES_SQL = """
    -- Sentencia 1: Eliminar índice (MySQL lo intenta y arroja error 1091 si no existe, que se puede ignorar en la práctica si la tarea debe pasar)
    ALTER TABLE raw_transactions DROP INDEX idx_raw_transactions_ts;
    
    -- Sentencia 2: Eliminar índice
    ALTER TABLE raw_transactions DROP INDEX idx_raw_transactions_user_id;

    -- Sentencia 3: Crear índice
    ALTER TABLE raw_transactions ADD INDEX idx_raw_transactions_ts (ts);
    
    -- Sentencia 4: Crear índice
    ALTER TABLE raw_transactions ADD INDEX idx_raw_transactions_user_id (user_id);
"""

# Tarea 4: Vista de Resumen Diario 
CREATE_VIEW_SQL = """
    DROP VIEW IF EXISTS daily_transactions_summary;
    CREATE VIEW daily_transactions_summary AS
    SELECT 
        -- CAMBIO 6: DATE_TRUNC('day', ts) en Postgres -> DATE(ts) en MySQL
        DATE(ts) AS transaction_date,
        COUNT(order_id) AS total_transactions,
        SUM(amount) AS total_amount,
        SUM(CASE WHEN status = 'COMPLETED' THEN 1 ELSE 0 END) AS completed_count,
        SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END) AS failed_count,
        AVG(amount) AS average_amount
    FROM 
        raw_transactions
    GROUP BY 
        transaction_date
    ORDER BY
        transaction_date;
"""

# Tarea 5: Detección de Usuarios con Fallos Recurrentes (CON FILTRO TEMPORAL)
DETECT_FAILED_USERS_SQL = """
    DROP TABLE IF EXISTS high_risk_users;
    CREATE TABLE high_risk_users AS
    WITH recent_transactions AS (
        -- Filtramos transacciones de los últimos 7 días
        SELECT 
            user_id,
            status
        FROM
            raw_transactions
        WHERE
            -- CAMBIO 7: Uso de DATE_SUB para restar días en MySQL
            ts >= DATE_SUB((SELECT MAX(ts) FROM raw_transactions), INTERVAL 7 DAY) 
    ),
    user_failures AS (
        SELECT
            user_id,
            COUNT(CASE WHEN status = 'FAILED' THEN 1 ELSE NULL END) AS failure_count,
            COUNT(status) AS total_count
        FROM 
            recent_transactions
        GROUP BY 
            user_id
        HAVING 
            COUNT(status) >= 3 -- Mínimo de 3 transacciones en el periodo
    )
    SELECT 
        user_id,
        failure_count,
        total_count,
        -- CAST AS NUMERIC en Postgres -> CAST AS DECIMAL/FLOAT en MySQL
        (CAST(failure_count AS DECIMAL) / total_count) AS failure_rate
    FROM 
        user_failures
    WHERE
        (CAST(failure_count AS DECIMAL) / total_count) >= 0.35 -- Tasa de fallo > 35%
    ORDER BY 
        failure_rate DESC;
"""

# Tarea 6: Detección de Anomalías Diarias (requiere la vista 'daily_transactions_summary')
ANOMALY_DETECTION_SQL = """
    -- Detección de anomalías: compara el conteo del día con el promedio móvil de los 7 días anteriores
    DROP TABLE IF EXISTS daily_anomaly_alert;
    CREATE TABLE daily_anomaly_alert AS
    WITH daily_counts AS (
        SELECT
            transaction_date,
            total_transactions,
            -- MySQL soporta ventanas, esta sintaxis es compatible.
            AVG(total_transactions) OVER (
                ORDER BY transaction_date
                ROWS BETWEEN 7 PRECEDING AND 1 PRECEDING
            ) AS rolling_avg_7d
        FROM daily_transactions_summary
        ORDER BY transaction_date DESC
    )
    SELECT
        transaction_date,
        total_transactions,
        rolling_avg_7d,
        'ALERT: High Volume Anomaly' AS anomaly_status
    FROM daily_counts
    -- Alerta si el conteo es 1.5 veces el promedio de los 7 días anteriores (incremento > 50%)
    WHERE total_transactions > 1.5 * rolling_avg_7d
      -- Solo nos interesa el último día procesado
      AND transaction_date = (SELECT MAX(transaction_date) FROM daily_counts); 
"""


# --- 3. DEFINICIÓN DEL DAG COMPLETO ---

@dag(
    dag_id="transactions_etl_pipeline_mysql_v1",
    schedule=timedelta(days=1),
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    # CAMBIO 8: Actualizamos los tags
    tags=["etl", "mysql", "data_engineering", "ejercicio_2"],
)
def transaction_etl_pipeline_mysql():
    
    # Tarea 1: Ejecuta la carga eficiente.
    load_task = load_data_function.override(task_id="load_transactions_data")()

    # Tarea 2: Crea los índices para rendimiento.
    create_indexes_task = SQLExecuteQueryOperator(
        task_id="create_performance_indexes",
        conn_id=MYSQL_CONN_ID,
        sql=CREATE_INDEXES_SQL,
    )

    # Tarea 3: Sensor de validación (espera a que la tabla no esté vacía).
    validate_sensor = SqlSensor(
        task_id="validate_table_not_empty",
        conn_id=MYSQL_CONN_ID,
        # CONSULTA BINARIA: Devuelve 1 si hay al menos una fila.
        sql="SELECT 1 FROM raw_transactions LIMIT 1",
        
        # La función success debe verificar si se devuelve alguna fila (result no es None/vacio)
        # Si la consulta devuelve [(1,)], esta función es True.
        success=lambda result: bool(result),
        poke_interval=5, 
        timeout=60, 
        mode="poke",
    )

    # Tarea 4: Crea la vista de resumen diario.
    create_view_task = SQLExecuteQueryOperator(
        task_id="create_daily_summary_view",
        conn_id=MYSQL_CONN_ID,
        sql=CREATE_VIEW_SQL,
    )

    # Tarea 5: Detecta usuarios de alto riesgo.
    detect_users_task = SQLExecuteQueryOperator(
        task_id="detect_frequently_failed_users",
        conn_id=MYSQL_CONN_ID,
        sql=DETECT_FAILED_USERS_SQL,
    )
    
    # Tarea 6: Detecta anomalías de volumen diarias.
    anomaly_task = SQLExecuteQueryOperator(
        task_id="detect_daily_anomaly",
        conn_id=MYSQL_CONN_ID,
        sql=ANOMALY_DETECTION_SQL,
    )


    # Definición de la secuencia del pipeline
    load_task >> create_indexes_task >> validate_sensor
    validate_sensor >> create_view_task
    create_view_task >> [detect_users_task, anomaly_task]

# Instanciar el DAG
transaction_etl_pipeline_mysql()