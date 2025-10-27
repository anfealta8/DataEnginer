import gzip
import json
import polars as pl
import logging
from typing import List, Dict, Any
import os 

# --- CONFIGURACIÓN ---
LOG_FILE = './data/sample.log.gz' 
OUTPUT_DIR = './data/output/' 
CHUNK_SIZE = 100000 
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

def transform_chunk_data(data: List[Dict[str, Any]]) -> pl.DataFrame:
    """
    [NUEVA FUNCIÓN] Lógica de transformación pura: Agrupa métricas por hora/endpoint.
    Diseñada para ser testeada unitariamente con Polars.
    """
    if not data:
        # Devuelve un DataFrame vacío con el esquema esperado si no hay datos
        return pl.DataFrame({
            'log_hour': [], 'endpoint': [], 'request_count': [], 'error_500_count': [], 'avg_response_time_ms': []
        }, schema={
            'log_hour': pl.Datetime, 
            'endpoint': pl.Utf8, 
            'request_count': pl.UInt32, 
            'error_500_count': pl.UInt32, 
            'avg_response_time_ms': pl.Float64
        })

    # 1. Crear DataFrame y convertir timestamp a datetime (Polars)
    df = pl.DataFrame(data).with_columns(
        pl.col('timestamp').cast(pl.Utf8)
          .str.to_datetime(format='%Y-%m-%dT%H:%M:%S%.3fZ', strict=False, time_unit='ms').alias('ts_datetime')
    )
    
    # 2. Crear la columna de agrupación 'log_hour' truncando a la hora más cercana
    df = df.with_columns(
        pl.col('ts_datetime').dt.truncate(every='1h').alias('log_hour')
    )
    
    # 3. Agregación y cálculo de métricas
    df_aggregated = df.group_by(['log_hour', 'endpoint']).agg([
        pl.col('timestamp').count().alias('request_count'),
        # Contar errores 5xx
        (pl.col('status_code').filter(pl.col('status_code') >= 500).count()).alias('error_500_count'),
        # Calcular el tiempo de respuesta promedio
        pl.col('response_time_ms').mean().round(2).alias('avg_response_time_ms'),
    ])
    
    return df_aggregated


def process_and_write_chunk(data: List[Dict[str, Any]], output_dir: str, chunk_index: int):
    """[ACTUALIZADO] Usa la función pura transform_chunk_data."""
    
    if not data:
        return
        
    logging.info(f"Procesando chunk #{chunk_index} con {len(data)} registros...")
    
    # Llama a la función pura de transformación
    df_aggregated = transform_chunk_data(data)
    
    output_path = os.path.join(output_dir, f'aggregated_logs_chunk_{chunk_index}.parquet')
    
    os.makedirs(output_dir, exist_ok=True)
    
    df_aggregated.write_parquet(output_path, compression='snappy')
    logging.info(f"Chunk #{chunk_index} escrito exitosamente en: {output_path}")


def process_log_file(log_path: str, output_dir: str):
    """
    Lee un archivo .log.gz línea por línea y crea chunks para procesamiento.
    """
    # ... (El resto de la función es igual, solo llama a process_and_write_chunk)
    logging.info(f"Iniciando procesamiento de archivo: {log_path}...")
    
    chunk_data: List[Dict[str, Any]] = []
    chunk_index = 0
    
    try:
        with gzip.open(log_path, 'rt', encoding='utf-8') as f:
            for i, line in enumerate(f):
                try:
                    record = json.loads(line)
                    status = record.get('status_code', 0)
                    
                    cleaned_record = {
                        'timestamp': record.get('timestamp'),
                        'endpoint': record.get('endpoint'),
                        'status_code': status,
                        'response_time_ms': record.get('response_time_ms'), 
                    }
                    chunk_data.append(cleaned_record)
                    
                    if len(chunk_data) >= CHUNK_SIZE:
                        chunk_index += 1
                        process_and_write_chunk(chunk_data, output_dir, chunk_index)
                        chunk_data = []
                    
                except json.JSONDecodeError:
                    logging.warning(f"Línea {i+1} corrupta (JSONDecodeError). Saltando.")
                except Exception as e:
                    logging.error(f"Error inesperado en línea {i+1}: {e}")

        # Procesar el chunk final
        if chunk_data:
            chunk_index += 1
            process_and_write_chunk(chunk_data, output_dir, chunk_index)
        
        logging.info(f"Procesamiento de {log_path} finalizado. Resultado guardado como archivos Parquet individuales en el directorio: {output_dir}")

    except FileNotFoundError:
        logging.error(f"ERROR: Archivo de log no encontrado en la ruta: {log_path}")
    except Exception as e:
        logging.error(f"ERROR grave durante la lectura del archivo: {e}")

if __name__ == '__main__':
    process_log_file(LOG_FILE, OUTPUT_DIR)
