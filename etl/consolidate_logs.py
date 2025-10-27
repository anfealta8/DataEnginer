import polars as pl
import os
import time
import logging

# --- CONFIGURACIÓN ---
OUTPUT_DIR = './data/output/'
FINAL_FILE = os.path.join(OUTPUT_DIR, 'final_aggregated_logs.parquet')
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

def consolidate_parquet_chunks(output_dir: str, final_file: str):
    """Lee y concatena todos los archivos Parquet en un directorio."""
    logging.info("Iniciando consolidación de archivos Parquet...")
    
    start_time = time.time()
    
    # 1. Obtener la lista de archivos Parquet generados por el ETL
    try:
        file_paths = [os.path.join(output_dir, f) 
                      for f in os.listdir(output_dir) 
                      if f.endswith('.parquet')]
    except FileNotFoundError:
        logging.error(f"Directorio de salida no encontrado: {output_dir}")
        return

    if not file_paths:
        logging.warning("No se encontraron archivos Parquet para consolidar.")
        return

    logging.info(f"Archivos encontrados: {len(file_paths)}")

    # 2. Leer todos los archivos de manera diferida (Lazy) para eficiencia
    # Polars escanea los archivos y los consolida sin cargarlos todos en RAM al mismo tiempo
    df_consolidado = pl.scan_parquet(file_paths).collect()
    
    # 3. Escribir el resultado final
    df_consolidado.write_parquet(final_file, compression='snappy')
    
    end_time = time.time()
    total_time = end_time - start_time
    
    logging.info(f"Consolidación finalizada. Filas totales: {df_consolidado.height}")
    logging.info(f"Archivo final guardado en: {final_file}")
    logging.info(f"Tiempo total de consolidación: {total_time:.2f} segundos.")

if __name__ == '__main__':
    consolidate_parquet_chunks(OUTPUT_DIR, FINAL_FILE)