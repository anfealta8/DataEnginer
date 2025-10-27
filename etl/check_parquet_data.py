import polars as pl
import os
import pandas as pd

FINAL_PARQUET = './output/final_aggregated_logs.parquet'

def check_data_integrity(file_path: str):
    print(f"--- Inspeccionando archivo: {file_path} ---")
    if not os.path.exists(file_path):
        print(f"ERROR: Archivo no encontrado en {file_path}")
        return

    try:
        # Leer el archivo con Polars
        df_pl = pl.read_parquet(file_path)
        print(f"Total de filas leídas: {df_pl.height}")
        
        if df_pl.height == 0:
            print("ADVERTENCIA: El archivo Parquet está vacío.")
            return

        # Mostrar el esquema (tipos de datos)
        print("\nEsquema de Polars:")
        print(df_pl.schema)
        
        # Seleccionar la columna log_hour y mostrar los primeros 5 valores
        if 'log_hour' in df_pl.columns:
            print(f"\nPrimeros 5 valores de 'log_hour':\n{df_pl['log_hour'].head(5)}")
            
            # Convertir a Pandas para verificar nulos (NaT)
            df_pd = df_pl.to_pandas()
            df_pd['log_hour'] = pd.to_datetime(df_pd['log_hour'], errors='coerce')
            
            total_nulos = df_pd['log_hour'].isna().sum()
            total_filas = len(df_pd)

            print(f"\nDiagnóstico de 'log_hour' (tras conversión a Pandas):")
            print(f"Total de valores nulos (NaT): {total_nulos}")
            print(f"Total de valores válidos: {total_filas - total_nulos}")
            
            if total_nulos == total_filas:
                 print("\nCONCLUSIÓN: La columna 'log_hour' contiene solo valores nulos. Revisa el script ETL (`etl_log_stream.py`) para asegurar que el agrupamiento por hora está funcionando.")

        else:
            print("ERROR: La columna 'log_hour' no existe en el archivo Parquet.")

    except Exception as e:
        print(f"Error al leer o procesar el Parquet: {e}")

if __name__ == '__main__':
    check_data_integrity(FINAL_PARQUET)