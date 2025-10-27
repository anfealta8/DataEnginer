import polars as pl
import pytest
from datetime import datetime
from typing import List, Dict, Any

# --- CORRECCIÓN DE ENTORNO ---
# Esto asegura que Python pueda encontrar el módulo 'etl' incluso si pytest 
# se ejecuta desde la carpeta 'tests' o si el PYTHONPATH no está configurado.
import sys
import os
# Añade el directorio principal (donde están 'etl' y 'tests') al path
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
# -----------------------------

# Esta importación ahora debería funcionar, ya que el directorio raíz está en el path.
from etl.etl_log_stream import transform_chunk_data 


def test_aggregation_metrics():
    """
    Verifica que el conteo, el promedio de tiempo y el conteo de errores 5xx sean correctos 
    utilizando la función real de transformación (transform_chunk_data).
    """
    # 1. Datos de prueba sintéticos 
    test_data = [
        # Endpoint A: Éxito (100ms)
        {'timestamp': '2023-10-25T10:05:00.100Z', 'endpoint': '/api/v1/data', 'status_code': 200, 'response_time_ms': 100.0},
        # Endpoint A: Error 503 (200ms) -> Contribuye al error_500_count
        {'timestamp': '2023-10-25T10:15:00.200Z', 'endpoint': '/api/v1/data', 'status_code': 503, 'response_time_ms': 200.0},
        # Endpoint B: Éxito (300ms)
        {'timestamp': '2023-10-25T10:25:00.300Z', 'endpoint': '/api/v1/users', 'status_code': 200, 'response_time_ms': 300.0},
        # Endpoint B: Error 404 (400ms) -> NO contribuye al error_500_count
        {'timestamp': '2023-10-25T10:35:00.400Z', 'endpoint': '/api/v1/users', 'status_code': 404, 'response_time_ms': 400.0},
    ]

    result_df = transform_chunk_data(test_data).sort(['log_hour', 'endpoint'])
    
    # 2. Definición del resultado esperado
    expected_data = {
        'log_hour': [datetime(2023, 10, 25, 10, 0, 0), datetime(2023, 10, 25, 10, 0, 0)],
        'endpoint': ['/api/v1/data', '/api/v1/users'],
        'request_count': [2, 2],
        'error_500_count': [1, 0], 
        'avg_response_time_ms': [150.0, 350.0],
    }
    expected_df = pl.DataFrame(expected_data).sort(['log_hour', 'endpoint'])
    
    # Compara DataFrames
    assert result_df.equals(expected_df), "Las métricas de agregación calculadas no coinciden con las esperadas."


def test_hour_truncation():
    """
    Verifica que los registros se trunquen correctamente a la hora.
    """
    test_data = [
        {'timestamp': '2023-11-01T23:59:59.999Z', 'endpoint': '/api/v1/test', 'status_code': 200, 'response_time_ms': 1},
        {'timestamp': '2023-11-02T00:00:00.000Z', 'endpoint': '/api/v1/test', 'status_code': 200, 'response_time_ms': 1},
    ]

    result_df = transform_chunk_data(test_data)
    
    assert result_df.height == 2, "Debería haber 2 filas tras la agregación de diferentes horas."
    
    expected_hours = {datetime(2023, 11, 1, 23, 0, 0), datetime(2023, 11, 2, 0, 0, 0)}
    actual_hours = set(result_df['log_hour'].to_list())
    
    assert actual_hours == expected_hours, "La lógica de truncamiento a la hora es incorrecta."


def test_empty_input():
    """
    Verifica que el procesamiento maneje listas de entrada vacías sin fallar.
    """
    test_data = []
    result_df = transform_chunk_data(test_data)
    
    assert result_df.height == 0, "El resultado para la entrada vacía debe ser un DataFrame vacío."
