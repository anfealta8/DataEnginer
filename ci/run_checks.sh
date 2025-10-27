#!/bin/bash
# Este script ejecuta todas las herramientas de chequeo de calidad y pruebas unitarias.
# El comando 'set -e' es crucial: si alguno de los chequeos (Black, Flake8 o Pytest) falla,
# el script se detiene inmediatamente y el pipeline de CI/CD falla.

set -e 

echo "--- 1. Chequeo de Formato con Black ---"
# Black verifica si el código cumple con el estándar de formato.
# --check: No realiza cambios, solo verifica.
# --diff: Muestra las diferencias si las encuentra.
black --check --diff etl/ tests/ consolidate_logs.py data_modeling_mysql.py

echo "--- 2. Chequeo de Estilo y Errores con Flake8 (Linter) ---"
# Flake8 evalúa el código en busca de violaciones a PEP 8 y posibles errores de sintaxis/lógica.
# --max-complexity=10: Limita la complejidad ciclomática de las funciones.
flake8 etl/ tests/ --max-complexity=10 

echo "--- 3. Ejecución de Pruebas Unitarias con Pytest ---"
# Ejecuta todos los archivos de prueba en la carpeta 'tests/'.
pytest tests/

echo "--- Éxito: Todos los chequeos de calidad (Black, Flake8) y las Pruebas Unitarias (Pytest) han pasado. ---"