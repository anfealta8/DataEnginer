Prueba Técnica Data Engineer

Introducción

Esta prueba integral evalúa las competencias fundamentales de un Data Engineer, abarcando desde la orquestación y el procesamiento de datos a gran escala, hasta el modelado dimensional, la optimización de bases de datos y la implementación de prácticas DevOps.

El foco principal está en la calidad, la modularidad, el rendimiento y la justificación de las decisiones técnicas adoptadas en la construcción de un pipeline de ETL.

Ejercicio 1: Orquestación local

Objetivo

Evaluar la capacidad para diseñar y ejecutar un flujo de trabajo de ETL de principio a fin, asegurando la modularidad del código, la gestión de dependencias entre tareas y el manejo de fallos y reintentos.

Descripción técnica

Se sugiere el uso de Apache Airflow o un orquestador ligero como Prefect o Dagster.

El pipeline se divide en tareas atómicas: Extracción (lectura de archivos), Transformación (limpieza y agregación) y Carga (escritura en MySQL o Data Warehouse).

La configuración de estas tareas debe ser dinámica, permitiendo el reuso de los scripts Python de ETL.

Consideraciones y buenas prácticas

Modularidad: El código de transformación (funciones, clases) debe residir en módulos Python separados (etl/) y el DAG solo debe encargarse de la orquestación y el pase de parámetros.

Manejo de Fallos: Se deben configurar políticas de reintento (retries=3) y un mecanismo de notificación (on_failure_callback) para alertar si una tarea crítica falla.

Idempotencia: Las tareas deben ser diseñadas para ejecutarse varias veces sin causar efectos secundarios no deseados (ej. usando sentencias UPSERT o truncando tablas temporales).

Ejercicio 2: SQL y análisis

Objetivo

Demostrar el conocimiento en el diseño de bases de datos relacionales para análisis, optimización mediante indexación y particionamiento, y la capacidad de escribir consultas analíticas avanzadas, incluyendo la detección de anomalías.

Descripción técnica

Se utiliza MySQL como Data Warehouse.

La estructura de las tablas se optimiza con índices en las claves de unión (foreign keys) y campos de alta cardinalidad usados en la cláusulas WHERE.

Para el análisis de anomalías, se emplean funciones de ventana (ej. LAG() o ROW_NUMBER()) para comparar métricas diarias o por hora contra promedios históricos o valores inmediatamente anteriores.

Consideraciones y buenas prácticas

Particionamiento: Implementar una partición lógica de tablas grandes (ej. por Mes o Año) para mejorar la velocidad de las consultas de rango y facilitar las políticas de retención y archivado de datos antiguos.

Indexación Selectiva: Priorizar la creación de índices en campos utilizados frecuentemente en JOINs y WHERE para evitar escaneos completos de la tabla.

Optimización de Consultas: Evitar el uso de SELECT * y optimizar las funciones de agregación.

Ejercicio 3: ETL Python para archivo grande

Objetivo

Evaluar la capacidad de procesar archivos de datos grandes de manera eficiente en memoria y tiempo de ejecución. Esto requiere elegir la herramienta adecuada para manejo de grandes volúmenes de logs.

Descripción técnica

Se utiliza la librería Polars en lugar de Pandas o Dask.

Polars es superior para este caso debido a su arquitectura orientada a columnas, su paralelismo nativo y su uso eficiente de la memoria, lo que permite manejar archivos de logs JSONL de 5M+ registros sin problemas de desbordamiento de memoria.

El proceso debe incluir:

Lectura del archivo .log.gz (compresión manejada nativamente).

Filtrado de registros por un criterio (ej. status_code >= 500).

Agregación de métricas (conteo de peticiones, promedio de tiempo de respuesta) por dimensión de tiempo (hora) y dimensión de endpoint.

Exportación final a un archivo Parquet con compresión Snappy para optimizar el almacenamiento y la lectura analítica posterior.

Consideraciones y buenas prácticas

Uso de Polars: Aprovechar la evaluación perezosa de Polars para optimizar la cadena de operaciones antes de forzar la ejecución (.collect()).

Formatos Analíticos: Usar Parquet como formato de salida es crucial, ya que soporta esquemas y permite la lectura columnar, ideal para Data Warehouses.

Manejo de Memoria: Si el archivo fuera mucho más grande (ej. Terabytes), la solución escalaría a herramientas como Spark o Dask, pero Polars es la mejor opción local.

Ejercicio 4: Modelado de datos

Objetivo

Diseñar un modelo dimensional (Esquema Star) para los logs procesados, optimizado para el análisis de Series de Tiempo y el rendimiento de los endpoints, e implementar estrategias de Slowly Changing Dimensions (SCD) y Archivamiento.

Descripción técnica

Se construye un Esquema Star con una tabla de hechos (fact_log_metrics) y dos dimensiones clave:

Dimensión de Tiempo (dim_log_time): Almacena la hora del log, clave para el análisis de series de tiempo.

Dimensión de Endpoint (dim_endpoint): Almacena los paths únicos de los servicios.

La tabla de hechos almacena las métricas agregadas del Ejercicio 3 (conteo, errores, latencia) y se une a las dimensiones a través de claves foráneas.

Estrategia de Rendimiento

SCD Tipo 1: Se utiliza la estrategia SCD Tipo 1 para la dimensión dim_endpoint, sobreescribiendo el nombre o la descripción del path si cambian, ya que las métricas históricas deben reflejar el estado actual del servicio.

Partición y Archivamiento: La tabla de hechos se particiona lógicamente por fecha. Esto facilita la consulta de rangos de tiempo y permite aplicar políticas de archivado y purga (ej. eliminar datos de más de 90 días) de manera eficiente sin afectar la operatividad de la tabla.

Ejercicio 5: Git + CI/CD

Objetivo

Garantizar que todo el proyecto de Data Engineering sea reproducible, auditable y de alta calidad mediante la implementación de un flujo de trabajo de Git estandarizado y un pipeline de Integración Continua (CI).

Estrategia

Se adopta un flujo de trabajo basado en Gitflow simplificado con tres ramas principales (main, dev, feature/*). Se utilizan GitHub Actions (o equivalente) para automatizar la calidad y el empaquetado del código.

Pipeline propuesto

Etapa

Descripción

Linting y Formato

Verifica el estilo del código (PEP 8) y el formato SQL con herramientas como Black y sqlfluff.

Pruebas Unitarias

Ejecuta todos los tests definidos para validar la lógica ETL/modelado.

Chequeos Estáticos

Analiza la seguridad de las dependencias y posibles errores en la configuración de Airflow.

Construcción (Build)

Construye la imagen Docker del proyecto (incluyendo dependencias Python y DAGs) lista para el despliegue.

Buenas prácticas

Revisiones de Código (Pull Requests): Obligatorias antes de fusionar cualquier cambio a dev o main.

Secretos: Las credenciales de conexión (MySQL) deben inyectarse en el pipeline de CI/CD como variables secretas del entorno (ej. GitHub Secrets), nunca almacenadas en el repositorio.

Rollback: La imagen Docker construida debe ser etiquetada de forma única. En caso de fallo en producción, el historial de etiquetas permite revertir rápidamente a una versión estable anterior del contenedor.

Conclusiones generales

El pipeline propuesto satisface todos los requisitos de la prueba, demostrando solidez técnica en:

Orquestación modular (Airflow).

Procesamiento de Big Data con optimización de memoria (Polars).

Modelado dimensional y optimización de base de datos (Esquema Star, particionamiento e indexación en MySQL).

Calidad y trazabilidad del código (Git + CI/CD).

La elección de Polars y el batching de carga en MySQL son decisiones clave para asegurar la escalabilidad y el rendimiento del proceso ETL.