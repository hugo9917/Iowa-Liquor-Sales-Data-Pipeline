# Databricks notebook source
# MAGIC %md
# MAGIC # 1. Ingesta a Capa Bronze (Raw)
# MAGIC **Propósito:** Este notebook ingesta archivos CSV de ventas de licor de Iowa desde la carpeta `landing` del volumen, los carga en una tabla Delta `sales_raw` en la capa Bronze, y archiva los archivos procesados.
# MAGIC
# MAGIC  **Lógica de Archivos:** Procesa el archivo `.csv` más antiguo encontrado en la carpeta `landing`.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1.1. Configuración de Parámetros
# MAGIC Definición de widgets para parametrizar el notebook. Estos valores se pasan desde el Job de Databricks.

# COMMAND ----------

# Definir los parámetros del notebook
dbutils.widgets.text("catalog", "iowa_project", "Catálogo Principal")
dbutils.widgets.text("bronze_schema", "bronze", "Esquema Bronze")
dbutils.widgets.text("volume_path", "/Volumes/iowa_project/bronze/raw_files", "Ruta del Volumen de Archivos")
dbutils.widgets.text("raw_file_name", "iowa_dataset.csv", "Nombre del Archivo a Procesar")
dbutils.widgets.text("bronze_table", "sales_raw", "Tabla Destino en Bronze")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1.2. Obtención de Parámetros y Búsqueda de Archivo
# MAGIC Se obtienen los parámetros y se define la lógica para encontrar el archivo CSV más antiguo en el directorio `landing`.

# COMMAND ----------

from pyspark.sql.functions import lit, current_timestamp
import datetime
import sys

try:
    # Obtener valores de los widgets
    catalog = dbutils.widgets.get("catalog")
    bronze_schema = dbutils.widgets.get("bronze_schema")
    volume_path = dbutils.widgets.get("volume_path")
    bronze_table = dbutils.widgets.get("bronze_table")

    # Definir rutas base
    landing_dir = f"{volume_path}/landing/"
    processing_path = f"{volume_path}/processing/"
    bronze_table_full_name = f"{catalog}.{bronze_schema}.{bronze_table}"

    print(f"Buscando archivos CSV en: {landing_dir}...")

    # Tarea: Listar archivos en landing y filtrar solo CSVs
    all_files = dbutils.fs.ls(landing_dir)
    csv_files = [f for f in all_files if f.name.endswith('.csv')]

    # Tarea: Validar si se encontraron archivos
    if not csv_files:
        print("No se encontraron archivos CSV para procesar.")
        dbutils.notebook.exit("No se encontraron archivos CSV para procesar en la carpeta landing.")

    # Tarea: Encontrar el archivo más antiguo (menor modificationTime)
    oldest_file_info = min(csv_files, key=lambda f: f.modificationTime)

    # Tarea: Definir variables dinámicas basadas en el archivo encontrado
    raw_file_name = oldest_file_info.name
    landing_path = oldest_file_info.path # Este es el path completo

    print(f"Archivo a procesar (el más antiguo): {raw_file_name}")

    # Generar fecha para el archivo procesado
    date_suffix = datetime.datetime.now().strftime("%Y%m%d") 
    processed_file_name = raw_file_name.replace('.csv', f'_{date_suffix}.csv')
    archive_path = f"{processing_path}{processed_file_name}"

    print(f"Catálogo: {catalog}")
    print(f"Esquema Bronze: {bronze_schema}")
    print(f"Ruta de Origen (Landing): {landing_path}")
    print(f"Ruta de Archivo (Processing): {archive_path}")
    print(f"Tabla Destino Bronze: {bronze_table_full_name}")

except Exception as e:
    print(f"Error al configurar variables o buscar archivos: {e}")
    dbutils.notebook.exit(f"Error al configurar variables: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1.3. Ingesta de Datos (CSV a Delta)
# MAGIC Se lee el archivo CSV, se añaden columnas de auditoría y se anexa (append) a la tabla Delta de Bronze.

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql.functions import lit, current_timestamp, col
import datetime
import sys

try:
    # Tarea: Validación de naming de archivos
    print(f"Validación exitosa: El archivo '{raw_file_name}' existe y será procesado.")

    # Tarea: Lectura del archivo CSV
    print(f"Iniciando lectura del archivo CSV: {landing_path}...")

    # 1. Leemos solo el header para obtener los nombres de las columnas
    try:
        header_df = spark.read.format("csv").option("header", "true").load(landing_path).limit(0)
        # Limpiamos los nombres del header
        col_names_raw = [c.strip().replace('"', '').replace(' ', '_').replace(':', '').replace('.', '').replace('/', '') for c in header_df.columns]
        # Nos quedamos solo con las 24 columnas originales
        num_original_cols = 24
        col_names = col_names_raw[:num_original_cols]
    except Exception as e:
        if "empty" in str(e) or "multiLine" in str(e):
            print(f"Advertencia: El archivo {raw_file_name} parece estar vacío. Omitiendo.")
            dbutils.fs.mv(landing_path, archive_path)
            dbutils.notebook.exit(f"Archivo {raw_file_name} está vacío. Archivado.")
        else:
            raise e

    # 2. Creamos un schema dinámico donde TODAS las columnas son StringType
    string_schema = StructType([StructField(col_name, StringType(), True) for col_name in col_names])

    # 3. Leemos el archivo forzando el schema de String
    #    Usamos multiLine por si acaso, aunque no arregle el desplazamiento principal
    df_raw = spark.read.format("csv") \
        .option("header", "true") \
        .option("multiLine", "true") \
        .schema(string_schema) \
        .load(landing_path)

    # Tarea: Añadir metadatos de auditoría
    df_with_metadata = df_raw.withColumn("_ingestion_timestamp", current_timestamp()) \
                             .withColumn("_source_file_name", lit(raw_file_name))

    # Tarea: Creación de la tabla Bronze
    print(f"Escribiendo datos en la tabla Delta: {bronze_table_full_name}...")

    # Usamos 'append' y 'mergeSchema'
    df_with_metadata.write \
        .format("delta") \
        .mode("append") \
        .option("mergeSchema", "true") \
        .saveAsTable(bronze_table_full_name)

    print("Escritura en Bronze completada.")

except Exception as e:
    # Tarea: Manejo de errores
    print(f"Error durante la ingesta a Bronze: {e}")
    dbutils.notebook.exit(f"Error en la ingesta a Bronze: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1.4. Archivado de Archivo Procesado
# MAGIC Mueve el archivo procesado de 'landing' a 'processing' con el timestamp, como lo requiere el proyecto

# COMMAND ----------

try:
    # Tarea: Mover y renombrar el archivo
    print(f"Moviendo archivo de {landing_path} a {archive_path}...")
    dbutils.fs.mv(landing_path, archive_path)
    print("Archivo movido y renombrado exitosamente.")
    
except Exception as e:
    # Tarea: Manejo de errores
    print(f"Error al archivar el archivo: {e}")
    dbutils.notebook.exit(f"Error al archivar el archivo: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1.5. Resultado del Procesamiento

# COMMAND ----------

print("Proceso Bronze completado exitosamente.")
dbutils.notebook.exit("Proceso Bronze completado exitosamente.")