# Databricks notebook source
# MAGIC %md
# MAGIC # 2. Limpieza y Transformación a Capa Silver
# MAGIC **Propósito:** Este notebook lee todos los datos de la tabla Bronze (`sales_raw`), aplica reglas de negocio de limpieza y calidad, y **sobrescribe** la tabla `sales_clean` en la capa Silver.
# MAGIC **Lógica de Transformación:**
# MAGIC * Renombrado de columnas (ej. `invoice_line_no` -> `invoice_line_id`).
# MAGIC * Casteo seguro de tipos de datos (usando `try_cast` para manejar valores malformados).
# MAGIC  * Limpieza de strings (`trim`).
# MAGIC  * Manejo de Nulos (ej. `coalesce` en `county`).
# MAGIC  * Extracción de coordenadas (`latitude`, `longitude`) desde `store_location`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2.1. Configuración de Parámetros
# MAGIC Definición de widgets para parametrizar el notebook.

# COMMAND ----------

# Definir los parámetros del notebook
dbutils.widgets.text("catalog", "iowa_project", "Catálogo Principal")
dbutils.widgets.text("bronze_schema", "bronze", "Esquema Bronze")
dbutils.widgets.text("silver_schema", "silver", "Esquema Silver")
dbutils.widgets.text("bronze_table", "sales_raw", "Tabla Origen en Bronze")
dbutils.widgets.text("silver_table", "sales_clean", "Tabla Destino en Silver")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2.2. Obtención de Parámetros e Imports
# MAGIC Se obtienen los parámetros y se importan las funciones de PySpark necesarias.

# COMMAND ----------

from pyspark.sql.functions import col, to_timestamp, to_date, regexp_replace, trim, coalesce, lit, split, regexp_extract, expr, count, md5, concat_ws, date_format, row_number, when, lower
from pyspark.sql.types import IntegerType, DecimalType, DateType, StringType
from pyspark.sql.window import Window
import sys


try:
    # Obtener valores de los widgets
    catalog = dbutils.widgets.get("catalog")
    bronze_schema = dbutils.widgets.get("bronze_schema")
    silver_schema = dbutils.widgets.get("silver_schema")
    bronze_table = dbutils.widgets.get("bronze_table")
    silver_table = dbutils.widgets.get("silver_table")

    # Definir nombres completos de tablas
    bronze_table_full_name = f"{catalog}.{bronze_schema}.{bronze_table}"
    silver_table_full_name = f"{catalog}.{silver_schema}.{silver_table}"
    
    # Tarea: Impresión de mensajes
    print(f"Tabla Origen Bronze: {bronze_table_full_name}")
    print(f"Tabla Destino Silver: {silver_table_full_name}")

except Exception as e:
    # Tarea: Manejo de errores
    print(f"Error al configurar variables: {e}")
    dbutils.notebook.exit(f"Error al configurar variables: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 2.3.1. EDA Inicial (Post-Carga de Bronze)
# MAGIC  
# MAGIC **Propósito:** Analizar la calidad de los datos cargados desde Bronze *antes* de aplicar transformaciones o filtros. Confirmaremos la naturaleza y extensión de las inconsistencias (desplazamiento de columnas).

# COMMAND ----------

# MAGIC %skip
# MAGIC df_bronze = spark.read.table(bronze_table_full_name)
# MAGIC # EDA: Conteo Total y Muestra Cruda
# MAGIC # Vemos cuántas filas vienen de Bronze y cómo se ven algunas de ellas sin procesar (todo como String).
# MAGIC # Contar filas totales cargadas desde Bronze
# MAGIC total_filas_bronze = df_bronze.count()
# MAGIC print(f"Total de filas cargadas desde Bronze: {total_filas_bronze}")
# MAGIC
# MAGIC # Mostrar una muestra de 20 filas crudas
# MAGIC print("\nMuestra de datos crudos de Bronze (primeras 20 filas):")
# MAGIC # Mostramos columnas clave para ver el desplazamiento
# MAGIC cols_muestra = ["invoice_line_no", "date", "store_key", "category_name", "vendor_key", "vendor_name", "itemno", "pack", "sale_dollars", "store_location"]
# MAGIC # Seleccionar solo las que existen en df_bronze
# MAGIC cols_muestra_existentes = [c for c in cols_muestra if c in df_bronze.columns]
# MAGIC df_bronze.select(cols_muestra_existentes).show(20, truncate=False) 
# MAGIC
# MAGIC # EDA: Verificación Síntomas de Desplazamiento
# MAGIC #Busquemos los signos clave de desplazamiento.
# MAGIC
# MAGIC print("--- Verificando Síntomas de Desplazamiento en Datos Crudos ---")
# MAGIC
# MAGIC # Síntoma 1: Valores en 'date' que NO son fechas válidas (excluyendo null/vacío)
# MAGIC print("\nValores en 'date' que no parecen fechas:")
# MAGIC df_bronze.select("date") \
# MAGIC     .filter(
# MAGIC         (expr("try_to_date(date, 'MM/dd/yyyy')").isNull()) & 
# MAGIC         (expr("try_to_date(date, 'yyyy-MM-dd')").isNull()) &
# MAGIC         (expr("try_to_date(left(date, 10), 'yyyy-MM-dd')").isNull()) & 
# MAGIC         (col("date").isNotNull()) & (col("date") != '') 
# MAGIC     ) \
# MAGIC     .groupBy("date") \
# MAGIC     .count() \
# MAGIC     .orderBy(col("count").desc()) \
# MAGIC     .show(10, truncate=False)
# MAGIC
# MAGIC # Síntoma 2: Valores en 'sale_dollars' que NO son decimales (excluyendo null/vacío)
# MAGIC print("\nValores en 'sale_dollars' que no parecen decimales:")
# MAGIC df_bronze.select("sale_dollars") \
# MAGIC     .filter(
# MAGIC         (expr("try_cast(sale_dollars as DECIMAL(10,2))").isNull()) &
# MAGIC         (col("sale_dollars").isNotNull()) & (col("sale_dollars") != '') 
# MAGIC     ) \
# MAGIC     .groupBy("sale_dollars") \
# MAGIC     .count() \
# MAGIC     .orderBy(col("count").desc()) \
# MAGIC     .show(10, truncate=False)
# MAGIC
# MAGIC # Síntoma 3: Valores en 'category_name' que SÍ son números (excluyendo null/vacío)
# MAGIC print("\nValores en 'category_name' que parecen números:")
# MAGIC df_bronze.select("category_name") \
# MAGIC     .filter(
# MAGIC         expr("try_cast(category_name as INT)").isNotNull() &
# MAGIC         (col("category_name").isNotNull()) & (col("category_name") != '')
# MAGIC     ) \
# MAGIC     .groupBy("category_name") \
# MAGIC     .count() \
# MAGIC     .orderBy(col("count").desc()) \
# MAGIC     .show(10, truncate=False)
# MAGIC
# MAGIC # Síntoma 4: Valores en 'vendor_key' que NO son números enteros (excluyendo null/vacío)
# MAGIC print("\nValores en 'vendor_no' que no parecen enteros:")
# MAGIC df_bronze.select("vendor_no") \
# MAGIC     .filter(
# MAGIC         (col("vendor_no").isNotNull()) & (trim(col("vendor_no")) != "") & (~col("vendor_no").rlike(r"^\d+$"))
# MAGIC     ) \
# MAGIC     .groupBy("vendor_no") \
# MAGIC     .count() \
# MAGIC     .orderBy(col("count").desc()) \
# MAGIC     .show(10)
# MAGIC     
# MAGIC
# MAGIC print("Buscando duplicados en la columna 'invoice_line_no' de Bronze:")
# MAGIC
# MAGIC # Contamos cuántas veces aparece cada invoice_line_no
# MAGIC df_duplicates = df_bronze.groupBy("invoice_line_no") \
# MAGIC     .agg(count("*").alias("numero_de_veces")) \
# MAGIC     .filter(col("numero_de_veces") > 1) \
# MAGIC     .orderBy(col("numero_de_veces").desc())
# MAGIC
# MAGIC # Mostramos si existen duplicados y cuántos hay
# MAGIC num_duplicated_ids = df_duplicates.count()
# MAGIC
# MAGIC if num_duplicated_ids > 0:
# MAGIC     print(f"¡Se encontraron {num_duplicated_ids} invoice_line_no con duplicados!")
# MAGIC     print("Mostrando los 20 IDs más repetidos:")
# MAGIC     df_duplicates.show(20)
# MAGIC else:
# MAGIC     print("No se encontraron invoice_line_no duplicados en Bronze.")
# MAGIC
# MAGIC # Liberar memoria (opcional, pero buena práctica con dataframes grandes)
# MAGIC del df_duplicates

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2.3.2 Lectura, Transformación, Filtrado y Preparación para la Capa Gold
# MAGIC
# MAGIC **Propósito:**  
# MAGIC Esta celda realiza la transformación completa de los datos desde Bronze hacia Silver, aplicando limpieza, validación y filtrado para obtener un dataset consistente y libre de duplicados, listo para la modelización en la capa Gold.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### **1. Lectura**
# MAGIC Se lee la tabla `bronze.sales_raw`, que contiene los datos crudos provenientes de los archivos CSV.  
# MAGIC Esto se hace con `spark.read.table(bronze_table_full_name)` para obtener el DataFrame base `df_bronze`.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### **2. Transformaciones Iniciales**
# MAGIC Se aplican las siguientes operaciones clave:
# MAGIC
# MAGIC - **Conversión de Fechas:**  
# MAGIC   Se intenta convertir la columna `date` usando tres formatos distintos:  
# MAGIC   `MM/dd/yyyy`, `yyyy-MM-dd`, y `yyyy-MM-ddTHH:mm:ss`.  
# MAGIC   Se usa `coalesce(try_to_date(...))` para obtener la primera conversión válida o `NULL`.
# MAGIC
# MAGIC - **Renombrado de Columnas:**  
# MAGIC   Se ajustan los nombres para mantener consistencia con el modelo lógico:  
# MAGIC   `invoice_line_no → invoice_line_id`, `store → store_key`, `itemno → product_key`, etc.
# MAGIC
# MAGIC - **Limpieza de Texto:**  
# MAGIC   Se aplica `trim()` a campos como `city`, `county` y `category_name` para eliminar espacios.  
# MAGIC   Se reemplazan valores nulos por `"Unknown"` donde corresponde.
# MAGIC
# MAGIC - **Casteo Seguro:**  
# MAGIC   Todas las columnas numéricas y monetarias se convierten con `try_cast` para evitar errores en valores desplazados o corruptos (`pack`, `sale_bottles`, `sale_dollars`, etc.).
# MAGIC
# MAGIC - **Extracción Geográfica:**  
# MAGIC   Se extraen `latitude` y `longitude` desde el campo `store_location` usando expresiones regulares y luego se convierten a `DECIMAL`.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### **3. Selección de Columnas**
# MAGIC Se conservan solo las columnas relevantes para Silver y Gold:  
# MAGIC identificadores, datos de venta, ubicación, producto, vendedor y metadatos de ingesta.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### **4. Filtrado de Consistencia**
# MAGIC Se aplican **cuatro filtros** secuenciales con logs de conteo de filas:
# MAGIC
# MAGIC 1. **Nulos o Claves Inválidas:**  
# MAGIC    Elimina registros con claves nulas o vacías (`invoice_line_id`, `store_key`, `product_key`, `sale_bottles`, etc.) o con categorías `"Unknown"`.
# MAGIC
# MAGIC 2. **Fechas Inválidas:**  
# MAGIC    Excluye registros cuya columna `date` no pudo ser convertida en ninguno de los tres formatos admitidos.
# MAGIC
# MAGIC 3. **Montos de Venta Incorrectos:**  
# MAGIC    Filtra filas donde `sale_dollars` no puede ser convertido a `DECIMAL(10,2)`.
# MAGIC
# MAGIC 4. **Claves No Numéricas:**  
# MAGIC    Quita filas con caracteres no numéricos en `store_key`, `product_key` o `vendor_key`.
# MAGIC
# MAGIC Cada paso registra cuántas filas permanecen tras la aplicación del filtro correspondiente.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### **5. Detección y Eliminación de Duplicados**
# MAGIC Se agrupa por `invoice_line_id` para identificar facturas repetidas.  
# MAGIC Solo se conserva una fila por identificador (`dup_cnt == 1`).  
# MAGIC Se imprime la cantidad de duplicados detectados y eliminados.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### **6. Preparación para Gold**
# MAGIC - **Clave de Fecha (`date_key`):**  
# MAGIC   Se genera en formato `YYYYMMDD` (`INT`), permitiendo `NULL` en caso de fecha faltante.  
# MAGIC
# MAGIC - **Clave Técnica (`fact_id`):**  
# MAGIC   Se crea mediante `monotonically_increasing_id()` para identificar cada registro de forma única.  
# MAGIC
# MAGIC - **Reordenamiento:**  
# MAGIC   Se reorganizan las columnas en orden lógico (fact_id → metadata) antes de la escritura en la tabla Silver final.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### **7. Resultado Final**
# MAGIC El DataFrame `df_silver_final` contiene:
# MAGIC - Datos limpios y tipados correctamente.  
# MAGIC - Registros consistentes según las reglas de validación.  
# MAGIC - Sin duplicados de `invoice_line_id`.  
# MAGIC - Claves listas (`date_key`, `fact_id`) para la carga segura en Gold.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC **Salida esperada:**  
# MAGIC Mensajes de log que indican el número de filas iniciales, eliminadas en cada filtro, cantidad de duplicados y total final consistente.

# COMMAND ----------

try:
    # Tarea: Lectura de la tabla Bronze
    print(f"Leyendo tabla {bronze_table_full_name}...")
    df_bronze = spark.read.table(bronze_table_full_name)

    # Tarea: Aplicar limpieza y transformaciones
    print("Aplicando transformaciones y limpieza...")

    df_silver = df_bronze \
        .withColumn("date",
            coalesce(
                expr("try_to_date(date, 'MM/dd/yyyy')"),
                expr("try_to_date(date, 'yyyy-MM-dd')"),
                expr("try_to_date(left(date, 10), 'yyyy-MM-dd')"),
            )
        ) \
        .withColumnRenamed("invoice_line_no", "invoice_line_id") \
        .withColumnRenamed("store", "store_key") \
        .withColumnRenamed("name", "store_name") \
        .withColumn("city", trim(col("city"))) \
        .withColumn("county", trim(coalesce(col("county"), lit("Unknown")))) \
        .withColumnRenamed("category", "category_code") \
        .withColumn("category_name", trim(coalesce(col("category_name"), lit("Unknown")))) \
        .withColumnRenamed("vendor_no", "vendor_key") \
        .withColumnRenamed("vendor_name", "vendor_name") \
        .withColumnRenamed("itemno", "product_key") \
        .withColumnRenamed("im_desc", "product_description") \
        .withColumn("pack", expr("try_cast(pack as INT)")) \
        .withColumn("bottle_volume_ml", expr("try_cast(bottle_volume_ml as INT)")) \
        .withColumn("state_bottle_cost", expr("try_cast(state_bottle_cost as DECIMAL(10, 2))")) \
        .withColumn("state_bottle_retail", expr("try_cast(state_bottle_retail as DECIMAL(10, 2))")) \
        .withColumn("sale_bottles", expr("try_cast(sale_bottles as INT)")) \
        .withColumn("sale_dollars", expr("try_cast(sale_dollars as DECIMAL(10, 2))")) \
        .withColumn("sale_liters", expr("try_cast(sale_liters as DECIMAL(10, 2))")) \
        .withColumn("sale_gallons", expr("try_cast(sale_gallons as DECIMAL(10, 2))")) \
        .withColumn("longitude", expr("try_cast(regexp_extract(store_location, r\"'coordinates': \\[(-?\\d+\\.?\\d*),\", 1) as DECIMAL(18, 15))")) \
        .withColumn("latitude", expr("try_cast(regexp_extract(store_location, r\"'coordinates': \\[-?\\d+\\.?\\d*, (-?\\d+\\.?\\d*)]\", 1) as DECIMAL(18, 15))"))

    # Tarea: Seleccionar columnas finales
    df_silver_seleccionado = df_silver.select(
        "invoice_line_id", "date", "store_key", "store_name", "address", "city",
        "zipcode", "county", "latitude", "longitude", "category_code", "category_name",
        "vendor_key", "vendor_name", "product_key", "product_description", "pack",
        "bottle_volume_ml", "state_bottle_cost", "state_bottle_retail", "sale_bottles",
        "sale_dollars", "sale_liters", "sale_gallons", "_ingestion_timestamp", "_source_file_name"
    )

    # -------------------------------
    # Filtros de consistencia (1..4)
    # -------------------------------
    print("\n--- Inicio del Filtrado de Consistencia ---")
    filas_iniciales = df_silver_seleccionado.count()
    print(f"Filas antes de cualquier filtro: {filas_iniciales}")

    df_actual = df_silver_seleccionado

    # Filtro 1: nulos/clave y categoría inválida
    condicion_nulos_clave = (
        col("invoice_line_id").isNull() | (trim(col("invoice_line_id")) == "") |
        col("store_key").isNull()       | (trim(col("store_key")) == "") |
        col("product_key").isNull()     | (trim(col("product_key")) == "") |
        col("sale_bottles").isNull()    | (expr("try_cast(sale_bottles as INT)").isNull()) |
        col("category_name").isNull()   | (trim(lower(col("category_name"))) == "") |
        (trim(lower(col("category_name"))) == lit("unknown"))
    )
    df_actual = df_actual.filter(~condicion_nulos_clave)
    print(f"Filas restantes después Filtro 1: {df_actual.count()}")

    # Filtro 2: fecha válida
    condicion_fecha_invalida = (
        expr("try_to_date(date, 'MM/dd/yyyy')").isNull() &
        expr("try_to_date(date, 'yyyy-MM-dd')").isNull() &
        expr("try_to_date(left(date, 10), 'yyyy-MM-dd')").isNull()
    )
    df_actual = df_actual.filter(~condicion_fecha_invalida)
    print(f"Filas restantes después Filtro 2: {df_actual.count()}")

    # Filtro 3: sale_dollars casteable
    df_actual = df_actual.filter(expr("try_cast(sale_dollars as DECIMAL(10,2))").isNotNull())
    print(f"Filas restantes después Filtro 3: {df_actual.count()}")

    # Filtro 4: claves numéricas
    condicion_claves_no_enteras = (
        (col("store_key").isNotNull()   & (trim(col("store_key"))   != "") & (~col("store_key").rlike(r"^\d+$"))) |
        (col("product_key").isNotNull() & (trim(col("product_key")) != "") & (~col("product_key").rlike(r"^\d+$"))) |
        (col("vendor_key").isNotNull()  & (trim(col("vendor_key"))  != "") & (~col("vendor_key").rlike(r"^\d+$")))
    )
    df_actual = df_actual.filter(~condicion_claves_no_enteras)
    print(f"Filas restantes después Filtro 4: {df_actual.count()}")

    # -------------------------------------------------------
    # eliminar TODAS las facturas duplicadas (por invoice_line_id)
    # -------------------------------------------------------
    from pyspark.sql.window import Window
    from pyspark.sql.functions import count as f_count, date_format, when, lit, monotonically_increasing_id

    w_inv = Window.partitionBy("invoice_line_id")
    df_actual = df_actual.withColumn("dup_cnt", f_count("*").over(w_inv))
    dups_total = df_actual.filter(col("dup_cnt") > 1).select("invoice_line_id").distinct().count()
    print(f"Invoice_line_id con duplicados detectados: {dups_total}")

    # Mantener solo invoice_line_id con una sola fila (dup_cnt == 1)
    df_actual = df_actual.filter(col("dup_cnt") == 1).drop("dup_cnt")
    print(f"Filas tras eliminar facturas duplicadas: {df_actual.count()}")

    # date_key + fact_id surrogate
    df_silver_final = (
        df_actual
        .withColumn(
            "date_key",
            when(col("date").isNull(), lit(None).cast("int"))
            .otherwise(date_format(col("date"), "yyyyMMdd").cast("INT"))
        )
        .withColumn("fact_id", monotonically_increasing_id())
    )

    # reordenar columnas
    cols_order = [
        "fact_id", "invoice_line_id", "date", "date_key", "store_key", "store_name",
        "address", "city", "zipcode", "county", "latitude", "longitude",
        "category_code", "category_name", "vendor_key", "vendor_name",
        "product_key", "product_description", "pack", "bottle_volume_ml",
        "state_bottle_cost", "state_bottle_retail", "sale_bottles", "sale_dollars",
        "sale_liters", "sale_gallons", "_ingestion_timestamp", "_source_file_name"
    ]
    existing_cols = [c for c in cols_order if c in df_silver_final.columns]
    df_silver_final = df_silver_final.select(existing_cols)

    filas_finales = df_silver_final.count()
    print("--------------------------------------------------")
    print(f"Filas finales consistentes (sin duplicados): {filas_finales}")
    print("--- Fin del Filtrado de Consistencia ---")

    # chequeo de unicidad
    distinct_invoices = df_silver_final.select("invoice_line_id").distinct().count()
    if distinct_invoices != filas_finales:
        print(f"ADVERTENCIA: invoice_line_id no es único (filas={filas_finales}, distintos={distinct_invoices})")
    else:
        print("OK: invoice_line_id es único en Silver.")

    print("Post-Dedupe → filas finales Silver:", filas_finales)

except Exception as e:
    print(f"Error durante la transformación a Silver: {e}")
    dbutils.notebook.exit(f"Error en la transformación a Silver: {e}")


# COMMAND ----------

# MAGIC %md
# MAGIC ## 2.4. Escritura en Capa Silver
# MAGIC Guarda los datos limpios en una tabla Delta, usando MERGE

# COMMAND ----------

try:
    print(f"Upsert a Silver (idempotente) en {silver_table_full_name}...")

    # df_silver_final DEBE traer: invoice_line_id único, date_key, fact_id y tipos correctos
    # 1) Crear tabla si no existe (primera corrida)
    if not spark.catalog.tableExists(silver_table_full_name):
        (df_silver_final.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(silver_table_full_name))
        print("Tabla Silver creada y cargada (primera vez).")

    else:
        # 2) MERGE por invoice_line_id (Spark Connect-friendly)
        df_silver_final.createOrReplaceTempView("silver_chunk_view")

        spark.sql(f"""
        MERGE INTO {silver_table_full_name} AS t
        USING silver_chunk_view AS s
        ON t.invoice_line_id = s.invoice_line_id
        WHEN MATCHED THEN UPDATE SET
          -- NOTA: no actualizamos fact_id para no cambiar el surrogate existente
          t.date                 = s.date,
          t.date_key             = s.date_key,
          t.store_key            = s.store_key,
          t.store_name           = s.store_name,
          t.address              = s.address,
          t.city                 = s.city,
          t.zipcode              = s.zipcode,
          t.county               = s.county,
          t.latitude             = s.latitude,
          t.longitude            = s.longitude,
          t.category_code        = s.category_code,
          t.category_name        = s.category_name,
          t.vendor_key           = s.vendor_key,
          t.vendor_name          = s.vendor_name,
          t.product_key          = s.product_key,
          t.product_description  = s.product_description,
          t.pack                 = s.pack,
          t.bottle_volume_ml     = s.bottle_volume_ml,
          t.state_bottle_cost    = s.state_bottle_cost,
          t.state_bottle_retail  = s.state_bottle_retail,
          t.sale_bottles         = s.sale_bottles,
          t.sale_dollars         = s.sale_dollars,
          t.sale_liters          = s.sale_liters,
          t.sale_gallons         = s.sale_gallons,
          t._ingestion_timestamp = s._ingestion_timestamp,
          t._source_file_name    = s._source_file_name
        WHEN NOT MATCHED THEN INSERT (
          fact_id, invoice_line_id, date, date_key, store_key, store_name, address, city, zipcode,
          county, latitude, longitude, category_code, category_name, vendor_key, vendor_name,
          product_key, product_description, pack, bottle_volume_ml, state_bottle_cost,
          state_bottle_retail, sale_bottles, sale_dollars, sale_liters, sale_gallons,
          _ingestion_timestamp, _source_file_name
        ) VALUES (
          s.fact_id, s.invoice_line_id, s.date, s.date_key, s.store_key, s.store_name, s.address, s.city, s.zipcode,
          s.county, s.latitude, s.longitude, s.category_code, s.category_name, s.vendor_key, s.vendor_name,
          s.product_key, s.product_description, s.pack, s.bottle_volume_ml, s.state_bottle_cost,
          s.state_bottle_retail, s.sale_bottles, s.sale_dollars, s.sale_liters, s.sale_gallons,
          s._ingestion_timestamp, s._source_file_name
        )
        """)
        print("MERGE en Silver completado (por invoice_line_id).")

except Exception as e:
    print(f"Error durante la escritura en Silver: {e}")
    dbutils.notebook.exit(f"Error en la escritura en Silver: {e}")


# COMMAND ----------

# MAGIC %md
# MAGIC ## 2.5. Resultado del Procesamiento

# COMMAND ----------

print("Proceso Silver completado exitosamente.")
dbutils.notebook.exit("Proceso Silver completado exitosamente.")