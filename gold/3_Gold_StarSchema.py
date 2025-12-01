# Databricks notebook source
# MAGIC %md
# MAGIC # 3. Carga a Capa Gold (Modelo Estrella)
# MAGIC **Propósito:** Este notebook transforma los datos limpios de la capa Silver (`sales_clean`) en un Modelo de Datos Estrella optimizado para consultas analíticas.
# MAGIC **Lógica de Transformación:**
# MAGIC * **Dimensiones (SCD Tipo 1):** Crea y actualiza (usando `MERGE`) las dimensiones `dim_tiempo`, `dim_tienda`, `dim_producto` y `dim_vendor`. Se aplica lógica de desduplicación (`groupBy`) para manejar múltiples actualizaciones en la fuente.
# MAGIC * **Hechos:** Crea y actualiza (usando `MERGE`) la tabla `fact_ventas`. Se calculan métricas clave como `gross_margin_dollars`.
# MAGIC * El uso de `MERGE` garantiza la idempotencia (se puede re-ejecutar sin duplicar datos).

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3.1. Configuración de Parámetros
# MAGIC  Definición de widgets para parametrizar el notebook.

# COMMAND ----------

# Definir los parámetros del notebook
dbutils.widgets.text("catalog", "iowa_project", "Catálogo Principal")
dbutils.widgets.text("silver_schema", "silver", "Esquema Silver")
dbutils.widgets.text("gold_schema", "gold", "Esquema Gold")
dbutils.widgets.text("silver_table", "sales_clean", "Tabla Origen en Silver")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3.2. Obtención de Parámetros e Imports
# MAGIC Se obtienen los parámetros y se importan las funciones de PySpark y Delta necesarias.
# MAGIC

# COMMAND ----------

from pyspark.sql.functions import col, date_format, year, month, dayofmonth, dayofweek, quarter, monotonically_increasing_id, when, expr, first, trim, row_number
from delta.tables import DeltaTable
import sys
from pyspark.sql.window import Window

try:
    # Obtener valores de los widgets
    catalog = dbutils.widgets.get("catalog")
    silver_schema = dbutils.widgets.get("silver_schema")
    gold_schema = dbutils.widgets.get("gold_schema")
    silver_table = dbutils.widgets.get("silver_table")

    # Definir nombres completos de tablas
    silver_table_full_name = f"{catalog}.{silver_schema}.{silver_table}"
    
    # Tarea: Impresión de mensajes
    print(f"Tabla Origen Silver: {silver_table_full_name}")
    print(f"Esquema Destino Gold: {catalog}.{gold_schema}")

    # Configurar el catálogo y esquema por defecto para SQL
    spark.sql(f"USE CATALOG {catalog}")
    spark.sql(f"USE SCHEMA {gold_schema}")

except Exception as e:
    # Tarea: Manejo de errores
    print(f"Error al configurar variables: {e}")
    dbutils.notebook.exit(f"Error al configurar variables: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3.3. Cargar Tabla Silver
# MAGIC  Se leen los datos limpios de `sales_clean` y se crea una vista temporal.

# COMMAND ----------

try:
    # Tarea: Lectura de la tabla Silver
    print(f"Leyendo {silver_table_full_name}...")
    df_silver = spark.read.table(silver_table_full_name)
    
    # Creamos una vista temporal para poder usarla en %sql si fuera necesario
    df_silver.createOrReplaceTempView("tv_sales_clean")
    
    # Tarea: Impresión de mensajes
    print("Lectura de Silver completada.")
except Exception as e:
    # Tarea: Manejo de errores
    print(f"Error al leer la tabla Silver: {e}")
    dbutils.notebook.exit(f"Error al leer la tabla Silver: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3.4. Dimensión: `dim_tiempo`
# MAGIC Se extraen las fechas únicas de los datos y se puebla la dimensión de tiempo. Se usa `MERGE` para evitar duplicados.
# MAGIC
# MAGIC

# COMMAND ----------

try:
    print("Procesando gold.dim_tiempo...")

    # 1) Crear tabla si no existe (en esquema GOLD)
    spark.sql("""
        CREATE TABLE IF NOT EXISTS gold.dim_tiempo (
            date_key INT NOT NULL,
            date DATE,
            year INT,
            month INT,
            day INT,
            quarter INT,
            day_of_week INT,
            day_name STRING,
            is_weekend BOOLEAN
        ) USING DELTA
    """)

    # 2) Extraer fechas únicas desde Silver (evitar nulos)
    df_dates = (
        df_silver
        .select(col("date"))
        .where(col("date").isNotNull())
        .distinct()
        .withColumn("date_key", date_format(col("date"), "yyyyMMdd").cast("int"))
        .withColumn("year", year(col("date")))
        .withColumn("month", month(col("date")))
        .withColumn("day", dayofmonth(col("date")))
        .withColumn("quarter", quarter(col("date")))
        .withColumn("day_of_week", dayofweek(col("date")))       # Spark: 1=Domingo, 7=Sábado
        .withColumn("day_name", date_format(col("date"), "EEEE")) # Nombre de día (depende de locale del cluster)
        .withColumn("is_weekend", when(dayofweek(col("date")).isin([1, 7]), True).otherwise(False))
    )

    # 3) MERGE idempotente por date_key (solo inserta si no existe)
    tgt = DeltaTable.forName(spark, "gold.dim_tiempo")
    (
        tgt.alias("t")
        .merge(
            df_dates.alias("s"),
            "t.date_key = s.date_key"
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

    print(f"dim_tiempo procesada. Filas nuevas potenciales: {df_dates.count()}")

    # 4) Checks rápidos
    dim = spark.table("gold.dim_tiempo")
    total = dim.count()
    uniq  = dim.select("date_key").distinct().count()
    print(f"Filas en gold.dim_tiempo: {total} | date_key únicos: {uniq}")
    if total != uniq:
        print("Hay claves repetidas en date_key (revisar fuente).")
    else:
        print("Clave date_key única en la dimensión tiempo.")

except Exception as e:
    print(f"Error procesando dim_tiempo: {e}")
    dbutils.notebook.exit(f"Error procesando dim_tiempo: {e}")


# COMMAND ----------

# MAGIC %md
# MAGIC ## 3.5. Dimensión: `dim_tienda` (SCD Tipo 1)
# MAGIC Se puebla la dimensión de tiendas. Se usa `groupBy` para desduplicar datos de la fuente y `MERGE` para implementar SCD Tipo 1 (actualizar si existe, insertar si no existe).
# MAGIC

# COMMAND ----------

try:
    print("Procesando gold.dim_tienda...")

    # 1) Crear tabla si no existe (en GOLD). Mantengo store_key como BK natural (INT).
    spark.sql("""
        CREATE TABLE IF NOT EXISTS gold.dim_tienda (
            store_key INT NOT NULL,
            store_name STRING,
            address STRING,
            city STRING,
            zipcode STRING,
            county STRING,
            latitude DECIMAL(18,15),
            longitude DECIMAL(18,15)
        ) USING DELTA
    """)

    # 2) Extraer y normalizar tiendas desde Silver
    df_tiendas = (
        df_silver
        .select(
            col("store_key").cast("int").alias("store_key"),
            trim(col("store_name")).alias("store_name"),
            trim(col("address")).alias("address"),
            trim(col("city")).alias("city"),
            trim(col("zipcode")).alias("zipcode"),
            trim(col("county")).alias("county"),
            col("latitude").cast("decimal(18,15)").alias("latitude"),
            col("longitude").cast("decimal(18,15)").alias("longitude")
        )
        .where(col("store_key").isNotNull())
        .groupBy("store_key")
        .agg(
            first("store_name", ignorenulls=True).alias("store_name"),
            first("address", ignorenulls=True).alias("address"),
            first("city", ignorenulls=True).alias("city"),
            first("zipcode", ignorenulls=True).alias("zipcode"),
            first("county", ignorenulls=True).alias("county"),
            first("latitude", ignorenulls=True).alias("latitude"),
            first("longitude", ignorenulls=True).alias("longitude")
        )
    )

    # 3) MERGE SCD Tipo 1 por store_key (idempotente)
    tgt = DeltaTable.forName(spark, "gold.dim_tienda")
    (
        tgt.alias("t")
        .merge(
            df_tiendas.alias("s"),
            "t.store_key = s.store_key"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

    # 4) Checks rápidos
    dim = spark.table("gold.dim_tienda")
    total = dim.count()
    uniq  = dim.select("store_key").distinct().count()
    print(f"Filas en gold.dim_tienda: {total} | store_key únicos: {uniq}")
    if total != uniq:
        print("Hay claves repetidas en store_key (revisar fuente).")
    else:
        print("store_key único en la dimensión tienda.")

except Exception as e:
    print(f"Error procesando dim_tienda: {e}")
    dbutils.notebook.exit(f"Error procesando dim_tienda: {e}")


# COMMAND ----------

# MAGIC %md
# MAGIC ## 3.6. Dimensión: `dim_producto` (SCD Tipo 1)
# MAGIC  Se puebla la dimensión de productos. Se usa `groupBy` para desduplicar y `MERGE` para SCD Tipo 1.
# MAGIC

# COMMAND ----------

try:
    print("Procesando gold.dim_producto...")

    # 1) Crear tabla si no existe (en GOLD) - ¡product_key ahora es STRING!
    spark.sql("""
        CREATE TABLE IF NOT EXISTS gold.dim_producto (
            product_key STRING NOT NULL,  -- CAMBIADO A STRING
            product_description STRING,
            category_code STRING,
            category_name STRING,
            pack INT,
            bottle_volume_ml INT
        ) USING DELTA
    """)

    # 2) Extraer y normalizar productos desde Silver - ¡SIN CAST a INT para product_key!
    df_productos = (
        df_silver
        .select(
            col("product_key").alias("product_key"), # QUITADO .cast("int")
            trim(col("product_description")).alias("product_description"),
            trim(col("category_code")).alias("category_code"),
            trim(col("category_name")).alias("category_name"),
            col("pack").cast("int").alias("pack"),
            col("bottle_volume_ml").cast("int").alias("bottle_volume_ml")
        )
        .where(col("product_key").isNotNull())
        .groupBy("product_key")
        .agg(
            first("product_description", ignorenulls=True).alias("product_description"),
            first("category_code", ignorenulls=True).alias("category_code"),
            first("category_name", ignorenulls=True).alias("category_name"),
            first("pack", ignorenulls=True).alias("pack"),
            first("bottle_volume_ml", ignorenulls=True).alias("bottle_volume_ml")
        )
    )

    # 3) MERGE SCD Tipo 1 por product_key (idempotente)
    tgt = DeltaTable.forName(spark, "gold.dim_producto")
    (
        tgt.alias("t")
        .merge(
            df_productos.alias("s"),
            "t.product_key = s.product_key" # La comparación de STRING funciona bien
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

    # 4) Checks rápidos
    dim = spark.table("gold.dim_producto")
    total = dim.count()
    uniq  = dim.select("product_key").distinct().count()
    print(f"Filas en gold.dim_producto: {total} | product_key únicos: {uniq}")
    if total != uniq:
        print("Hay claves repetidas en product_key (revisar fuente).")
    else:
        print("product_key único en la dimensión producto.")

except Exception as e:
    print(f"Error procesando dim_producto: {e}")
    dbutils.notebook.exit(f"Error procesando dim_producto: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3.7. Dimensión: `dim_vendor` (SCD Tipo 1)
# MAGIC Se puebla la dimensión de vendedores. Se usa `groupBy` para desduplicar y `MERGE` para SCD Tipo 1.
# MAGIC

# COMMAND ----------

try:
    print("Procesando gold.dim_vendor...")

    # 1) Crear tabla si no existe (en GOLD) con vendor_key INT
    spark.sql("""
        CREATE TABLE IF NOT EXISTS gold.dim_vendor (
            vendor_key STRING NOT NULL,
            vendor_name STRING
        ) USING DELTA
    """)

    # 2) Extraer y normalizar vendors desde Silver
    df_vendors = (
        df_silver
        .select(
            col("vendor_key").alias("vendor_key"),
            trim(col("vendor_name")).alias("vendor_name")
        )
        .where(col("vendor_key").isNotNull())
        .groupBy("vendor_key")
        .agg(
            first("vendor_name", ignorenulls=True).alias("vendor_name")
        )
    )

    # 3) MERGE SCD Tipo 1 por vendor_key (idempotente)
    tgt = DeltaTable.forName(spark, "gold.dim_vendor")
    (
        tgt.alias("t")
        .merge(
            df_vendors.alias("s"),
            "t.vendor_key = s.vendor_key"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

    # 4) Checks rápidos
    dim = spark.table("gold.dim_vendor")
    total = dim.count()
    uniq  = dim.select("vendor_key").distinct().count()
    print(f"Filas en gold.dim_vendor: {total} | vendor_key únicos: {uniq}")
    if total != uniq:
        print("Hay claves repetidas en vendor_key (revisar fuente).")
    else:
        print("vendor_key único en la dimensión vendor.")

except Exception as e:
    print(f"Error procesando dim_vendor: {e}")
    dbutils.notebook.exit(f"Error procesando dim_vendor: {e}")


# COMMAND ----------

# MAGIC %md
# MAGIC ## 3.8 Creación y Carga de la Tabla `fact_ventas` (Capa Gold)
# MAGIC
# MAGIC **Propósito:**  
# MAGIC Esta celda implementa el proceso de construcción y actualización idempotente de la tabla de hechos `gold.fact_ventas`.  
# MAGIC A partir de los datos limpios de la capa Silver, se generan los registros finales del modelo estrella, incluyendo el cálculo del margen bruto y el control de duplicados.
# MAGIC

# COMMAND ----------

try:
    print("Verificando/creando tabla Gold...")

    # 1) Crear tabla si no existe (sin BK)
    spark.sql("""
    CREATE TABLE IF NOT EXISTS gold.fact_ventas (
      fact_id BIGINT GENERATED ALWAYS AS IDENTITY,   -- Surrogate Key
      invoice_line_id STRING NOT NULL,
      date_key INT,
      store_key INT,
      product_key STRING,
      vendor_key STRING,
      state_bottle_cost DECIMAL(10,2),
      state_bottle_retail DECIMAL(10,2),
      sale_bottles INT,
      sale_dollars DECIMAL(10,2),
      sale_liters DECIMAL(10,2),
      gross_margin_dollars DECIMAL(12,2)
    ) USING DELTA
    """)

    print("Preparando DataFrame fuente (df_fact) a partir de Silver (dedupe por invoice_line_id)...")

    # Usa el DF limpio final de Silver
    # (si tu variable se llama distinto, cambiala aquí)
    df_src = df_silver

    # Deduplicar por invoice_line_id quedándose con el registro más nuevo
    w = Window.partitionBy("invoice_line_id").orderBy(col("_ingestion_timestamp").desc())
    df_src = (
        df_src
        .withColumn("rn", row_number().over(w))
        .filter(col("rn") == 1)
        .drop("rn")
    )

    # Mapear y calcular margen
    df_fact = (
        df_src
        .select(
            "invoice_line_id",
            "date_key",
            col("store_key").cast("int").alias("store_key"),
            col("product_key").alias("product_key"),
            col("vendor_key").alias("vendor_key"),
            col("state_bottle_cost").cast("decimal(10,2)").alias("state_bottle_cost"),
            col("state_bottle_retail").cast("decimal(10,2)").alias("state_bottle_retail"),
            col("sale_bottles").cast("int").alias("sale_bottles"),
            col("sale_dollars").cast("decimal(10,2)").alias("sale_dollars"),
            col("sale_liters").cast("decimal(10,2)").alias("sale_liters")
        )
        .withColumn(
            "gross_margin_dollars",
            (col("sale_dollars") - (col("state_bottle_cost") * col("sale_bottles"))).cast("decimal(12,2)")
        )
    )

    print("MERGE por invoice_line_id (idempotente) sobre gold.fact_ventas...")

    gold_tbl = DeltaTable.forName(spark, "gold.fact_ventas")

    insert_values = {
        "invoice_line_id": "s.invoice_line_id",
        "date_key": "s.date_key",
        "store_key": "s.store_key",
        "product_key": "s.product_key",
        "vendor_key": "s.vendor_key",
        "state_bottle_cost": "s.state_bottle_cost",
        "state_bottle_retail": "s.state_bottle_retail",
        "sale_bottles": "s.sale_bottles",
        "sale_dollars": "s.sale_dollars",
        "sale_liters": "s.sale_liters",
        "gross_margin_dollars": "s.gross_margin_dollars",
    }

    (
        gold_tbl.alias("t")
        .merge(
            df_fact.alias("s"),
            "t.invoice_line_id = s.invoice_line_id"
        )
        .whenMatchedUpdate(set=insert_values)
        .whenNotMatchedInsert(values=insert_values)
        .execute()
    )

    print("MERGE completado. Validando SK y conteos...")

    df_gold = spark.table("gold.fact_ventas")
    total_gold = df_gold.count()
    distinct_sk = df_gold.select("fact_id").distinct().count()
    distinct_invoices = df_gold.select("invoice_line_id").distinct().count()
    print(f"Filas en Gold: {total_gold} | fact_id únicos: {distinct_sk} | invoice_line_id únicos: {distinct_invoices}")

    if total_gold != distinct_sk:
        print("Posibles duplicados de SK (fact_id).")
    else:
        print("SK (fact_id) únicos en Gold.")

except Exception as e:
    print(f"Error procesando Gold: {e}")
    dbutils.notebook.exit(f"Error procesando Gold: {e}")


# COMMAND ----------

# MAGIC %md
# MAGIC ## 3.9. Resultado del Procesamiento

# COMMAND ----------

print("Proceso Gold (Modelo Estrella) completado exitosamente.")
dbutils.notebook.exit("Proceso Gold (Modelo Estrella) completado exitosamente.")