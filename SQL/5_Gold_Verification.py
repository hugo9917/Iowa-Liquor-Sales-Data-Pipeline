# Databricks notebook source
# MAGIC %md
# MAGIC # Databricks notebook: 4_Gold_Validation_Audit.py
# MAGIC # Autor: Hugo Astorga
# MAGIC # Objetivo: Auditoría completa de la capa GOLD

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0) Widgets / Parámetros

# COMMAND ----------

dbutils.widgets.text("catalog", "iowa_project")
dbutils.widgets.text("gold_schema", "gold")
dbutils.widgets.text("silver_schema", "silver")

CATALOG = dbutils.widgets.get("catalog").strip()
GOLD    = dbutils.widgets.get("gold_schema").strip()
SILVER  = dbutils.widgets.get("silver_schema").strip()

fact_tbl   = f"{CATALOG}.{GOLD}.fact_ventas"
dim_tiempo = f"{CATALOG}.{GOLD}.dim_tiempo"
dim_tienda = f"{CATALOG}.{GOLD}.dim_tienda"
dim_prod   = f"{CATALOG}.{GOLD}.dim_producto"
dim_vendor = f"{CATALOG}.{GOLD}.dim_vendor"
silver_tbl = f"{CATALOG}.{SILVER}.sales_clean"

print("Using:")
print("  FACT:", fact_tbl)
print("  DIMS:", dim_tiempo, dim_tienda, dim_prod, dim_vendor)
print("  SILVER:", silver_tbl)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1) Helpers de auditoría

# COMMAND ----------

from pyspark.sql.functions import col, lower, trim

# Tabla de categorías
df_cat = spark.table("iowa_project.gold.dim_producto") \
    .select("product_key", trim(lower(col("category_name"))).alias("category_name"))

# Patrones numéricos permitidos (podés agregar más si aparecen categorías válidas con números)
allowed_num_patterns = [
    r"^\s*100\s*%\s*agave\s*tequila\s*$"
]

# Filtrar filas que tienen dígitos
df_with_digits = df_cat.filter(col("category_name").rlike(r"\d"))

# Dejar sólo las que NO matchean la whitelist
cond_not_whitelisted = None
for p in allowed_num_patterns:
    this = ~col("category_name").rlike(p)
    cond_not_whitelisted = this if cond_not_whitelisted is None else (cond_not_whitelisted & this)

df_sus = df_with_digits.filter(cond_not_whitelisted)

print("Filas sospechosas (dígitos no permitidos):", df_sus.count())
df_sus.show(50, truncate=False)


# COMMAND ----------

# MAGIC %md
# MAGIC ## 2) Existencia y conteos

# COMMAND ----------

from pyspark.sql.functions import col, isnan, when, regexp_replace

# 1️⃣ Cargamos la tabla Gold de productos y ventas (ajustá el nombre si corresponde)
df_prod = spark.table("iowa_project.gold.dim_producto")
df_fact = spark.table("iowa_project.gold.fact_ventas")

# --- CHEQUEO 1: category_name con números ---
df_bad_category = df_prod.filter(col("category_name").rlike(r"\d"))
print(f"Filas con números en category_name: {df_bad_category.count()}")
df_bad_category.select("product_key", "product_description", "category_name").show(20, truncate=False)

# --- CHEQUEO 2: sale_dollars no numérico ---
# Reemplazamos comas y espacios, y tratamos de castear a float
df_bad_sales = (
    df_fact
    .withColumn("sale_dollars_clean", regexp_replace(col("sale_dollars").cast("string"), ",", ""))
    .filter(~col("sale_dollars_clean").rlike(r"^\d+(\.\d+)?$"))
)

print(f"Filas con valores no numéricos en sale_dollars: {df_bad_sales.count()}")
df_bad_sales.select("fact_id", "invoice_line_id", "sale_dollars", "_source_file_name").show(20, truncate=False)


# COMMAND ----------

# MAGIC %md
# MAGIC ## 3) Unicidad y nulos clave

# COMMAND ----------

df_fact = spark.read.table(fact_tbl)

total = df_fact.count()
fact_id_uni = df_fact.select("fact_id").distinct().count() if "fact_id" in df_fact.columns else None
bk_uni      = df_fact.select("bk").distinct().count() if "bk" in df_fact.columns else None
bk_nulls    = df_fact.filter(F.col("bk").isNull()).count() if "bk" in df_fact.columns else None

record("UNIQ_fact_id", fact_id_uni == total, total_rows=total, distinct_fact_id=fact_id_uni)
record("UNIQ_bk", bk_uni == total and bk_nulls == 0, total_rows=total, distinct_bk=bk_uni, bk_nulls=bk_nulls)

# Nulos en FKs
fk_cols = ["date_key", "store_key", "product_key", "vendor_key"]
nulls = {c: df_fact.filter(F.col(c).isNull()).count() for c in fk_cols}
record("NULL_FKs", all(v == 0 for v in nulls.values()), **{f"null_{k}": v for k,v in nulls.items()})

# Tipos esperados (ligero)
schema_map = {f.name: f.dataType.simpleString() for f in df_fact.schema.fields}
record("DTYPES_fact_core", ("date_key" in schema_map and schema_map["date_key"] in ("int","bigint")), **schema_map)

# COMMAND ----------

# MAGIC %md
# MAGIC ##4) Medidas negativas + Margen

# COMMAND ----------

neg = (df_fact
    .select(
        F.sum(F.when(F.col("sale_bottles") < 0, 1).otherwise(0)).alias("neg_bottles"),
        F.sum(F.when(F.col("sale_dollars") < 0, 1).otherwise(0)).alias("neg_dollars"),
        F.sum(F.when(F.col("state_bottle_cost") < 0, 1).otherwise(0)).alias("neg_cost"),
        F.sum(F.when(F.col("state_bottle_retail") < 0, 1).otherwise(0)).alias("neg_retail")
    )
    .collect()[0]
    .asDict()
)
record("MEASURES_NEGATIVES", all(v == 0 for v in neg.values()), **neg)

# Margen: sale_dollars - cost*bottles (tolerancia 0.01)
marg_disc = df_fact.filter(
    F.abs(F.col("gross_margin_dollars") - (F.col("sale_dollars") - F.col("state_bottle_cost")*F.col("sale_bottles"))) > 0.01
).count()
record("MARGIN_CONSISTENCY", marg_disc == 0, discrepancias=marg_disc)


# COMMAND ----------

# MAGIC %md
# MAGIC ##5) Orphans (Fact vs Dims)

# COMMAND ----------

def orphan_count(fk_col: str, dim_tbl: str, dim_key: str) -> int:
    df_dim = spark.read.table(dim_tbl).select(dim_key).withColumnRenamed(dim_key, "k")
    return df_fact.select(fk_col).join(df_dim, F.col(fk_col) == F.col("k"), "left").filter(F.col("k").isNull()).count()

orph_date   = orphan_count("date_key",   dim_tiempo, "date_key")
orph_store  = orphan_count("store_key",  dim_tienda, "store_key")
orph_prod   = orphan_count("product_key",dim_prod,   "product_key")
orph_vendor = orphan_count("vendor_key", dim_vendor, "vendor_key")

record("FK_ORPHANS", orph_date==0 and orph_store==0 and orph_prod==0 and orph_vendor==0,
       orphans_date=orph_date, orphans_store=orph_store, orphans_product=orph_prod, orphans_vendor=orph_vendor)

# =============== 6) Paridad BK Silver vs Gold ===============
df_silver = spark.read.table(silver_tbl)
bk_silver = df_silver.select("bk").distinct().count() if "bk" in df_silver.columns else None
bk_gold   = df_fact.select("bk").distinct().count() if "bk" in df_fact.columns else None
record("BK_PARITY_SILVER_GOLD", bk_silver == bk_gold, bk_silver=bk_silver, bk_gold=bk_gold)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6) Paridad BK Silver vs Gold

# COMMAND ----------

df_silver = spark.read.table(silver_tbl)
bk_silver = df_silver.select("bk").distinct().count() if "bk" in df_silver.columns else None
bk_gold   = df_fact.select("bk").distinct().count() if "bk" in df_fact.columns else None
record("BK_PARITY_SILVER_GOLD", bk_silver == bk_gold, bk_silver=bk_silver, bk_gold=bk_gold)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7) Chequeos semánticos (dimensiones)

# COMMAND ----------

df_prod = spark.read.table(dim_prod)
df_vendor = spark.read.table(dim_vendor)

# 7.1 Nombres numéricos (debería ser 0)
cat_num = df_prod.filter(F.col("category_name").rlike("^[0-9]+$")).select("category_name").distinct().count()
vend_num = df_vendor.filter(F.col("vendor_name").rlike("^[0-9]+$")).select("vendor_name").distinct().count()
record("SEM_NUMERIC_NAMES", cat_num==0 and vend_num==0, category_name_numeric=cat_num, vendor_name_numeric=vend_num)

# 7.2 Outliers de pack / bottle_volume_ml
pack_out  = df_prod.filter((F.col("pack") <= 0) | (F.col("pack") > 100)).count()
bvol_out  = df_prod.filter((F.col("bottle_volume_ml") <= 0) | (F.col("bottle_volume_ml") > 20000)).count()
record("SEM_OUTLIERS_PACK", pack_out==0, outliers_pack=pack_out)
record("SEM_OUTLIERS_BOTTLE_VOLUME", bvol_out==0, outliers_bottle_volume=bvol_out)

# (Opcional) Mostrar top categorías para inspección manual
top_cat = (df_prod.groupBy("category_name").count().orderBy(F.desc("count")))
display(top_cat.limit(20))

# (Opcional) Listar outliers de volumen para inspección si existen
if bvol_out > 0:
    outliers_df = (df_prod
        .filter((F.col("bottle_volume_ml") <= 0) | (F.col("bottle_volume_ml") > 20000))
        .select("product_key","product_description","category_name","bottle_volume_ml")
        .orderBy(F.desc("bottle_volume_ml"))
    )
    display(outliers_df.limit(50))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8) Distribución temporal

# COMMAND ----------

df_time = spark.read.table(dim_tiempo)
df_month = (df_fact.join(df_time, "date_key")
                  .groupBy("year","month")
                  .agg(F.count("*").alias("rows"), F.round(F.sum("sale_dollars"),2).alias("sales"))
                  .orderBy("year","month"))
display(df_month)
record("TIME_DISTRIBUTION_PRESENT", df_month.count()>0, months=df_month.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9) Resumen PASS/FAIL

# COMMAND ----------

show_summary()

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   MIN(sale_dollars) AS min_venta_usd,
# MAGIC   MAX(sale_dollars) AS max_venta_usd,
# MAGIC   AVG(sale_dollars) AS avg_venta_usd,
# MAGIC   
# MAGIC   MIN(sale_bottles) AS min_botellas,
# MAGIC   MAX(sale_bottles) AS max_botellas,
# MAGIC   AVG(sale_bottles) AS avg_botellas,
# MAGIC   
# MAGIC   MIN(gross_margin_dollars) AS min_margen_usd,
# MAGIC   MAX(gross_margin_dollars) AS max_margen_usd,
# MAGIC   AVG(gross_margin_dollars) AS avg_margen_usd,
# MAGIC   
# MAGIC   COUNT_IF(gross_margin_dollars < 0) AS count_margen_negativo
# MAGIC   
# MAGIC FROM fact_ventas;

# COMMAND ----------

# MAGIC %md
# MAGIC