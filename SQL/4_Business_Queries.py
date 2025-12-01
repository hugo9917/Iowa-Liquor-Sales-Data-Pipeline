# Databricks notebook source
# MAGIC %md
# MAGIC MAGIC %md
# MAGIC # 4. Consultas de Negocio (Capa Gold)
# MAGIC **Propósito:** Este notebook responde a las preguntas de negocio clave definidas en el proyecto.
# MAGIC
# MAGIC **Fuente de Datos:** Todas las consultas se ejecutan contra el Modelo Estrella (tablas `fact_ventas` y `dim_*`) en el esquema `gold`.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC MAGIC %md
# MAGIC ## 4.1. Configuración de Parámetros
# MAGIC Definición de widgets para parametrizar el catálogo y esquema.

# COMMAND ----------

# MAGIC %sql
# MAGIC USE CATALOG iowa_project;
# MAGIC USE SCHEMA gold;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4.2. Análisis de Rendimiento y Tendencias de Ventas
# MAGIC Este apartado responde a las preguntas sobre el rendimiento general, las tendencias y los rankings.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Pregunta 1: Tendencias Temporales
# MAGIC **Pregunta:** ¿Cuál es el crecimiento o decrecimiento de las ventas (sale_dollars) por mes y año?

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   t.year,
# MAGIC   t.month,
# MAGIC   SUM(f.sale_dollars) AS total_sales
# MAGIC FROM
# MAGIC   fact_ventas f
# MAGIC   JOIN dim_tiempo t ON f.date_key = t.date_key
# MAGIC GROUP BY
# MAGIC   t.year,
# MAGIC   t.month
# MAGIC ORDER BY
# MAGIC   t.year,
# MAGIC   t.month;

# COMMAND ----------

# MAGIC %md
# MAGIC # 1. Análisis de los datos
# MAGIC La tendencia de los datos del CSV:
# MAGIC
# MAGIC - Estacionalidad: Parece haber un fuerte patrón estacional, con ventas que generalmente alcanzan su punto máximo hacia fin de año (octubre, noviembre, diciembre) y a menudo tienen una caída en los primeros meses (enero, febrero). Esto es común en las ventas de licores debido a las fiestas.
# MAGIC
# MAGIC - Tendencia General: No parece haber una tendencia general dramática al alza o a la baja en todo el período, sino más bien fluctuaciones año tras año, consistentes con los patrones estacionales.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Pregunta 2: Ranking de Puntos de Venta
# MAGIC **Pregunta:** ¿Cuáles son las tiendas y condados con mayores volúmenes de venta? (Top 20)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   t.store_name,
# MAGIC   t.city,
# MAGIC   t.county,
# MAGIC   SUM(f.sale_dollars) AS total_sales
# MAGIC FROM
# MAGIC   fact_ventas f
# MAGIC   JOIN dim_tienda t ON f.store_key = t.store_key
# MAGIC GROUP BY
# MAGIC   t.store_name,
# MAGIC   t.city,
# MAGIC   t.county
# MAGIC ORDER BY
# MAGIC   total_sales DESC
# MAGIC LIMIT
# MAGIC   20;

# COMMAND ----------

# MAGIC %md
# MAGIC # 2. Análisis de los Datos
# MAGIC - Top Tiendas: Identifica claramente las tiendas con mayores ventas reportadas. "HY-VEE #3 / BDI / DES MOINES" lidera significativamente, seguida por "CENTRAL CITY 2".
# MAGIC - Distribución: Se observa claramente la dominancia de las primeras tiendas (especialmente las dos primeras) en comparación con las demás del Top 20.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Pregunta 3: Comportamiento de Categorías
# MAGIC **Pregunta:** ¿Cuáles son las categorías de productos (category_name) más vendidas? (Top 10)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   p.category_name,
# MAGIC   SUM(f.sale_dollars) AS total_sales,
# MAGIC   SUM(f.sale_bottles) AS total_bottles_sold
# MAGIC FROM
# MAGIC   fact_ventas f
# MAGIC   JOIN dim_producto p ON f.product_key = p.product_key
# MAGIC GROUP BY
# MAGIC   p.category_name
# MAGIC ORDER BY
# MAGIC   total_sales DESC
# MAGIC LIMIT
# MAGIC   10;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Calcular crecimiento absoluto de ventas 2024 vs 2023 por categoría (Top 10)
# MAGIC WITH SalesByCatYear AS (
# MAGIC   -- Calcular ventas totales por categoría y año
# MAGIC   SELECT
# MAGIC     p.category_name,
# MAGIC     t.year,
# MAGIC     SUM(f.sale_dollars) AS yearly_sales
# MAGIC   FROM
# MAGIC     fact_ventas f
# MAGIC     JOIN dim_producto p ON f.product_key = p.product_key
# MAGIC     JOIN dim_tiempo t ON f.date_key = t.date_key
# MAGIC   WHERE
# MAGIC     t.year IN (2023, 2024) -- Años a comparar
# MAGIC     AND p.category_name IS NOT NULL -- Excluir categorías nulas
# MAGIC   GROUP BY
# MAGIC     p.category_name,
# MAGIC     t.year
# MAGIC ),
# MAGIC SalesComparison AS (
# MAGIC   -- Pivotar ventas por año
# MAGIC   SELECT
# MAGIC     cat_year.category_name,
# MAGIC     SUM(CASE WHEN cat_year.year = 2023 THEN cat_year.yearly_sales ELSE 0 END) AS sales_2023,
# MAGIC     SUM(CASE WHEN cat_year.year = 2024 THEN cat_year.yearly_sales ELSE 0 END) AS sales_2024
# MAGIC   FROM SalesByCatYear cat_year
# MAGIC   GROUP BY cat_year.category_name
# MAGIC )
# MAGIC -- Calcular crecimiento y mostrar Top 10
# MAGIC SELECT
# MAGIC   sc.category_name,
# MAGIC   sc.sales_2023,
# MAGIC   sc.sales_2024,
# MAGIC   (sc.sales_2024 - sc.sales_2023) AS absolute_growth_dollars
# MAGIC FROM SalesComparison sc
# MAGIC -- Opcional: Filtrar si las ventas base son muy bajas
# MAGIC -- WHERE sc.sales_2023 > 1000 
# MAGIC ORDER BY
# MAGIC   absolute_growth_dollars DESC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC # 3. Análisis de los Datos
# MAGIC - Las categorias de mayor crecimiento entre 2023 y 2024 fueron AMERICAN CORDIALS & LIQUEURS
# MAGIC CINNAMON SCHNAPPS
# MAGIC MISCELLANEOUS SCHNAPPS
# MAGIC - Las Categorias de mayores ventas CANADIAN WHISKIES,
# MAGIC AMERICAN VODKAS, SPICED RUM

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4.3. Análisis de Rentabilidad (Gross Margin)
# MAGIC Este apartado responde a las preguntas sobre el margen de beneficio bruto.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Pregunta 4: Cálculo de Margen Bruto por Categoría y Vendedor
# MAGIC **Pregunta:** ¿Cuál es el margen de beneficio bruto (`gross_margin_dollars`) por categoría y vendedor? (Top 20)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     p.category_name,
# MAGIC     v.vendor_name,
# MAGIC     SUM((f.state_bottle_retail - f.state_bottle_cost) * f.sale_bottles) AS total_gross_margin,
# MAGIC     ROUND(AVG(((f.state_bottle_retail - f.state_bottle_cost) / f.state_bottle_cost) * 100), 2) AS avg_margin_percent
# MAGIC FROM fact_ventas f
# MAGIC JOIN dim_producto p
# MAGIC     ON f.product_key = p.product_key
# MAGIC JOIN dim_vendor v
# MAGIC     ON f.vendor_key = v.vendor_key
# MAGIC WHERE f.state_bottle_cost > 0
# MAGIC GROUP BY p.category_name, v.vendor_name
# MAGIC ORDER BY total_gross_margin DESC;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT category_name, vendor_name, product_description,
# MAGIC        SUM((state_bottle_retail - state_bottle_cost) * sale_bottles) AS product_margin
# MAGIC FROM fact_ventas f
# MAGIC JOIN dim_producto p ON f.product_key = p.product_key
# MAGIC JOIN dim_vendor v ON f.vendor_key = v.vendor_key
# MAGIC WHERE f.state_bottle_cost > 0
# MAGIC GROUP BY category_name, vendor_name, product_description
# MAGIC ORDER BY product_margin DESC;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC # Conclusión del Análisis de Márgenes
# MAGIC
# MAGIC El análisis combinado por categoría/vendedor y por producto revela una estructura de rentabilidad altamente concentrada en un grupo reducido de marcas y categorías premium.
# MAGIC
# MAGIC Los mayores márgenes totales se encuentran en las categorías Canadian Whiskies, Spiced Rum y Whiskey Liqueur, con DIAGEO AMERICAS, SAZERAC COMPANY INC y CONSTELLATION BRANDS INC como principales aportantes al margen bruto general.
# MAGIC
# MAGIC El margen promedio del 50 % se mantiene estable entre categorías y productos, reflejando una política de precios uniforme y una gestión eficiente de costos.
# MAGIC
# MAGIC A nivel de producto, destacan BLACK VELVET, CAPTAIN MORGAN SPICED RUM y TITO’S HANDMADE VODKA, que lideran el ranking de rentabilidad individual.
# MAGIC
# MAGIC Las categorías de Whiskies (en sus diferentes variantes) concentran más del 60 % del margen total, lo que confirma su relevancia estratégica en las ventas.
# MAGIC
# MAGIC Se observa que las variaciones en el margen total dependen principalmente del volumen vendido, más que de cambios en el porcentaje de margen unitario.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Pregunta 5: Análisis de Rentabilidad por Producto
# MAGIC **Pregunta:** ¿Cuáles son los productos individuales más rentables y cuál es su precio de venta promedio? (Top 20)

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH product_stats AS (
# MAGIC   SELECT
# MAGIC       p.category_name,
# MAGIC       v.vendor_name,
# MAGIC       p.product_description,
# MAGIC       SUM(f.sale_bottles) AS total_units,
# MAGIC       TRY_DIVIDE(SUM(f.state_bottle_retail * f.sale_bottles),
# MAGIC                  NULLIF(SUM(f.sale_bottles), 0)) AS avg_retail_price,
# MAGIC       SUM((f.state_bottle_retail - f.state_bottle_cost) * f.sale_bottles) AS total_margin
# MAGIC   FROM fact_ventas f
# MAGIC   JOIN dim_producto p ON f.product_key = p.product_key
# MAGIC   JOIN dim_vendor v ON f.vendor_key  = v.vendor_key
# MAGIC   WHERE f.state_bottle_cost > 0
# MAGIC   GROUP BY p.category_name, v.vendor_name, p.product_description
# MAGIC ),
# MAGIC category_stats AS (
# MAGIC   SELECT
# MAGIC       category_name,
# MAGIC       PERCENTILE_CONT(0.4) WITHIN GROUP (ORDER BY avg_retail_price) AS p40_price,
# MAGIC       PERCENTILE_CONT(0.6) WITHIN GROUP (ORDER BY avg_retail_price) AS p60_price,
# MAGIC       PERCENTILE_CONT(0.6) WITHIN GROUP (ORDER BY total_units) AS p60_units
# MAGIC   FROM product_stats
# MAGIC   GROUP BY category_name
# MAGIC )
# MAGIC SELECT
# MAGIC     p.category_name,
# MAGIC     p.vendor_name,
# MAGIC     p.product_description,
# MAGIC     ROUND(p.avg_retail_price,2) AS avg_price,
# MAGIC     p.total_units,
# MAGIC     ROUND(p.total_margin,2) AS total_margin,
# MAGIC     CASE
# MAGIC       WHEN p.avg_retail_price < c.p40_price AND p.total_units > c.p60_units
# MAGIC            THEN 'Subir precio (alto volumen, precio bajo)'
# MAGIC       WHEN p.avg_retail_price > c.p60_price AND p.total_units < c.p60_units
# MAGIC            THEN 'Bajar precio (bajo volumen, precio alto)'
# MAGIC       ELSE 'Mantener (precio equilibrado)'
# MAGIC     END AS price_recommendation
# MAGIC FROM product_stats p
# MAGIC JOIN category_stats c
# MAGIC   ON p.category_name = c.category_name
# MAGIC ORDER BY p.category_name, p.total_margin DESC;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC # Conclusión: Criterios de Sugerencia de Precios
# MAGIC
# MAGIC Las recomendaciones de ajuste de precios se basan en la relación entre el precio promedio ponderado de venta y el volumen total comercializado por producto dentro de cada categoría.
# MAGIC Este enfoque busca equilibrar rentabilidad y competitividad, aprovechando la sensibilidad observada en el análisis precio–volumen.
# MAGIC
# MAGIC - Subir precio: se sugiere para productos con alto volumen de ventas pero precio promedio bajo dentro de su categoría.
# MAGIC Estos artículos muestran una demanda estable o inelástica, por lo que un incremento moderado no afectaría significativamente las ventas y mejoraría el margen total.
# MAGIC
# MAGIC - Bajar precio: se recomienda para productos con bajo volumen de ventas y precio promedio alto.
# MAGIC En estos casos, una reducción estratégica podría estimular la demanda y aumentar la rotación del inventario sin comprometer la rentabilidad global.
# MAGIC
# MAGIC - Mantener precio: se aplica a productos cuyo precio y volumen están en equilibrio respecto a los percentiles medios de su categoría.
# MAGIC Representan un rango de estabilidad donde la relación entre costo, venta y margen es adecuada.

# COMMAND ----------

# MAGIC %md
# MAGIC