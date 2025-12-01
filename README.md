# Iowa Liquor Sales Data Pipeline

**Data Engineer Responsable:** Hugo Astorga

## 1. Introducción
El presente proyecto desarrolla un pipeline de datos integral basado en la arquitectura **Medallion (Bronze–Silver–Gold)** utilizando **Databricks** y **Delta Lake**.
El conjunto de datos fuente corresponde a las ventas de bebidas alcohólicas del estado de Iowa (Iowa Liquor Sales), proveniente de archivos CSV transaccionales.
El objetivo principal es transformar datos crudos en un modelo analítico confiable (**Star Schema**) que permita a los analistas obtener información clave sobre ventas, rentabilidad y desempeño de proveedores, garantizando calidad, trazabilidad e incrementalidad en cada etapa del proceso.

## 2. Objetivo General
Diseñar y automatizar un pipeline ELT en Databricks que transforme los datos crudos de ventas de Iowa en un Data Warehouse analítico (Modelo Estrella), optimizado para consultas de negocio.

## 3. Objetivos Específicos
1. Implementar una arquitectura Medallion con control de calidad en cada capa.
2. Diseñar un modelo dimensional (Star Schema) con una tabla de hechos (`fact_ventas`) y cuatro dimensiones (`dim_tiempo`, `dim_tienda`, `dim_producto`, `dim_vendor`).
3. Aplicar procesos de limpieza y validación que aseguren la consistencia y la integridad referencial.
4. Orquestar la ejecución automática mediante **Databricks Workflows**, con ejecuciones periódicas y trazabilidad completa.

## 4. Versionamiento
| Versión | Fecha | Autor | Descripción |
| :--- | :--- | :--- | :--- |
| 1.0 | 2025-10-21 | Hugo Astorga | Versión inicial |
| 1.1 | 2025-10-22 | Hugo Astorga | Revisión estructural y actualización del modelo Gold |
| 1.2 | 2025-10-25 | Hugo Astorga | Incorporación de resultados de negocio (NB4) |

## 5. Arquitectura de la Solución
### Flujo General
1. **Landing → Bronze**: Ingesta desde `/Volumes/iowa_project/bronze/raw_files/landing/`.
2. **Bronze → Silver**: Limpieza y validación en `sales_clean`.
3. **Silver → Gold**: Construcción del modelo estrella.
4. **Gold → SQL / Power BI**: Capa de consumo para reportes.

*(Ver diagrama de arquitectura en la documentación adjunta)*

## 6. Diagrama Lógico
Se implementa un modelo de datos lógico basado en Star Schema.

*(Ver diagrama lógico en la documentación adjunta)*

## 7. Naming Convention
| Tipo de Objeto | Nomenclatura | Ejemplo |
| :--- | :--- | :--- |
| Catálogo (UC) | `[proyecto]_project` | `iowa_project` |
| Esquemas (UC) | `bronze`, `silver`, `gold` | `iowa_project.gold` |
| Volúmenes (UC) | `[proposito]_files` | `raw_files` |
| Tablas (Bronze) | `[dataset]_raw` | `sales_raw` |
| Tablas (Silver) | `[dataset]_clean` | `sales_clean` |
| Tablas (Gold - Dim) | `dim_[entidad]` | `dim_producto` |
| Tablas (Gold - Fact) | `fact_[proceso]` | `fact_ventas` |
| Jobs (Workflows) | `Job_[Capa]_[Proceso]` | `Job_Bronze_Ingestion` |

## 8. Diseño Técnico
### 8.1 Tecnologías
- **Databricks**: Plataforma de procesamiento y orquestación.
- **Unity Catalog**: Gobernanza de datos (Catálogos, Esquemas, Volúmenes).
- **Spark (PySpark & SQL)**: Motor de procesamiento distribuido.
- **Delta Lake**: Formato de almacenamiento ACID.

### 8.2 Capas de Procesamiento
- **Capa Bronze**: Ingesta de CSV, registro de metadatos, persistencia en Delta (`sales_raw`).
- **Capa Silver**: Limpieza avanzada, manejo de nulos, tipificación, deduplicación (`sales_clean`).
- **Capa Gold**: Modelo dimensional Star Schema (`fact_ventas`, dimensiones SCD Tipo 1).

### 8.3 Modelo de Datos (Gold)
- **Fact**: `fact_ventas` (Granularidad: línea de factura).
- **Dimensiones**: `dim_tiempo`, `dim_tienda`, `dim_producto`, `dim_vendor`.

## 9. Automatización
La orquestación se realiza mediante **Databricks Workflows**:
- **Job Padre**: `Job_Orquestador_Iowa_ELT`
- **Jobs Hijos**: Ingestion, Cleansing, StarSchema.
- **Trigger**: Lunes a Viernes (09:00 y 18:00).

## 10. Manual de Uso
### Ejecución Manual
1. Cargar archivos `iowa_dataset_part_N.csv` en `/Volumes/iowa_project/bronze/raw_files/landing/`.
2. Ir a **Workflows** en Databricks y seleccionar `Job_Orquestador_Iowa_ELT`.
3. Hacer clic en **"Run now"**.

### Consultas (Analistas)
1. Abrir notebook de consultas (ej. `4_Business_Queries.sql`).
2. Ejecutar queries sobre `fact_ventas` y dimensiones en el catálogo `gold`.

## 11. Estructura del Repositorio
- `bronze/`: Scripts de ingestión.
- `silver/`: Scripts de limpieza y transformación.
- `gold/`: Scripts de modelado dimensional.
- `SQL/`: Consultas de negocio.
- `docs/`: Documentación adicional del proyecto.

---
**Conclusión Final:**
El pipeline cumple con los principios de una arquitectura medallion profesional: modularidad, calidad y escalabilidad. El resultado final es un modelo dimensional confiable y reutilizable para análisis de rentabilidad, precios y desempeño comercial.
