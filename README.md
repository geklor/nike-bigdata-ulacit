# Nike Global Catalogue 2026 — Big Data Pipeline en AWS

**Proyecto Final — Datos Masivos | ULACIT**  
**Estudiante:** Geklor Patch Herrera Marchena  
**Profesor:** Esteban Vega Retana  
**Fecha:** Abril 2026

---

## Descripción

Pipeline serverless en AWS para centralizar, limpiar y analizar el catálogo global de productos Nike 2026, abarcando 45 países, más de 1.4 millones de registros y un volumen de ~880 MB. El objetivo es identificar disparidades de precios entre mercados, categorías deportivas con mayor índice de descuento y la relación entre disponibilidad de producto y política de descuentos.

---

## Arquitectura

```
Usuario (Local)
      │
      ▼
Amazon S3 /raw          ← CSV original (880 MB)
      │
      ▼
AWS Glue DataBrew        ← ETL: limpieza, filtrado, normalización USD
      │
      ▼
Amazon S3 /processed     ← Parquet optimizado (~200 MB)
      │
      ▼
AWS Glue Crawler         ← Cataloga el esquema en Glue Data Catalog
      │
      ▼
Amazon Athena            ← Consultas SQL analíticas
      │
      ▼
Amazon QuickSight        ← Dashboards y gráficas
```

**Servicios AWS utilizados:** S3, Glue DataBrew, Glue Crawler, Glue Data Catalog, Athena, QuickSight

---

## Estructura del Repositorio

```
nike-bigdata-ulacit/
├── scripts/
│   ├── nike_etl_pipeline.py     ← Pipeline ETL local (pandas)
│   └── athena_queries.sql       ← Queries SQL para Amazon Athena
├── output/
│   ├── charts/                  ← Gráficas generadas (.png)
│   └── data/                    ← Tablas de resultados (.csv)
├── docs/
│   └── informe_tecnico.docx     ← Informe técnico Entrega 2
└── README.md
```

---

## Dataset

- **Nombre:** Nike Global Catalogue 2026 (45 countries)
- **Fuente:** Kaggle — [ver dataset](https://www.kaggle.com/datasets/bsthere/nike-global-catalogue-2026)
- **Tamaño:** ~880 MB (CSV) / ~200 MB (Parquet procesado)
- **Registros:** 1.4 millones+
- **Columnas:** 35 (25 tras limpieza)

> El archivo CSV no se incluye en el repositorio por su tamaño. Descargarlo directamente desde el enlace de Kaggle y colocarlo en la raíz del proyecto.

---

## Transformaciones ETL Aplicadas

| Transformación | Descripción |
|---|---|
| Eliminación de columnas | Se eliminan 10 columnas de metadatos irrelevantes: `product_url`, `canonical_url`, `image_url`, `gtin`, entre otras |
| Imputación de valores nulos | `sale_price_local` nulo se rellena con `price_local` |
| Normalización de precios | Se agrega columna `price_usd` con conversión a dólares por `country_code` |
| Limpieza de `sport_tags` | Normalización a minúsculas, nulos reemplazados por `"untagged"` |
| Filtrado de registros inválidos | Se eliminan registros con `price_local <= 0` o `discount_pct > 100` |
| Exportación a Parquet | Compresión Snappy, lectura columnar optimizada para Athena |

---

## Preguntas Analíticas

### Q1 — Disparidad de precios entre US, MX y UE
Variación porcentual del precio promedio del mismo `model_number` entre los tres mercados, identificando los modelos con mayor brecha regional.

### Q2 — Estrategia de descuentos por categoría deportiva
Ranking global de `sport_tags` por índice de descuento promedio y mapa de agresividad comercial por país.

### Q3 — Disponibilidad vs descuento en calzado M/F
Análisis de la relación entre `availability_level` y `discount_pct` en la subcategoría de calzado para segmentos masculino y femenino.

---

## Cómo Ejecutar el Pipeline Local

### Requisitos
```bash
pip install pandas pyarrow matplotlib seaborn
```

### Ejecución
```bash
python scripts/nike_etl_pipeline.py \
  --input nike_global_catalogue_2026.csv \
  --output ./output
```

El script genera automáticamente:
- `output/data/nike_catalogue_processed.parquet` — dataset limpio
- `output/data/agg_*.csv` — tablas de agregación
- `output/data/result_*.csv` — resultados analíticos
- `output/charts/grafica1_precio_promedio_por_pais.png`
- `output/charts/grafica2_descuento_por_sport_tag.png`
- `output/charts/grafica3_histograma_descuentos.png`

---

## Ejecución en AWS

1. **S3:** Subir el CSV a `s3://nike-catalogue-2026/raw/`
2. **Glue DataBrew:** Crear dataset apuntando a `/raw/`, diseñar Recipe con las transformaciones documentadas en `nike_etl_pipeline.py`, ejecutar Job con output a `/processed/` en formato Parquet
3. **Glue Crawler:** Apuntar a `/processed/`, ejecutar para crear tabla en `nike_db`
4. **Athena:** Ejecutar queries de `athena_queries.sql` con output a `/results/`
5. **QuickSight:** Conectar a Athena, crear dataset `nike_db.nike_catalogue_processed`, generar las 3 visualizaciones

---

## Gráficas Generadas

| Gráfica | Tipo | Descripción |
|---|---|---|
| Gráfica 1 | Barras horizontales | Precio promedio USD por país (Top 15) |
| Gráfica 2 | Barras horizontales | Top 10 sport_tags por índice de descuento global |
| Gráfica 3 | Histograma | Distribución del porcentaje de descuento en productos en oferta |

---

## Estimación de Costos AWS (Free Tier)

| Servicio | Uso estimado | Costo |
|---|---|---|
| Amazon S3 | ~1.2 GB (raw + processed) | $0.00 (dentro de 5 GB free) |
| Glue DataBrew | ~6 sesiones + 1 job | $0.00 (dentro de 40 sesiones free) |
| Amazon Athena | < 10 GB escaneados | $0.00 (dentro de 5 TB free) |
| QuickSight | 1 usuario autor | $0.00 (30 días de prueba) |

---

## Autor

**Geklor Patch Herrera Marchena**  
Universidad Latinoamericana de Ciencias y Tecnología (ULACIT)  
Curso: Datos Masivos — Abril 2026
