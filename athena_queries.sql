-- =============================================================================
-- Nike Global Catalogue 2026 — Queries SQL (Amazon Athena)
-- Proyecto: Datos Masivos | ULACIT
-- Estudiante: Geklor Patch Herrera Marchena
-- Base de datos: nike_db | Tabla: nike_catalogue_processed
-- =============================================================================
-- INSTRUCCIONES:
--   1. Ejecutar el Glue Crawler sobre s3://nike-catalogue-2026/processed/
--   2. En Athena, seleccionar la base de datos: nike_db
--   3. Correr cada query en orden. Los resultados se guardan en /results/
-- =============================================================================


-- ─────────────────────────────────────────────────────────────────────────────
-- QUERY 0: Validación del esquema (ejecutar primero)
-- ─────────────────────────────────────────────────────────────────────────────
SELECT
    COUNT(*)                          AS total_registros,
    COUNT(DISTINCT country_code)      AS total_paises,
    COUNT(DISTINCT model_number)      AS modelos_unicos,
    COUNT(DISTINCT sport_tags)        AS sport_tags_unicos,
    AVG(price_usd)                    AS precio_usd_promedio,
    AVG(discount_pct)                 AS descuento_promedio,
    MIN(snapshot_date)                AS fecha_inicio,
    MAX(snapshot_date)                AS fecha_fin
FROM nike_db.nike_catalogue_processed;


-- ─────────────────────────────────────────────────────────────────────────────
-- QUERY 1 — Análisis de Disparidad de Precios
-- Pregunta: ¿Cuál es la variación porcentual del precio promedio del mismo
--           model_number entre US, MX y países de la Unión Europea?
-- ─────────────────────────────────────────────────────────────────────────────
WITH precios_region AS (
    SELECT
        model_number,
        -- Asignar región
        CASE
            WHEN country_code = 'US' THEN 'US'
            WHEN country_code = 'MX' THEN 'MX'
            WHEN country_code IN ('DE','FR','ES','IT','NL','PT','BE','AT') THEN 'EU'
            ELSE NULL
        END AS region,
        AVG(price_usd) AS precio_promedio_usd
    FROM nike_db.nike_catalogue_processed
    WHERE country_code IN ('US','MX','DE','FR','ES','IT','NL','PT','BE','AT')
    GROUP BY model_number, country_code
),
pivot_regiones AS (
    SELECT
        model_number,
        MAX(CASE WHEN region = 'US' THEN precio_promedio_usd END) AS precio_us,
        MAX(CASE WHEN region = 'MX' THEN precio_promedio_usd END) AS precio_mx,
        MAX(CASE WHEN region = 'EU' THEN precio_promedio_usd END) AS precio_eu
    FROM precios_region
    WHERE region IS NOT NULL
    GROUP BY model_number
    HAVING
        MAX(CASE WHEN region = 'US' THEN precio_promedio_usd END) IS NOT NULL
        AND MAX(CASE WHEN region = 'MX' THEN precio_promedio_usd END) IS NOT NULL
        AND MAX(CASE WHEN region = 'EU' THEN precio_promedio_usd END) IS NOT NULL
)
SELECT
    model_number,
    ROUND(precio_us, 2)                                                       AS precio_us_usd,
    ROUND(precio_mx, 2)                                                       AS precio_mx_usd,
    ROUND(precio_eu, 2)                                                       AS precio_eu_usd,
    ROUND((precio_mx - precio_us) / precio_us * 100, 2)                       AS var_pct_us_vs_mx,
    ROUND((precio_eu - precio_us) / precio_us * 100, 2)                       AS var_pct_us_vs_eu,
    ROUND((precio_eu - precio_mx) / precio_mx * 100, 2)                       AS var_pct_mx_vs_eu
FROM pivot_regiones
ORDER BY ABS((precio_mx - precio_us) / precio_us * 100) DESC
LIMIT 50;

-- Resumen ejecutivo de Q1 (para el informe)
WITH precios_region AS (
    SELECT
        CASE
            WHEN country_code = 'US' THEN 'US'
            WHEN country_code = 'MX' THEN 'MX'
            WHEN country_code IN ('DE','FR','ES','IT','NL','PT','BE','AT') THEN 'EU'
        END AS region,
        price_usd
    FROM nike_db.nike_catalogue_processed
    WHERE country_code IN ('US','MX','DE','FR','ES','IT','NL','PT','BE','AT')
)
SELECT
    region,
    COUNT(*)              AS total_registros,
    ROUND(AVG(price_usd), 2)  AS precio_promedio_usd,
    ROUND(MIN(price_usd), 2)  AS precio_minimo_usd,
    ROUND(MAX(price_usd), 2)  AS precio_maximo_usd
FROM precios_region
WHERE region IS NOT NULL
GROUP BY region
ORDER BY precio_promedio_usd DESC;


-- ─────────────────────────────────────────────────────────────────────────────
-- QUERY 2 — Estrategia de Descuentos por Categoría Deportiva
-- Pregunta: ¿Qué sport_tags presentan mayores índices de descuento a nivel
--           global y en qué países se concentra la mayor agresividad comercial?
-- ─────────────────────────────────────────────────────────────────────────────

-- 2A. Top 10 sport_tags globales con mayor descuento promedio
SELECT
    sport_tags,
    COUNT(*)                          AS total_productos,
    ROUND(AVG(discount_pct), 2)       AS descuento_promedio_pct,
    ROUND(MAX(discount_pct), 2)       AS descuento_maximo_pct,
    COUNT(DISTINCT country_code)      AS presencia_en_paises
FROM nike_db.nike_catalogue_processed
WHERE sport_tags IS NOT NULL
  AND sport_tags != 'untagged'
  AND discount_pct > 0
GROUP BY sport_tags
HAVING COUNT(*) > 100
ORDER BY descuento_promedio_pct DESC
LIMIT 10;

-- 2B. Agresividad comercial por país (descuento promedio)
SELECT
    country_code,
    COUNT(*)                          AS total_productos,
    ROUND(AVG(discount_pct), 2)       AS descuento_promedio_pct,
    COUNT(CASE WHEN discount_pct > 0 THEN 1 END) AS productos_en_oferta,
    ROUND(
        CAST(COUNT(CASE WHEN discount_pct > 0 THEN 1 END) AS DOUBLE)
        / COUNT(*) * 100, 2
    )                                 AS pct_productos_en_oferta
FROM nike_db.nike_catalogue_processed
GROUP BY country_code
ORDER BY descuento_promedio_pct DESC;

-- 2C. Combinación país × sport_tag con mayor descuento (top 20)
SELECT
    country_code,
    sport_tags,
    COUNT(*)                          AS total_skus,
    ROUND(AVG(discount_pct), 2)       AS descuento_promedio_pct
FROM nike_db.nike_catalogue_processed
WHERE sport_tags IS NOT NULL
  AND sport_tags != 'untagged'
  AND discount_pct > 0
GROUP BY country_code, sport_tags
HAVING COUNT(*) > 50
ORDER BY descuento_promedio_pct DESC
LIMIT 20;


-- ─────────────────────────────────────────────────────────────────────────────
-- QUERY 3 — Correlación Disponibilidad vs Descuento en Calzado M/F
-- Pregunta: ¿Existe una relación entre availability_level y el porcentaje
--           de descuento en calzado masculino y femenino?
-- ─────────────────────────────────────────────────────────────────────────────

-- 3A. Descuento promedio por nivel de disponibilidad y género (calzado)
SELECT
    availability_level,
    gender_segment,
    COUNT(*)                          AS total_skus,
    ROUND(AVG(discount_pct), 2)       AS descuento_promedio_pct,
    ROUND(APPROX_PERCENTILE(discount_pct, 0.5), 2) AS mediana_descuento_pct,
    ROUND(AVG(price_usd), 2)          AS precio_promedio_usd
FROM nike_db.nike_catalogue_processed
WHERE
    -- Filtro de calzado (ajustar según valores reales del dataset)
    (LOWER(subcategory) LIKE '%shoe%'
     OR LOWER(subcategory) LIKE '%sneaker%'
     OR LOWER(subcategory) LIKE '%footwear%'
     OR LOWER(category) LIKE '%shoe%'
     OR LOWER(category) LIKE '%footwear%')
    AND UPPER(gender_segment) IN ('M', 'F', 'MEN', 'WOMEN', 'MALE', 'FEMALE')
GROUP BY availability_level, gender_segment
ORDER BY availability_level, gender_segment;

-- 3B. Distribución de descuentos por nivel de disponibilidad (todos los rangos)
SELECT
    availability_level,
    CASE
        WHEN discount_pct = 0              THEN '0% (sin descuento)'
        WHEN discount_pct BETWEEN 1 AND 10 THEN '1-10%'
        WHEN discount_pct BETWEEN 11 AND 20 THEN '11-20%'
        WHEN discount_pct BETWEEN 21 AND 30 THEN '21-30%'
        WHEN discount_pct BETWEEN 31 AND 50 THEN '31-50%'
        ELSE '> 50%'
    END AS rango_descuento,
    COUNT(*) AS total_skus
FROM nike_db.nike_catalogue_processed
WHERE
    (LOWER(subcategory) LIKE '%shoe%'
     OR LOWER(subcategory) LIKE '%sneaker%'
     OR LOWER(subcategory) LIKE '%footwear%')
    AND UPPER(gender_segment) IN ('M', 'F', 'MEN', 'WOMEN')
GROUP BY availability_level, rango_descuento
ORDER BY availability_level, rango_descuento;
