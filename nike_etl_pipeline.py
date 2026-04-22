"""
=============================================================================
Nike Global Catalogue 2026 — ETL Pipeline
Proyecto: Datos Masivos | ULACIT
Estudiante: Geklor Patch Herrera Marchena
Profesor: Esteban Vega Retana
=============================================================================
Descripción:
    Script de transformación y análisis del catálogo global de Nike 2026.
    Implementa limpieza, filtrado, agregación y responde las 3 preguntas
    analíticas definidas en la Entrega 1.

    En producción, este pipeline se ejecuta como un AWS Glue Job (PySpark).
    Este script reproduce la misma lógica localmente con pandas para
    documentación, pruebas y evidencia del repositorio.

Uso:
    python nike_etl_pipeline.py --input nike_global_catalogue_2026.csv
                                --output ./output/

Dependencias:
    pip install pandas pyarrow matplotlib seaborn
=============================================================================
"""

import argparse
import os
import warnings
import pandas as pd
import matplotlib.pyplot as plt
import matplotlib.ticker as mtick
import seaborn as sns

warnings.filterwarnings("ignore")

# ---------------------------------------------------------------------------
# CONFIGURACIÓN
# ---------------------------------------------------------------------------

# Columnas a ELIMINAR (metadatos irrelevantes para el análisis)
COLUMNS_TO_DROP = [
    "product_url",
    "canonical_url",
    "image_url",
    "gtin",
    "stock_keeping_unit_id",
    "catalog_sku_id",
    "size_conversion_id",
    "record_source",
    "nike_size",
    "localized_size",
]

# Tipos de cambio aproximados a USD por country_code
# Fuente: tasas de referencia del dataset snapshot (2026)
FX_TO_USD = {
    "US": 1.0,
    "MX": 0.049,   # MXN → USD
    "GB": 1.27,    # GBP → USD
    "DE": 1.08,    # EUR → USD
    "FR": 1.08,
    "ES": 1.08,
    "IT": 1.08,
    "NL": 1.08,
    "PT": 1.08,
    "BE": 1.08,
    "AT": 1.08,
    "CA": 0.74,    # CAD → USD
    "AU": 0.65,    # AUD → USD
    "JP": 0.0067,  # JPY → USD
    "CN": 0.14,    # CNY → USD
    "BR": 0.20,    # BRL → USD
    "IN": 0.012,   # INR → USD
    "KR": 0.00075, # KRW → USD
    "MX": 0.049,
}

# Países de la Unión Europea para la pregunta Q1
EU_COUNTRIES = ["DE", "FR", "ES", "IT", "NL", "PT", "BE", "AT"]

OUTPUT_DIR = "./output"


# ---------------------------------------------------------------------------
# PASO 1 — CARGA DE DATOS
# ---------------------------------------------------------------------------

def load_data(filepath: str) -> pd.DataFrame:
    """Carga el CSV del catálogo Nike con tipos de dato optimizados."""
    print(f"\n{'='*60}")
    print("PASO 1: Cargando dataset...")
    print(f"{'='*60}")

    dtype_map = {
        "country_code":      "category",
        "gender_segment":    "category",
        "category":          "category",
        "subcategory":       "category",
        "availability_level":"category",
        "in_stock":          "bool",
        "available":         "bool",
        "brand_name":        "category",
    }

    df = pd.read_csv(
        filepath,
        dtype=dtype_map,
        low_memory=False,
        parse_dates=["snapshot_date"],
    )

    print(f"  Registros cargados : {len(df):,}")
    print(f"  Columnas           : {len(df.columns)}")
    print(f"  Memoria utilizada  : {df.memory_usage(deep=True).sum() / 1e6:.1f} MB")
    return df


# ---------------------------------------------------------------------------
# PASO 2 — LIMPIEZA
# ---------------------------------------------------------------------------

def clean_data(df: pd.DataFrame) -> pd.DataFrame:
    """
    Transformaciones de limpieza:
      - Elimina columnas irrelevantes (URLs, IDs internos de Nike)
      - Imputa sale_price_local con price_local donde sea nulo
      - Elimina registros con price_local nulo o negativo
      - Normaliza strings a minúsculas en sport_tags
    """
    print(f"\n{'='*60}")
    print("PASO 2: Limpieza de datos")
    print(f"{'='*60}")

    initial_rows = len(df)

    # 2.1 Eliminar columnas irrelevantes
    cols_to_drop = [c for c in COLUMNS_TO_DROP if c in df.columns]
    df = df.drop(columns=cols_to_drop)
    print(f"  Columnas eliminadas      : {len(cols_to_drop)} ({', '.join(cols_to_drop[:4])}...)")

    # 2.2 Imputar sale_price_local nulo con price_local
    null_sale = df["sale_price_local"].isna().sum()
    df["sale_price_local"] = df["sale_price_local"].fillna(df["price_local"])
    print(f"  Imputaciones en sale_price_local: {null_sale:,} registros")

    # 2.3 Eliminar registros con price_local nulo o <= 0
    before = len(df)
    df = df[df["price_local"].notna() & (df["price_local"] > 0)]
    print(f"  Registros con precio inválido eliminados: {before - len(df):,}")

    # 2.4 Imputar discount_pct nulo con 0
    df["discount_pct"] = df["discount_pct"].fillna(0.0)

    # 2.5 Normalizar sport_tags
    if "sport_tags" in df.columns:
        df["sport_tags"] = df["sport_tags"].fillna("untagged").str.lower().str.strip()

    # 2.6 Imputar availability_level
    if "availability_level" in df.columns:
        df["availability_level"] = df["availability_level"].fillna("unknown")

    print(f"  Registros finales        : {len(df):,} (eliminados: {initial_rows - len(df):,})")
    return df


# ---------------------------------------------------------------------------
# PASO 3 — FILTRADO
# ---------------------------------------------------------------------------

def filter_data(df: pd.DataFrame) -> pd.DataFrame:
    """
    Filtros aplicados:
      - Solo registros con category conocida
      - Solo registros con country_code en la lista del dataset
      - Excluye discount_pct > 100 (errores de dato)
    """
    print(f"\n{'='*60}")
    print("PASO 3: Filtrado de datos")
    print(f"{'='*60}")

    before = len(df)

    # Filtrar categoría desconocida
    df = df[df["category"].notna() & (df["category"].astype(str) != "")]

    # Filtrar descuentos inválidos
    df = df[df["discount_pct"] <= 100]

    print(f"  Registros antes del filtrado : {before:,}")
    print(f"  Registros después del filtrado: {len(df):,}")
    print(f"  Países en el dataset         : {df['country_code'].nunique()}")
    print(f"  Categorías únicas            : {df['category'].nunique()}")
    return df


# ---------------------------------------------------------------------------
# PASO 4 — NORMALIZACIÓN DE PRECIOS A USD
# ---------------------------------------------------------------------------

def normalize_prices(df: pd.DataFrame) -> pd.DataFrame:
    """Agrega columna price_usd con el precio local convertido a dólares."""
    print(f"\n{'='*60}")
    print("PASO 4: Normalización de precios a USD")
    print(f"{'='*60}")

    df["fx_rate"] = df["country_code"].map(FX_TO_USD).fillna(1.0)
    df["price_usd"] = df["price_local"] * df["fx_rate"]
    df["sale_price_usd"] = df["sale_price_local"] * df["fx_rate"]

    # Limpiar columna auxiliar
    df = df.drop(columns=["fx_rate"])

    covered = df["country_code"].isin(FX_TO_USD.keys()).sum()
    print(f"  Registros con tasa de cambio aplicada: {covered:,}")
    print(f"  Precio USD promedio global: ${df['price_usd'].mean():.2f}")
    return df


# ---------------------------------------------------------------------------
# PASO 5 — AGREGACIONES
# ---------------------------------------------------------------------------

def aggregate_data(df: pd.DataFrame) -> dict:
    """
    Genera tablas de agregación requeridas:
      A) Conteo y precio promedio por categoría
      B) Descuento promedio por sport_tag (global)
      C) Descuento promedio por país
      D) Disponibilidad y descuento por subcategoría de calzado
    """
    print(f"\n{'='*60}")
    print("PASO 5: Agregaciones")
    print(f"{'='*60}")

    aggregations = {}

    # A — Conteo y precio promedio por categoría
    agg_category = (
        df.groupby("category", observed=True)
        .agg(
            total_skus=("sku", "count"),
            precio_promedio_usd=("price_usd", "mean"),
            descuento_promedio_pct=("discount_pct", "mean"),
        )
        .reset_index()
        .sort_values("total_skus", ascending=False)
    )
    aggregations["por_categoria"] = agg_category
    print(f"  A) Categorías agregadas: {len(agg_category)}")

    # B — Descuento promedio por sport_tag
    agg_sport = (
        df.groupby("sport_tags", observed=True)
        .agg(
            total_productos=("sku", "count"),
            descuento_promedio_pct=("discount_pct", "mean"),
        )
        .reset_index()
        .sort_values("descuento_promedio_pct", ascending=False)
        .head(20)
    )
    aggregations["por_sport_tag"] = agg_sport
    print(f"  B) Top sport_tags por descuento: {len(agg_sport)}")

    # C — Agresividad comercial por país (descuento promedio)
    agg_pais = (
        df.groupby("country_code", observed=True)
        .agg(
            total_productos=("sku", "count"),
            descuento_promedio_pct=("discount_pct", "mean"),
            precio_promedio_usd=("price_usd", "mean"),
        )
        .reset_index()
        .sort_values("descuento_promedio_pct", ascending=False)
    )
    aggregations["por_pais"] = agg_pais
    print(f"  C) Países agregados: {len(agg_pais)}")

    # D — Calzado M/F: disponibilidad vs descuento
    footwear_mask = (
        df["subcategory"].astype(str).str.lower().str.contains("shoe|footwear|calzado|sneaker", na=False)
        | df["category"].astype(str).str.lower().str.contains("shoe|footwear|calzado", na=False)
    )
    gender_mask = df["gender_segment"].astype(str).str.upper().isin(["M", "F", "MEN", "WOMEN", "MALE", "FEMALE"])

    agg_disp = (
        df[footwear_mask & gender_mask]
        .groupby(["availability_level", "gender_segment"], observed=True)
        .agg(
            conteo=("sku", "count"),
            descuento_promedio_pct=("discount_pct", "mean"),
        )
        .reset_index()
        .sort_values("descuento_promedio_pct", ascending=False)
    )
    aggregations["disponibilidad_calzado"] = agg_disp
    print(f"  D) Combinaciones disponibilidad×género en calzado: {len(agg_disp)}")

    return aggregations


# ---------------------------------------------------------------------------
# PASO 6 — PREGUNTAS ANALÍTICAS
# ---------------------------------------------------------------------------

def answer_analytical_questions(df: pd.DataFrame):
    """
    Q1: Variación % del precio promedio del mismo model_number entre US, MX y UE
    Q2: sport_tags con mayores índices de descuento global y por país
    Q3: Relación availability_level vs discount_pct en calzado M/F
    """
    print(f"\n{'='*60}")
    print("PASO 6: Preguntas analíticas")
    print(f"{'='*60}")

    results = {}

    # --- Q1: Disparidad de precios US / MX / UE ---
    print("\n  Q1: Disparidad de precios por región...")
    q1_countries = ["US", "MX"] + EU_COUNTRIES
    df_q1 = df[df["country_code"].isin(q1_countries)].copy()

    # Agrupar UE como región
    df_q1["region"] = df_q1["country_code"].apply(
        lambda x: "EU" if x in EU_COUNTRIES else x
    )

    # Precio promedio por model_number y región (solo modelos presentes en las 3 regiones)
    pivot = (
        df_q1.groupby(["model_number", "region"], observed=True)["price_usd"]
        .mean()
        .unstack("region")
        .dropna()
    )

    if "US" in pivot.columns and "MX" in pivot.columns and "EU" in pivot.columns:
        pivot["var_pct_US_MX"] = ((pivot["MX"] - pivot["US"]) / pivot["US"] * 100).round(2)
        pivot["var_pct_US_EU"] = ((pivot["EU"] - pivot["US"]) / pivot["US"] * 100).round(2)
        results["q1"] = pivot.reset_index()

        print(f"    Modelos comparables (US/MX/EU): {len(pivot)}")
        print(f"    Variación promedio US→MX : {pivot['var_pct_US_MX'].mean():.1f}%")
        print(f"    Variación promedio US→EU : {pivot['var_pct_US_EU'].mean():.1f}%")
    else:
        print("    AVISO: No hay suficientes países en el dataset para Q1 completo.")
        results["q1"] = pd.DataFrame()

    # --- Q2: Sport tags con mayor descuento ---
    print("\n  Q2: Categorías deportivas con mayor descuento...")
    q2_global = (
        df.groupby("sport_tags", observed=True)["discount_pct"]
        .mean()
        .reset_index()
        .rename(columns={"discount_pct": "descuento_promedio_pct"})
        .sort_values("descuento_promedio_pct", ascending=False)
        .head(10)
    )

    q2_by_country = (
        df.groupby(["country_code", "sport_tags"], observed=True)["discount_pct"]
        .mean()
        .reset_index()
        .sort_values("discount_pct", ascending=False)
        .head(20)
    )

    results["q2_global"] = q2_global
    results["q2_por_pais"] = q2_by_country
    print(f"    Top sport_tag global: {q2_global.iloc[0]['sport_tags']} "
          f"({q2_global.iloc[0]['descuento_promedio_pct']:.1f}%)")

    # --- Q3: Correlación availability_level vs discount_pct en calzado ---
    print("\n  Q3: Correlación disponibilidad vs descuento en calzado M/F...")
    footwear_mask = (
        df["subcategory"].astype(str).str.lower().str.contains("shoe|footwear|sneaker", na=False)
        | df["category"].astype(str).str.lower().str.contains("shoe|footwear", na=False)
    )
    gender_mask = df["gender_segment"].astype(str).str.upper().isin(["M", "F", "MEN", "WOMEN"])
    df_q3 = df[footwear_mask & gender_mask].copy()

    if len(df_q3) > 0:
        corr = df_q3.groupby(["availability_level", "gender_segment"], observed=True).agg(
            conteo=("sku", "count"),
            descuento_promedio=("discount_pct", "mean"),
            precio_promedio_usd=("price_usd", "mean"),
        ).reset_index()
        results["q3"] = corr
        print(f"    Registros de calzado M/F analizados: {len(df_q3):,}")
        print(f"    Niveles de disponibilidad únicos: {df_q3['availability_level'].nunique()}")
    else:
        print("    AVISO: Filtro de calzado no encontró registros. Revisa los valores de 'subcategory'.")
        results["q3"] = pd.DataFrame()

    return results


# ---------------------------------------------------------------------------
# PASO 7 — VISUALIZACIONES
# ---------------------------------------------------------------------------

def generate_charts(df: pd.DataFrame, aggs: dict, output_dir: str):
    """Genera las 3 gráficas requeridas y las guarda en output_dir."""
    print(f"\n{'='*60}")
    print("PASO 7: Generando visualizaciones")
    print(f"{'='*60}")

    os.makedirs(output_dir, exist_ok=True)
    sns.set_theme(style="whitegrid", palette="muted")
    plt.rcParams.update({"font.size": 11, "figure.dpi": 150})

    # ── Gráfica 1: Barras — Precio promedio USD por país (Top 15) ──────────
    fig1, ax1 = plt.subplots(figsize=(12, 6))
    top_paises = (
        aggs["por_pais"]
        .nlargest(15, "precio_promedio_usd")
        .sort_values("precio_promedio_usd", ascending=True)
    )
    bars = ax1.barh(
        top_paises["country_code"],
        top_paises["precio_promedio_usd"],
        color=sns.color_palette("Blues_d", len(top_paises)),
    )
    ax1.set_xlabel("Precio Promedio (USD)")
    ax1.set_title("Gráfica 1 — Precio Promedio en USD por País (Top 15)\nNike Global Catalogue 2026", fontweight="bold")
    ax1.xaxis.set_major_formatter(mtick.StrMethodFormatter("${x:,.0f}"))
    for bar in bars:
        ax1.text(bar.get_width() + 0.5, bar.get_y() + bar.get_height() / 2,
                 f"${bar.get_width():,.0f}", va="center", fontsize=9)
    plt.tight_layout()
    path1 = os.path.join(output_dir, "grafica1_precio_promedio_por_pais.png")
    fig1.savefig(path1, bbox_inches="tight")
    plt.close(fig1)
    print(f"  Gráfica 1 guardada: {path1}")

    # ── Gráfica 2: Barras horizontales — Top 10 sport_tags por descuento ───
    fig2, ax2 = plt.subplots(figsize=(12, 6))
    top_sports = aggs["por_sport_tag"].head(10).sort_values("descuento_promedio_pct", ascending=True)
    colors = sns.color_palette("OrRd_d", len(top_sports))
    ax2.barh(top_sports["sport_tags"], top_sports["descuento_promedio_pct"], color=colors)
    ax2.set_xlabel("Descuento Promedio (%)")
    ax2.set_title("Gráfica 2 — Top 10 Categorías Deportivas con Mayor Descuento\nNike Global Catalogue 2026", fontweight="bold")
    ax2.xaxis.set_major_formatter(mtick.PercentFormatter())
    for i, (val, name) in enumerate(zip(top_sports["descuento_promedio_pct"], top_sports["sport_tags"])):
        ax2.text(val + 0.2, i, f"{val:.1f}%", va="center", fontsize=9)
    plt.tight_layout()
    path2 = os.path.join(output_dir, "grafica2_descuento_por_sport_tag.png")
    fig2.savefig(path2, bbox_inches="tight")
    plt.close(fig2)
    print(f"  Gráfica 2 guardada: {path2}")

    # ── Gráfica 3: Histograma — Distribución de discount_pct ───────────────
    fig3, ax3 = plt.subplots(figsize=(12, 5))
    data_nonzero = df[df["discount_pct"] > 0]["discount_pct"]
    ax3.hist(data_nonzero, bins=40, color="#4C72B0", edgecolor="white", linewidth=0.5)
    ax3.axvline(data_nonzero.mean(), color="red", linestyle="--", linewidth=1.5,
                label=f"Media: {data_nonzero.mean():.1f}%")
    ax3.axvline(data_nonzero.median(), color="orange", linestyle="--", linewidth=1.5,
                label=f"Mediana: {data_nonzero.median():.1f}%")
    ax3.set_xlabel("Porcentaje de Descuento (%)")
    ax3.set_ylabel("Frecuencia")
    ax3.set_title("Gráfica 3 — Distribución del Porcentaje de Descuento (productos en oferta)\nNike Global Catalogue 2026", fontweight="bold")
    ax3.legend()
    plt.tight_layout()
    path3 = os.path.join(output_dir, "grafica3_histograma_descuentos.png")
    fig3.savefig(path3, bbox_inches="tight")
    plt.close(fig3)
    print(f"  Gráfica 3 guardada: {path3}")

    return [path1, path2, path3]


# ---------------------------------------------------------------------------
# PASO 8 — EXPORTAR RESULTADOS
# ---------------------------------------------------------------------------

def export_results(df_clean: pd.DataFrame, aggs: dict, analytical: dict, output_dir: str):
    """Exporta el dataset limpio en Parquet y las tablas de análisis en CSV."""
    print(f"\n{'='*60}")
    print("PASO 8: Exportando resultados")
    print(f"{'='*60}")

    os.makedirs(output_dir, exist_ok=True)

    # Dataset limpio → Parquet
    parquet_path = os.path.join(output_dir, "nike_catalogue_processed.parquet")
    df_clean.to_parquet(parquet_path, index=False, compression="snappy")
    size_mb = os.path.getsize(parquet_path) / 1e6
    print(f"  Dataset procesado (Parquet): {parquet_path} — {size_mb:.1f} MB")

    # Tablas de agregación → CSV
    for name, df_agg in aggs.items():
        if isinstance(df_agg, pd.DataFrame) and len(df_agg) > 0:
            path = os.path.join(output_dir, f"agg_{name}.csv")
            df_agg.to_csv(path, index=False)
            print(f"  Agregación '{name}': {path}")

    # Resultados analíticos → CSV
    for name, df_res in analytical.items():
        if isinstance(df_res, pd.DataFrame) and len(df_res) > 0:
            path = os.path.join(output_dir, f"result_{name}.csv")
            df_res.to_csv(path, index=False)
            print(f"  Resultado '{name}': {path}")


# ---------------------------------------------------------------------------
# MAIN
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(description="Nike ETL Pipeline — Datos Masivos ULACIT")
    parser.add_argument("--input",  required=True, help="Ruta al CSV del catálogo Nike")
    parser.add_argument("--output", default="./output", help="Carpeta de salida")
    args = parser.parse_args()

    print("\n" + "="*60)
    print("  NIKE GLOBAL CATALOGUE 2026 — ETL PIPELINE")
    print("  Datos Masivos | ULACIT | Geklor Herrera Marchena")
    print("="*60)

    # Pipeline completo
    df = load_data(args.input)
    df = clean_data(df)
    df = filter_data(df)
    df = normalize_prices(df)
    aggs = aggregate_data(df)
    analytical = answer_analytical_questions(df)
    generate_charts(df, aggs, os.path.join(args.output, "charts"))
    export_results(df, aggs, analytical, os.path.join(args.output, "data"))

    print(f"\n{'='*60}")
    print("  PIPELINE COMPLETADO EXITOSAMENTE")
    print(f"  Resultados guardados en: {args.output}")
    print("="*60 + "\n")


if __name__ == "__main__":
    main()
