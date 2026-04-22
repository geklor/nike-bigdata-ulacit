import matplotlib.pyplot as plt
import matplotlib.ticker as mtick
import seaborn as sns
import pandas as pd

sns.set_theme(style="whitegrid")
plt.rcParams.update({"font.size": 11})

# ── GRÁFICA 1: Precio promedio por país ──────────────────────────────
data_g1 = {
    "country_code": ["KR","JP","IN","MX","CN","AU","GB","CA","BR","DE","FR","ES","NL","US","IT"],
    "precio_promedio": [128632,14006,13627,2107,764,182,155,148,130,112,105,98,95,89,88]
}
df1 = pd.DataFrame(data_g1).sort_values("precio_promedio", ascending=True)

fig1, ax1 = plt.subplots(figsize=(12, 6))
bars = ax1.barh(df1["country_code"], df1["precio_promedio"],
                color=sns.color_palette("Blues_d", len(df1)))
ax1.set_xlabel("Precio Promedio (moneda local)")
ax1.set_title("Gráfica 1 — Precio Promedio por País\nNike Global Catalogue 2026", fontweight="bold")
for bar in bars:
    ax1.text(bar.get_width() + 100, bar.get_y() + bar.get_height()/2,
             f"{bar.get_width():,.0f}", va="center", fontsize=9)
plt.tight_layout()
plt.savefig("grafica1_precios_por_pais.png", dpi=150, bbox_inches="tight")
plt.close()
print("Gráfica 1 guardada")

# ── GRÁFICA 2: Top 10 sport_tags por descuento ───────────────────────
data_g2 = {
    "sport_tags": [
        "workouts|training|hiking|hiit|walking",
        "outdoor|running|walking",
        "workouts|swimming|training",
        "soccer|football",
        "workouts|basketball|training",
        "basketball|training & gym",
        "volleyball|workouts|dance|netball",
        "football",
        "rugby",
        "lifestyle|soccer"
    ],
    "descuento_promedio_pct": [29.92, 29.81, 29.54, 29.44, 29.32, 29.30, 29.22, 29.07, 28.63, 27.79]
}
df2 = pd.DataFrame(data_g2).sort_values("descuento_promedio_pct", ascending=True)

fig2, ax2 = plt.subplots(figsize=(12, 6))
colors = sns.color_palette("OrRd_d", len(df2))
ax2.barh(df2["sport_tags"], df2["descuento_promedio_pct"], color=colors)
ax2.set_xlabel("Descuento Promedio (%)")
ax2.set_title("Gráfica 2 — Top 10 Categorías Deportivas con Mayor Descuento\nNike Global Catalogue 2026", fontweight="bold")
ax2.xaxis.set_major_formatter(mtick.PercentFormatter())
for i, val in enumerate(df2["descuento_promedio_pct"]):
    ax2.text(val + 0.1, i, f"{val}%", va="center", fontsize=9)
plt.tight_layout()
plt.savefig("grafica2_descuento_sport_tags.png", dpi=150, bbox_inches="tight")
plt.close()
print("Gráfica 2 guardada")

# ── GRÁFICA 3: Disponibilidad vs Descuento en Calzado ────────────────
data_g3 = {
    "availability_level": ["HIGH","HIGH","LOW","LOW","MEDIUM","MEDIUM","OOS","OOS"],
    "gender_segment":     ["MEN","WOMEN","MEN","WOMEN","MEN","WOMEN","MEN","WOMEN"],
    "descuento_promedio": [1.97, 3.18, 3.71, 4.50, 4.06, 5.09, 6.69, 7.40]
}
df3 = pd.DataFrame(data_g3)

fig3, ax3 = plt.subplots(figsize=(10, 6))
order = ["HIGH", "MEDIUM", "LOW", "OOS"]
df3["availability_level"] = pd.Categorical(df3["availability_level"], categories=order, ordered=True)
df3 = df3.sort_values("availability_level")

x = range(len(order))
men   = df3[df3["gender_segment"]=="MEN"]["descuento_promedio"].values
women = df3[df3["gender_segment"]=="WOMEN"]["descuento_promedio"].values

width = 0.35
bars_m = ax3.bar([i - width/2 for i in x], men,   width, label="MEN",   color="#4C72B0")
bars_w = ax3.bar([i + width/2 for i in x], women, width, label="WOMEN", color="#DD8452")

ax3.set_xticks(list(x))
ax3.set_xticklabels(order)
ax3.set_ylabel("Descuento Promedio (%)")
ax3.set_title("Gráfica 3 — Disponibilidad vs Descuento en Calzado M/F\nNike Global Catalogue 2026", fontweight="bold")
ax3.legend()
ax3.yaxis.set_major_formatter(mtick.PercentFormatter())

for bar in bars_m:
    ax3.text(bar.get_x() + bar.get_width()/2, bar.get_height() + 0.1,
             f"{bar.get_height()}%", ha="center", fontsize=9)
for bar in bars_w:
    ax3.text(bar.get_x() + bar.get_width()/2, bar.get_height() + 0.1,
             f"{bar.get_height()}%", ha="center", fontsize=9)

plt.tight_layout()
plt.savefig("grafica3_disponibilidad_descuento.png", dpi=150, bbox_inches="tight")
plt.close()
print("Gráfica 3 guardada")

print("\n✅ Las 3 gráficas fueron generadas exitosamente en la carpeta actual.")