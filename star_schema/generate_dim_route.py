"""
Genera dim_route SCD2 (R9, Q5).
Fuente:
  - ref/routes_ref.csv          (route, origin, destination, region)
  - ref/route_category_history.csv (route, route_category, effective_date)
Salida: dim_route.parquet con UNA FILA POR VERSIÓN de ruta.
"""
import os
import pandas as pd
from datetime import date

REF_DIR = os.path.join("..", "parcial3-harness-estudiantes", "ref")
ROUTES_CSV = os.path.join(REF_DIR, "routes_ref.csv")
HISTORY_CSV = os.path.join(REF_DIR, "route_category_history.csv")
OUTPUT = "dim_route.parquet"

# 1. Cargar
routes_ref = pd.read_csv(ROUTES_CSV)              # route, origin, destination, region
history = pd.read_csv(HISTORY_CSV, parse_dates=["effective_date"])  # route, route_category, effective_date

# 2. Merge para tener origin/destination/region en cada versión
df = history.merge(routes_ref[["route", "origin", "destination", "region"]], on="route", how="left")
assert df["origin"].notna().all(), "Hay rutas en history sin match en routes_ref"

# 3. Construir SCD2
rows = []
route_key = 1
for route, group in df.groupby("route"):
    group = group.sort_values("effective_date").reset_index(drop=True)
    for i, row in group.iterrows():
        valid_from = row["effective_date"].date()
        if i < len(group) - 1:
            valid_to = group.loc[i + 1, "effective_date"].date()
            is_current = False
        else:
            valid_to = date(9999, 12, 31)
            is_current = True
        rows.append({
            "route_key": route_key,
            "route": route,
            "origin": row["origin"],
            "destination": row["destination"],
            "region": row["region"],
            "route_category": row["route_category"],
            "valid_from": valid_from,
            "valid_to": valid_to,
            "is_current": is_current,
        })
        route_key += 1

dim_route = pd.DataFrame(rows)

# 4. Validaciones
multi = dim_route.groupby("route").size()
multi = multi[multi > 1]
print(f"Rutas con múltiples versiones (SCD2): {len(multi)}")
print(multi.to_string())
assert (dim_route.groupby("route")["is_current"].sum() == 1).all(), \
    "Cada ruta debe tener exactamente 1 versión actual"

# 5. Guardar
dim_route.to_parquet(OUTPUT, index=False)
print(f"\n✅ dim_route: {len(dim_route)} filas → {OUTPUT}")
print("\nEjemplo de una ruta con SCD2 (SMR-LET):")
print(dim_route[dim_route["route"] == "SMR-LET"].to_string(index=False))