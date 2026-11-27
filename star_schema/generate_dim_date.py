"""
Genera dim_date para el star schema (R5, Q3, Q7, Q8).
Fuente: ref/holidays_ref.csv (columnas: date, holiday_name)
Salida: dim_date.parquet con 1826 filas (2023-01-01 a 2027-12-31)
"""
import os
import pandas as pd
from datetime import date, timedelta

REF_DIR = os.path.join("..", "parcial3-harness-estudiantes", "ref")
HOLIDAYS_CSV = os.path.join(REF_DIR, "holidays_ref.csv")
OUTPUT = "dim_date.parquet"

WEEKDAY_NAMES = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]

# 1. Cargar festivos (columnas: date, holiday_name)
holidays = pd.read_csv(HOLIDAYS_CSV, parse_dates=["date"])
holidays["_date"] = holidays["date"].dt.date
holidays_by_date = dict(zip(holidays["_date"], holidays["holiday_name"].fillna("")))

print(f"Festivos cargados: {len(holidays)}")

# 2. Generar todos los días
rows = []
for d in pd.date_range("2023-01-01", "2027-12-31", freq="D"):
    dd = d.date()
    wd = d.isoweekday()  # 1=lunes ... 7=domingo (ISO)
    rows.append({
        "date_key": int(d.strftime("%Y%m%d")),
        "full_date": dd,
        "year": int(d.year),
        "month": int(d.month),
        "quarter": int((d.month - 1) // 3 + 1),
        "weekday": int(wd),
        "weekday_name": WEEKDAY_NAMES[wd - 1],
        "is_weekend": bool(wd in (6, 7)),
        "is_holiday": bool(dd in holidays_by_date),
        "holiday_name": holidays_by_date.get(dd, ""),
    })

dim_date = pd.DataFrame(rows)

# 3. Long weekends: SOLO festivos en viernes o lunes
dim_date["is_long_weekend"] = False
for h_date in holidays["_date"]:
    wd = h_date.isoweekday()
    if wd == 5:  # viernes → vie, sáb, dom
        trio = [h_date, h_date + timedelta(days=1), h_date + timedelta(days=2)]
    elif wd == 1:  # lunes → sáb, dom, lun
        trio = [h_date - timedelta(days=2), h_date - timedelta(days=1), h_date]
    else:
        continue
    dim_date.loc[dim_date["full_date"].isin(trio), "is_long_weekend"] = True

# 4. Validaciones
assert len(dim_date) == 1826, f"Esperaba 1826 días, hay {len(dim_date)}"
assert dim_date.iloc[0]["weekday_name"] == "Sunday", "2023-01-01 fue domingo"
d2025 = dim_date[dim_date["full_date"] == date(2025, 1, 1)]
assert not d2025.empty and bool(d2025["is_holiday"].iloc[0]), "2025-01-01 debe ser festivo"

# 5. Guardar
dim_date.to_parquet(OUTPUT, index=False)
print(f"\n✅ dim_date: {len(dim_date)} filas → {OUTPUT}")
print(f"   Festivos en el rango: {int(dim_date['is_holiday'].sum())}")
print(f"   Días de puente: {int(dim_date['is_long_weekend'].sum())}")
print("\nPrimeros puentes:")
print(dim_date[dim_date["is_long_weekend"]].head(9).to_string(index=False))