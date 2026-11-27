"""Genera dim_fare_class. AJUSTA FARE_CLASSES a los valores reales del backend."""
import pandas as pd

FARE_CLASSES = ["ECONOMY", "BUSINESS", "FIRST"]

dim = pd.DataFrame({
    "fare_class_key": range(1, len(FARE_CLASSES) + 1),
    "fare_class": FARE_CLASSES,
})
dim.to_parquet("dim_fare_class.parquet", index=False)
print(dim.to_string(index=False))