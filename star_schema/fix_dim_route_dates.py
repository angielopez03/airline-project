"""
Corrige dim_route.parquet: convierte valid_from/valid_to de STRING a DATE (date32).
Se usa pyarrow directamente para evitar el OutOfBoundsDatetime de pandas con 9999-12-31.
"""
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from datetime import date

INPUT = 'dim_route.parquet'

# 1. Leer actual (con strings)
df = pd.read_parquet(INPUT)
print("Antes:", df.dtypes[['valid_from', 'valid_to']].to_dict())
print("Muestra:", df[['route', 'valid_from', 'valid_to', 'is_current']].head(3).to_dict('records'))

# 2. Convertir strings → date objects
def to_date(s):
    if pd.isna(s):
        return None
    s = str(s)[:10]
    y, m, d = s.split('-')
    return date(int(y), int(m), int(d))

df['valid_from'] = df['valid_from'].apply(to_date)
df['valid_to'] = df['valid_to'].apply(to_date)

# 3. Verificar que 9999-12-31 cabe
print("Después:", df.dtypes[['valid_from', 'valid_to']].to_dict())
print("Muestra:", df[['route', 'valid_from', 'valid_to', 'is_current']].head(3).to_dict('records'))

# 4. Escribir con pyarrow (detecta date → date32)
table = pa.Table.from_pandas(df, preserve_index=False)
print(f"Schema pyarrow: {table.schema}")

pq.write_table(table, INPUT, compression='snappy')
print(f"✅ Escrito {INPUT} ({len(df)} filas)")