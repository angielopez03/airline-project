"""
Glue Python Shell job: landing zone → star schema (v3).
Fixes v2: fechas como strings ISO para evitar OutOfBoundsDatetime con 9999-12-31.
"""
import sys
import json
import gzip
import io
import time

import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

def get_args(argv):
    args = {}
    i = 1
    while i < len(argv):
        if argv[i].startswith('--'):
            key = argv[i][2:]
            val = argv[i + 1] if i + 1 < len(argv) else None
            args[key] = val
            i += 2
        else:
            i += 1
    return args

args = get_args(sys.argv)
raw_events_uri = args.get('raw_events_uri')
database = args.get('database', 'airline_star')
star_base_uri = args.get('star_base_uri')
assert raw_events_uri and star_base_uri, f"Args faltantes: {args}"
print(f"[init] raw_events_uri={raw_events_uri} database={database} star_base_uri={star_base_uri}")

def parse_s3(uri):
    assert uri.startswith('s3://'), f"Not S3: {uri}"
    parts = uri[5:].split('/', 1)
    return parts[0], (parts[1] if len(parts) > 1 else '')

landing_bucket, landing_prefix = parse_s3(raw_events_uri)
star_bucket, star_prefix = parse_s3(star_base_uri.rstrip('/'))
star_prefix = star_prefix.rstrip('/')

s3 = boto3.client('s3')
athena = boto3.client('athena')
glue = boto3.client('glue')

# ---------- 1. Leer .gz ----------
print(f"[1/7] Listando s3://{landing_bucket}/{landing_prefix}")
paginator = s3.get_paginator('list_objects_v2')
gzip_keys = []
for page in paginator.paginate(Bucket=landing_bucket, Prefix=landing_prefix):
    for obj in page.get('Contents', []):
        if obj['Key'].endswith('.gz'):
            gzip_keys.append(obj['Key'])
print(f"      Archivos .gz: {len(gzip_keys)}")

events = []
decoder = json.JSONDecoder()
for i, key in enumerate(gzip_keys):
    body = s3.get_object(Bucket=landing_bucket, Key=key)['Body'].read()
    raw = gzip.decompress(body).decode('utf-8', errors='replace')
    pos, n_this = 0, 0
    while pos < len(raw):
        while pos < len(raw) and raw[pos] in ' \n\t\r':
            pos += 1
        if pos >= len(raw):
            break
        try:
            obj, pos = decoder.raw_decode(raw, pos)
            events.append(obj)
            n_this += 1
        except json.JSONDecodeError:
            break
    if i < 3 or i % 5 == 0:
        print(f"      {key}: {n_this} eventos")
print(f"[1/7] Total eventos parseados: {len(events)}")

if not events:
    print("Sin eventos. Abortando.")
    sys.exit(0)

df = pd.DataFrame(events)
print(f"      Tipos: {df['event_type'].value_counts().to_dict()}")

# ---------- 2. Limpieza ----------
before = len(df)
df = df.drop_duplicates(subset='event_id', keep='first').reset_index(drop=True)
print(f"[2/7] Dedup event_id: {before} → {len(df)}")

df['event_ts_dt'] = pd.to_datetime(df['event_ts'], utc=True, errors='coerce')
n_bad_ts = int(df['event_ts_dt'].isna().sum())
if n_bad_ts:
    print(f"      Eventos con event_ts inválido: {n_bad_ts} — se descartan")
df = df.dropna(subset=['event_ts_dt']).reset_index(drop=True)
assert len(df) > 0, "No quedan eventos tras filtrar event_ts"

# Filtrar solo eventos del harness (rp-). Los de testing en tiempo real contaminan.
mask_rp = df['event_id'].astype(str).str.startswith('rp-')
n_rp = int(mask_rp.sum())
n_other = int((~mask_rp).sum())
print(f"      Eventos rp- (harness): {n_rp} | otros (tiempo real): {n_other} — descartados")
df = df[mask_rp].reset_index(drop=True)
assert len(df) > 0, "No quedan eventos rp- tras filtrar"

# Fecha del evento como string ISO (comparable con valid_from/valid_to)
df['event_date'] = df['event_ts_dt'].dt.strftime('%Y-%m-%d')
df['date_key'] = df['event_ts_dt'].dt.strftime('%Y%m%d').astype(int)
df['month'] = df['event_ts_dt'].dt.strftime('%Y-%m')

mask_search = df['event_type'] == 'search_performed'
df.loc[mask_search, 'route'] = (
    df.loc[mask_search, 'origin'].astype(str) + '-' + df.loc[mask_search, 'destination'].astype(str)
)

# ---------- 3. Dimensiones ----------
print("[3/7] Cargando dimensiones")
def load_dim(name):
    key = f"{star_prefix}/{name}/{name}.parquet"
    body = s3.get_object(Bucket=star_bucket, Key=key)['Body'].read()
    # Leer con pyarrow, convertir date32 → string ANTES de pandas
    # (pandas datetime64[ns] revienta con 9999-12-31)
    table = pq.read_table(io.BytesIO(body))
    for col in ['valid_from', 'valid_to', 'full_date']:
        if col in table.column_names:
            idx = table.column_names.index(col)
            arr = table.column(idx).to_pylist()
            strs = [d.strftime('%Y-%m-%d') if d is not None else '' for d in arr]
            table = table.set_column(idx, col, pa.array(strs))
    d = table.to_pandas()
    if 'route_key' in d.columns:
        d['route_key'] = pd.to_numeric(d['route_key'], errors='coerce').fillna(-1).astype(int)
    if 'fare_class_key' in d.columns:
        d['fare_class_key'] = pd.to_numeric(d['fare_class_key'], errors='coerce').fillna(-1).astype(int)
    return d

dim_date = load_dim('dim_date')
dim_route = load_dim('dim_route')
dim_fare_class = load_dim('dim_fare_class')
print(f"      dim_date={len(dim_date)} dim_route={len(dim_route)} dim_fare_class={len(dim_fare_class)}")
print(f"      valid_to únicos: {dim_route['valid_to'].unique()}")

# ---------- 4. Resolver route_key (SCD2 por strings ISO) ----------
def add_route_key(events_df, route_dim):
    out = events_df.copy()
    out['route_key'] = pd.NA
    for _, rv in route_dim.iterrows():
        rk = rv['route_key']
        if pd.isna(rk) or rk < 0:
            continue
        mask = (
            out['route'].fillna('').eq(rv['route'])
            & (out['event_date'] >= rv['valid_from'])
            & (out['event_date'] < rv['valid_to'])
            & out['route_key'].isna()
        )
        out.loc[mask, 'route_key'] = int(rk)
    return out

# ---------- 5. fact_search ----------
print("[4/7] Construyendo fact_search")
searches = df[df['event_type'] == 'search_performed'].copy()
print(f"      Búsquedas en crudo: {len(searches)}")
searches = add_route_key(searches, dim_route)
n_huerfanas_s = int(searches['route_key'].isna().sum())
print(f"      Búsquedas con ruta huérfana: {n_huerfanas_s}")
searches = searches.dropna(subset=['route_key']).reset_index(drop=True)
searches['route_key'] = searches['route_key'].astype(int)
searches['results_count'] = pd.to_numeric(searches['results_count'], errors='coerce').fillna(0).astype(int)
fact_search = searches[['event_id', 'date_key', 'route_key', 'results_count', 'month']].copy()
fact_search['searches'] = 1
print(f"      fact_search: {len(fact_search)} filas")

# ---------- 6. fact_booking_event ----------
print("[5/7] Construyendo fact_booking_event")
bookings = df[df['event_type'].isin(['reservation_created', 'reservation_cancelled'])].copy()
print(f"      Bookings en crudo: {len(bookings)}")
bookings = add_route_key(bookings, dim_route)
n_huerfanas_b = int(bookings['route_key'].isna().sum())
print(f"      Bookings con ruta huérfana: {n_huerfanas_b}")
bookings = bookings.dropna(subset=['route_key']).reset_index(drop=True)
bookings['route_key'] = bookings['route_key'].astype(int)

fc_map = dict(zip(dim_fare_class['fare_class'].astype(str).str.upper(),
                  dim_fare_class['fare_class_key']))
bookings['fare_class_key'] = bookings['fare_class'].astype(str).str.upper().map(fc_map)
n_fc = int(bookings['fare_class_key'].isna().sum())
print(f"      Bookings con fare_class huérfano: {n_fc}")
bookings = bookings.dropna(subset=['fare_class_key']).reset_index(drop=True)
bookings['fare_class_key'] = bookings['fare_class_key'].astype(int)

bookings['price_cents'] = pd.to_numeric(bookings['price_cents'], errors='coerce').fillna(0).astype(int)
bookings['bookings'] = (bookings['event_type'] == 'reservation_created').astype(int)
bookings['cancellations'] = (bookings['event_type'] == 'reservation_cancelled').astype(int)
bookings['revenue_cents'] = bookings.apply(
    lambda r: int(r['price_cents']) if r['event_type'] == 'reservation_created' else -int(r['price_cents']),
    axis=1
).astype(int)

fact_booking_event = bookings[[
    'event_id', 'date_key', 'route_key', 'fare_class_key',
    'reservation_id', 'event_type', 'bookings', 'cancellations', 'revenue_cents',
]].copy()
print(f"      fact_booking_event: {len(fact_booking_event)} filas")

# ---------- 7. Escribir Parquet ----------
print("[6/7] Escribiendo Parquet a S3")
def write_parquet(df_, key):
    buf = io.BytesIO()
    pq.write_table(pa.Table.from_pandas(df_, preserve_index=False), buf, compression='snappy')
    buf.seek(0)
    s3.put_object(Bucket=star_bucket, Key=key, Body=buf.getvalue())

def delete_prefix(prefix):
    pag = s3.get_paginator('list_objects_v2')
    for page in pag.paginate(Bucket=star_bucket, Prefix=prefix):
        objs = [{'Key': o['Key']} for o in page.get('Contents', [])]
        if objs:
            s3.delete_objects(Bucket=star_bucket, Delete={'Objects': objs})

# Eliminar TODAS las particiones registradas en Glue Catalog antes de reescribir
# (MSCK REPAIR solo AGREGA, nunca elimina; hay que dropear manualmente)
try:
    existing = glue.get_partitions(DatabaseName=database, TableName='fact_search', MaxResults=100)
    parts = existing.get('Partitions', [])
    if parts:
        parts_to_drop = [{'Values': p['Values']} for p in parts]
        glue.batch_delete_partition(
            DatabaseName=database,
            TableName='fact_search',
            PartitionsToDelete=parts_to_drop,
        )
        print(f"      Particiones eliminadas del catálogo: {len(parts_to_drop)}")
except glue.exceptions.EntityNotFoundException:
    print("      Tabla fact_search aún no existe (primera corrida)")

delete_prefix(f"{star_prefix}/fact_search/")
delete_prefix(f"{star_prefix}/fact_booking_event/")

for month, group in fact_search.groupby('month'):
    write_parquet(group.drop(columns=['month']),
                  f"{star_prefix}/fact_search/month={month}/part-0000.parquet")
    print(f"      escritas {len(group)} filas en month={month}")

write_parquet(fact_booking_event, f"{star_prefix}/fact_booking_event/part-0000.parquet")
print(f"      escritas {len(fact_booking_event)} filas en fact_booking_event")

# ---------- 8. Registrar tablas ----------
def run_athena(sql):
    out = f"{star_base_uri}/athena-results/"
    qid = athena.start_query_execution(
        QueryString=sql,
        QueryExecutionContext={'Database': database},
        ResultConfiguration={'OutputLocation': out},
    )['QueryExecutionId']
    for _ in range(120):
        state = athena.get_query_execution(QueryExecutionId=qid)['QueryExecution']['Status']['State']
        if state in ('SUCCEEDED', 'FAILED', 'CANCELLED'):
            return state
        time.sleep(1)
    return 'TIMEOUT'

ddl_fs = f"""CREATE EXTERNAL TABLE IF NOT EXISTS {database}.fact_search (
  event_id STRING, date_key INT, route_key INT, results_count INT, searches INT
) PARTITIONED BY (month STRING) STORED AS PARQUET LOCATION '{star_base_uri}/fact_search/'"""

ddl_fb = f"""CREATE EXTERNAL TABLE IF NOT EXISTS {database}.fact_booking_event (
  event_id STRING, date_key INT, route_key INT, fare_class_key INT,
  reservation_id STRING, event_type STRING,
  bookings INT, cancellations INT, revenue_cents BIGINT
) STORED AS PARQUET LOCATION '{star_base_uri}/fact_booking_event/'"""

print("[7/7] Registrando tablas en Glue/Athena")
print(f"      DDL fact_search: {run_athena(ddl_fs)}")
print(f"      DDL fact_booking_event: {run_athena(ddl_fb)}")
print(f"      MSCK REPAIR: {run_athena(f'MSCK REPAIR TABLE {database}.fact_search')}")

print("✅ Glue job terminado correctamente")