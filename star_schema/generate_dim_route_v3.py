"""
Genera dim_route SCD2 COMPLETA.
- Lee routes_ref + history
- Escanea landing zone para descubrir TODOS los pares (origin, destination) de eventos rp-
- Asegura que cada par esté en dim_route (SCD2 si está en history, default si no)
"""
import os
import boto3
import gzip
import json
import pandas as pd

REF_DIR = os.path.join("..", "parcial3-harness-estudiantes", "ref")
ROUTES_CSV = os.path.join(REF_DIR, "routes_ref.csv")
HISTORY_CSV = os.path.join(REF_DIR, "route_category_history.csv")
OUTPUT = "dim_route.parquet"

BUCKET = "taller-kinesis-636683574371-20261111"
PREFIX = "sensores/"

s3 = boto3.client('s3', region_name='us-east-1')

print("[1/3] Cargando reference data")
routes_ref = pd.read_csv(ROUTES_CSV)
history = pd.read_csv(HISTORY_CSV, parse_dates=["effective_date"])

print("[2/3] Escaneando landing zone para pares rp-")
pairs_from_replay = set()
dec = json.JSONDecoder()
count = 0
pag = s3.get_paginator('list_objects_v2')
for page in pag.paginate(Bucket=BUCKET, Prefix=PREFIX):
    for obj in page.get('Contents', []):
        if not obj['Key'].endswith('.gz'):
            continue
        body = s3.get_object(Bucket=BUCKET, Key=obj['Key'])['Body'].read()
        raw = gzip.decompress(body).decode('utf-8', 'replace')
        pos = 0
        while pos < len(raw):
            while pos < len(raw) and raw[pos] in ' \n\t\r':
                pos += 1
            if pos >= len(raw):
                break
            try:
                o, pos = dec.raw_decode(raw, pos)
            except json.JSONDecodeError:
                break
            if not o.get('event_id', '').startswith('rp-'):
                continue
            count += 1
            et = o.get('event_type')
            if et == 'search_performed':
                pairs_from_replay.add((o['origin'], o['destination']))
            elif et in ('reservation_created', 'reservation_cancelled') and 'route' in o:
                org, dst = o['route'].split('-', 1)
                pairs_from_replay.add((org, dst))

print(f"      Eventos rp- escaneados: {count}")
print(f"      Pares únicos rp-: {len(pairs_from_replay)}")

# Diccionario de SCD2 por ruta
history_by_route = {}
for _, row in history.iterrows():
    history_by_route.setdefault(row['route'], []).append(row)

# Universo total de pares
ref_pairs = set(zip(routes_ref['origin'], routes_ref['destination']))
all_pairs = ref_pairs | pairs_from_replay
print(f"      Pares ref: {len(ref_pairs)} | nuevos de rp-: {len(pairs_from_replay - ref_pairs)} | total: {len(all_pairs)}")

region_map = dict(zip(routes_ref['route'], routes_ref['region']))

print("[3/3] Construyendo dim_route")
rows = []
route_key = 1
for origin, destination in sorted(all_pairs):
    route = f"{origin}-{destination}"
    region = region_map.get(route, "UNKNOWN")
    if route in history_by_route:
        group = sorted(history_by_route[route], key=lambda r: r['effective_date'])
        for i, rv in enumerate(group):
            vf = pd.Timestamp(rv['effective_date']).strftime('%Y-%m-%d')
            if i < len(group) - 1:
                vt = pd.Timestamp(group[i + 1]['effective_date']).strftime('%Y-%m-%d')
                is_cur = False
            else:
                vt = '9999-12-31'
                is_cur = True
            rows.append({
                'route_key': route_key,
                'route': route,
                'origin': origin,
                'destination': destination,
                'region': region,
                'route_category': rv['route_category'],
                'valid_from': vf,
                'valid_to': vt,
                'is_current': is_cur,
            })
            route_key += 1
    else:
        rows.append({
            'route_key': route_key,
            'route': route,
            'origin': origin,
            'destination': destination,
            'region': region,
            'route_category': 'REGIONAL',
            'valid_from': '2023-01-01',
            'valid_to': '9999-12-31',
            'is_current': True,
        })
        route_key += 1

dim_route = pd.DataFrame(rows)
assert (dim_route.groupby('route')['is_current'].sum() == 1).all(), "Cada ruta debe tener 1 versión actual"
multi = dim_route.groupby('route').size()
multi = multi[multi > 1]
print(f"      Total filas: {len(dim_route)}")
print(f"      Rutas con SCD2 (>1 versión): {len(multi)} → {sorted(multi.index.tolist())}")

dim_route.to_parquet(OUTPUT, index=False)
print(f"✅ {OUTPUT} escrito ({len(dim_route)} filas)")