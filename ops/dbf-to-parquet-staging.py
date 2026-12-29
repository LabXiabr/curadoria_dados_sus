#!/usr/bin/env python3
"""Strict pilot for classic dBase III files from Wine/TabWin.
Preserve field text and padding, never drop rows, fail on unsupported layouts.
No publication, no PostgreSQL access; CSV and Parquet are staging only.
"""
import argparse
import csv
import hashlib
import json
import os
import struct
from pathlib import Path


def read_exact(f, n):
    b = f.read(n)
    if len(b) != n:
        raise ValueError(f'Truncated DBF: expected {n} bytes, got {len(b)}')
    return b


def convert_csv(src, dst, encoding):
    with src.open('rb') as f:
        h = read_exact(f, 32)
        if h[0] != 3:
            raise ValueError(f'Unsupported DBF version: 0x{h[0]:02x}')
        rows, hlen, rlen = struct.unpack_from('<IHH', h, 4)
        if hlen < 65 or (hlen - 33) % 32 or rlen < 2:
            raise ValueError('Unsupported header or record length')
        fields = []
        for _ in range((hlen - 33) // 32):
            b = read_exact(f, 32)
            original = b[:11].split(b'\x00', 1)[0].decode('ascii').strip()
            name = original.lower()
            kind = chr(b[11]); width = b[16]; decimals = b[17]
            if not name or kind not in 'CNFDL' or not width:
                raise ValueError(f'Unsupported DBF field: {original!r} {kind!r} {width}')
            fields.append(dict(name=name, original_name=original, type=kind,
                               width=width, decimals=decimals))
        names = [x['name'] for x in fields]
        if len(set(names)) != len(names) or read_exact(f, 1) != b'\r':
            raise ValueError('Duplicate fields or invalid header terminator')
        if 1 + sum(x['width'] for x in fields) != rlen:
            raise ValueError('Field widths do not match DBF record length')
        expected = hlen + rows * rlen
        if src.stat().st_size not in (expected, expected+1):
            raise ValueError(f'DBF size inconsistent: expected {expected} (+ optional EOF), got {src.stat().st_size}')
        with dst.open('x', encoding='utf-8', newline='') as g:
            w = csv.writer(g, quoting=csv.QUOTE_ALL, lineterminator='\n')
            w.writerow(names)
            for i in range(rows):
                record = read_exact(f, rlen)
                if record[:1] != b' ':
                    raise ValueError(f'Record {i+1}: invalid or deleted flag {record[:1]!r}; no silent omission')
                pos = 1; vals = []
                for field in fields:
                    end = pos + field['width']
                    try:
                        vals.append(record[pos:end].decode(encoding, errors='strict'))
                    except UnicodeError as e:
                        raise ValueError(f'Record {i+1} field {field["name"]}: {e}') from e
                    pos = end
                w.writerow(vals)
            if f.read() not in (b'', b'\x1a'):
                raise ValueError('Unexpected bytes after DBF records')
    return dict(rows=rows, header_length=hlen, record_length=rlen,
                dbf_version=h[0], language_driver=h[29], encoding=encoding,
                fields=fields)


def sha(p):
    with p.open('rb') as f:
        return hashlib.file_digest(f, 'sha256').hexdigest()


def main():
    import pyarrow as pa
    import pyarrow.csv as pacsv
    import pyarrow.parquet as pq
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--dbf', type=Path, required=True)
    ap.add_argument('--dbc', type=Path, required=True)
    ap.add_argument('--out', type=Path, required=True)
    ap.add_argument('--encoding', default='ascii')
    a = ap.parse_args()
    a.out.mkdir(parents=True, exist_ok=False)
    csvpath = a.out/'source.csv'
    partial = a.out/'data.parquet.partial'
    dest = a.out/'data.parquet'
    info = convert_csv(a.dbf, csvpath, a.encoding)
    schema = pa.schema([(f['name'], pa.string()) for f in info['fields']],
                       metadata={b'dbf_fields': json.dumps(info['fields']).encode(),
                                 b'dbf_encoding': a.encoding.encode()})
    n = 0
    with pq.ParquetWriter(partial, schema, compression='zstd') as writer:
        if info['rows']:
            reader = pacsv.open_csv(csvpath,
                read_options=pacsv.ReadOptions(use_threads=False, block_size=8*1024**2),
                parse_options=pacsv.ParseOptions(newlines_in_values=True, ignore_empty_lines=False),
                convert_options=pacsv.ConvertOptions(column_types=schema,
                    strings_can_be_null=False, null_values=[]))
            for batch in reader:
                batch.validate(full=True)
                writer.write_batch(batch, row_group_size=122880)
                n += batch.num_rows
    p = pq.ParquetFile(partial)
    decoded = 0
    for batch in p.iter_batches(batch_size=65536, use_threads=False):
        batch.validate(full=True); decoded += batch.num_rows
    if n != info['rows'] or decoded != n or p.metadata.num_rows != n or not p.schema_arrow.equals(schema, check_metadata=True):
        raise ValueError('DBF/CSV/Parquet count or schema mismatch')
    # Verify every decoded Parquet value against the CSV, in row order.
    with csvpath.open(encoding='utf-8', newline='') as f:
        r = csv.reader(f)
        if next(r) != schema.names: raise ValueError('CSV header mismatch')
        compared = 0
        for batch in p.iter_batches(batch_size=8192, use_threads=False):
            for vals in zip(*(c.to_pylist() for c in batch.columns)):
                if list(vals) != next(r, None): raise ValueError(f'CSV/Parquet content mismatch at row {compared+1}')
                compared += 1
        if compared != n or next(r, None) is not None: raise ValueError('CSV/Parquet row mismatch')
    os.replace(partial, dest)
    info.update(status='STAGING_OK', dbc=str(a.dbc), dbf=str(a.dbf),
                dbc_sha256=sha(a.dbc), dbf_sha256=sha(a.dbf),
                csv_sha256=sha(csvpath), parquet_sha256=sha(dest),
                parquet_bytes=dest.stat().st_size, parquet_rows=n,
                storage='all fields are strings; original DBF padding retained; not Bronze',
                dbf_header_dbc_match=None)
    with a.dbc.open('rb') as f:
        h = f.read(32)
    info['dbc_header_hex'] = h.hex()
    if len(h)==32 and h[0]==3:
        info['dbc_header_candidate_rows'] = struct.unpack_from('<I', h, 4)[0]
    (a.out/'manifest.json').write_text(json.dumps(info, indent=2, ensure_ascii=False)+'\n')
    print('STAGING_OK', n, 'rows', dest)

if __name__ == '__main__':
    main()
