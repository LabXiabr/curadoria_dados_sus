#!/usr/bin/env python3
"""SUSLabX vectorized classic DBF staging converter. No data publication.
DBF -> Arrow batches -> CSV and Parquet; compare both back to DBF in row order.
Same text/padding/null semantics and manifest contract as strict v1.
"""
import argparse
import csv
import hashlib
import json
import os
import struct
import time
from pathlib import Path


def sha(p):
    with p.open('rb') as f:
        return hashlib.file_digest(f, 'sha256').hexdigest()


def exact(f, n):
    b = f.read(n)
    if len(b) != n:
        raise ValueError(f'Truncated DBF: expected {n}, got {len(b)}')
    return b


def header(src, encoding):
    with src.open('rb') as f:
        h = exact(f, 32)
        if h[0] != 3:
            raise ValueError(f'Unsupported DBF version: 0x{h[0]:02x}')
        rows, hlen, rlen = struct.unpack_from('<IHH', h, 4)
        if hlen < 65 or (hlen-33) % 32 or rlen < 2:
            raise ValueError('Unsupported header or record length')
        fields = []
        for _ in range((hlen-33)//32):
            b = exact(f, 32)
            original = b[:11].split(b'\x00', 1)[0].decode('ascii').strip()
            name = original.lower(); kind = chr(b[11]); width = b[16]
            if not name or kind not in 'CNFDL' or not width:
                raise ValueError(f'Unsupported DBF field: {original!r} {kind!r} {width}')
            fields.append(dict(name=name, original_name=original, type=kind,
                               width=width, decimals=b[17]))
        names = [x['name'] for x in fields]
        if len(set(names)) != len(names) or exact(f, 1) != b'\r':
            raise ValueError('Duplicate fields or invalid header terminator')
        if 1+sum(x['width'] for x in fields) != rlen:
            raise ValueError('Field widths do not match DBF record length')
        expected = hlen+rows*rlen
        if src.stat().st_size not in (expected, expected+1):
            raise ValueError(f'DBF size inconsistent: expected {expected} (+ optional EOF), got {src.stat().st_size}')
    return dict(rows=rows, header_length=hlen, record_length=rlen,
                dbf_version=h[0], language_driver=h[29], encoding=encoding, fields=fields)


def utf8_buffers(raw, n, width, encoding):
    import numpy as np
    # Each field is contiguous in this buffer. Preserve every byte including
    # NUL, spaces, quotes and leading zeros; do not use NumPy fixed strings.
    if raw.isascii():
        return np.arange(n+1, dtype='<i4')*width, raw
    if encoding == 'ascii':
        raw.decode('ascii', errors='strict')  # raises standard UnicodeDecodeError
    lengths = width + np.count_nonzero(np.frombuffer(raw, dtype=np.uint8).reshape(n, width) >= 128, axis=1)
    offsets = np.empty(n+1, dtype='<i4'); offsets[0] = 0
    np.cumsum(lengths, dtype=np.int32, out=offsets[1:])
    data = raw.decode('latin-1', errors='strict').encode('utf-8')
    if int(offsets[-1]) != len(data):
        raise ValueError('UTF-8 offset mismatch')
    return offsets, data


def dbf_batches(src, info, schema, chunk_rows):
    import numpy as np
    import pyarrow as pa
    rlen = info['record_length']; rows = info['rows']
    chunk_rows = min(chunk_rows, max(1, 64*1024**2//rlen))
    with src.open('rb') as f:
        f.seek(info['header_length'])
        for start in range(0, rows, chunk_rows):
            n = min(chunk_rows, rows-start)
            matrix = np.frombuffer(exact(f, n*rlen), dtype=np.uint8).reshape(n, rlen)
            invalid = np.flatnonzero(matrix[:, 0] != 32)
            if invalid.size:
                raise ValueError(f'Record {start+int(invalid[0])+1}: invalid or deleted flag; no silent omission')
            arrays = []; pos = 1
            for field in info['fields']:
                width = field['width']; end = pos+width
                offsets, data = utf8_buffers(matrix[:, pos:end].tobytes(), n, width, info['encoding'])
                arr = pa.Array.from_buffers(pa.string(), n, [None, pa.py_buffer(offsets), pa.py_buffer(data)], null_count=0)
                arrays.append(arr); pos = end
            b = pa.RecordBatch.from_arrays(arrays, schema=schema)
            b.validate(full=True)
            yield b
        if f.read() not in (b'', b'\x1a'):
            raise ValueError('Unexpected bytes after DBF records')


class Comparator:
    """Compare streams even if they have different batch boundaries."""
    def __init__(self, stream, names, label):
        self.stream = iter(stream); self.names = names; self.label = label
        self.batch = None; self.pos = 0; self.rows = 0

    def advance(self):
        while self.batch is None or self.pos == self.batch.num_rows:
            self.batch = next(self.stream, None); self.pos = 0
            if self.batch is None:
                return False
            if self.batch.schema.names != self.names:
                raise ValueError(self.label+' schema/order mismatch')
            self.batch.validate(full=True)
            if self.batch.num_rows:
                return True
        return True

    def compare(self, expected):
        i = 0
        while i < expected.num_rows:
            if not self.advance():
                raise ValueError(self.label+' ended early')
            n = min(expected.num_rows-i, self.batch.num_rows-self.pos)
            for j, name in enumerate(self.names):
                if not expected.column(j).slice(i, n).equals(self.batch.column(j).slice(self.pos, n)):
                    raise ValueError(f'{self.label} DBF content mismatch, field {name}, rows {self.rows+1}..{self.rows+n}')
            i += n; self.pos += n; self.rows += n

    def finish(self, n):
        if self.rows != n or self.advance():
            raise ValueError(self.label+' row count mismatch')


def compare_parquets(path1, path2):
    import pyarrow.parquet as pq
    a, b = pq.ParquetFile(path1), pq.ParquetFile(path2)
    if not a.schema_arrow.equals(b.schema_arrow, check_metadata=True) or a.metadata.num_rows != b.metadata.num_rows:
        raise ValueError('Baseline and fast Parquet schema/count differ')
    comp = Comparator(b.iter_batches(batch_size=65536, use_threads=False), a.schema_arrow.names, 'BASELINE_VS_FAST')
    for batch in a.iter_batches(batch_size=49152, use_threads=False):
        batch.validate(full=True); comp.compare(batch)
    comp.finish(a.metadata.num_rows)
    print('BASELINE_VS_FAST_EXACT', comp.rows, flush=True)


def main():
    import pyarrow as pa
    import pyarrow.csv as pacsv
    import pyarrow.parquet as pq
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--dbf', type=Path, required=True)
    ap.add_argument('--dbc', type=Path, required=True)
    ap.add_argument('--out', type=Path, required=True)
    ap.add_argument('--encoding', choices=['ascii','latin-1'], default='ascii')
    ap.add_argument('--chunk-rows', type=int, default=65536)
    ap.add_argument('--compare-parquet', type=Path, help='Independent strict baseline comparison')
    a = ap.parse_args()
    if not 1 <= a.chunk_rows <= 122880:
        ap.error('chunk-rows must be 1..122880')
    pa.set_cpu_count(1); pa.set_io_thread_count(1)
    t0 = time.monotonic(); dbf_hash = sha(a.dbf); dbc_hash = sha(a.dbc)
    info = header(a.dbf, a.encoding)
    schema = pa.schema([(x['name'], pa.string()) for x in info['fields']],
        metadata={b'dbf_fields':json.dumps(info['fields']).encode(), b'dbf_encoding':a.encoding.encode()})
    a.out.mkdir(parents=True, exist_ok=False)
    csvpath = a.out/'source.csv'; partial = a.out/'data.parquet.partial'; dest = a.out/'data.parquet'
    t1 = time.monotonic(); n = 0
    with pacsv.CSVWriter(csvpath, schema, write_options=pacsv.WriteOptions(include_header=True, quoting_style='all_valid')) as cw, pq.ParquetWriter(partial, schema, compression='zstd') as pw:
        if not info['rows']:
            cw.write_batch(pa.RecordBatch.from_arrays([pa.array([], type=pa.string()) for _ in schema], schema=schema))
        for batch in dbf_batches(a.dbf, info, schema, a.chunk_rows):
            cw.write_batch(batch); pw.write_batch(batch, row_group_size=122880); n += batch.num_rows
    t2 = time.monotonic()
    p = pq.ParquetFile(partial)
    if n != info['rows'] or p.metadata.num_rows != n or not p.schema_arrow.equals(schema, check_metadata=True):
        raise ValueError('DBF/Parquet count or schema mismatch')
    pc = Comparator(p.iter_batches(batch_size=49152,use_threads=False), schema.names, 'PARQUET')
    # Independently decode CSV and compare ALL values of both outputs to DBF.
    if n:
        reader = pacsv.open_csv(csvpath,
            read_options=pacsv.ReadOptions(use_threads=False, block_size=max(8*1024**2,4*info['record_length'])),
            parse_options=pacsv.ParseOptions(newlines_in_values=True, ignore_empty_lines=False),
            convert_options=pacsv.ConvertOptions(column_types=schema, strings_can_be_null=False, null_values=[]))
        cc = Comparator(reader, schema.names, 'CSV')
        for expected in dbf_batches(a.dbf, info, schema, a.chunk_rows):
            pc.compare(expected); cc.compare(expected)
        cc.finish(n)
    else:
        with csvpath.open(encoding='utf-8', newline='') as f:
            reader = csv.reader(f)
            if next(reader, None) != schema.names or next(reader, None) is not None:
                raise ValueError('Zero-row CSV header/content mismatch')
        # Also validate DBF EOF even for zero records.
        for _ in dbf_batches(a.dbf, info, schema, a.chunk_rows):
            raise ValueError('Unexpected rows in empty DBF')
    pc.finish(n)
    t3 = time.monotonic()
    if sha(a.dbf) != dbf_hash or sha(a.dbc) != dbc_hash:
        raise ValueError('Source changed during conversion')
    csv_hash = sha(csvpath); pq_hash = sha(partial)
    with a.dbc.open('rb') as f: h = f.read(32)
    info['dbc_header_hex'] = h.hex()
    if len(h)==32 and h[0]==3:
        info['dbc_header_candidate_rows'] = struct.unpack_from('<I', h, 4)[0]
        if info['dbc_header_candidate_rows'] != n:
            raise ValueError('DBC/DBF header row count mismatch')
    if a.compare_parquet:
        compare_parquets(a.compare_parquet, partial)
    os.replace(partial, dest)
    info.update(status='STAGING_OK', dbc=str(a.dbc), dbf=str(a.dbf), dbc_sha256=dbc_hash, dbf_sha256=dbf_hash,
                csv_sha256=csv_hash, parquet_sha256=pq_hash, parquet_bytes=dest.stat().st_size, parquet_rows=n,
                csv_bytes=csvpath.stat().st_size, dbf_header_dbc_match=None,
                storage='all fields are strings; original DBF padding retained; not Bronze',
                method='numpy-strided-DBF; Arrow CSV/Parquet; exact full DBF vs CSV and Parquet, row order',
                numpy_version=__import__('numpy').__version__, pyarrow_version=pa.__version__,
                timings={'initial_hash_header':round(t1-t0,6),'write':round(t2-t1,6),'verify':round(t3-t2,6),'total':round(time.monotonic()-t0,6)})
    (a.out/'manifest.json').write_text(json.dumps(info,indent=2,ensure_ascii=False)+'\n')
    print('STAGING_OK',n,'rows',dest, json.dumps(info['timings']),flush=True)

if __name__ == '__main__': main()
