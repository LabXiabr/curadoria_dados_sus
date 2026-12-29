#!/usr/bin/env python3
"""Compatibility hotfix for V4K: preserve original checkpoint provenance.
Only change profile parsing; existing completed FAST fits are unchanged.
"""
import hashlib
import inspect
from pathlib import Path
import suslabx_pid_v4k_economica as k

EXPECTED = '0ce6ccbdf799df90159a10b760aca9892d8ac11686a7f6a46467e1a53dbf6026'
assert hashlib.sha256(Path(k.__file__).read_bytes()).hexdigest() == EXPECTED, 'Unexpected V4K source'
source = inspect.getsource(k.learn)
old = "k.split('D')"
assert source.count(old) == 1
assert 'WIDED0'.rsplit('D', 1) == ['WIDE', '0']
exec(compile(source.replace(old, "k.rsplit('D', 1)"), __file__, 'exec'), k.__dict__)
print('V4K_HOTFIX', hashlib.sha256(Path(__file__).read_bytes()).hexdigest(), flush=True)
k.main()
