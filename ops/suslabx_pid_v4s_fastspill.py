#!/usr/bin/env python3
"""I/O-only launcher for V4S: redirect ephemeral DuckDB spill, preserve all
V4S code, sample, policies, output paths and manifest/checkpoint verification.
Use an existing local filesystem on a different device, with disk headroom.
"""
import os, sys, hashlib, tempfile, shutil, fcntl, stat
from pathlib import Path
import suslabx_pid_v4s_temporal as s

S_PIN='9dee93be2d8ad4bea65de6fb9ab31aa577990d11eba1a5efe28a7c0132584027'
def need(ok,msg):
    if not ok:raise RuntimeError(msg)
def config():
    need(hashlib.sha256(Path(s.__file__).read_bytes()).hexdigest()==S_PIN,'V4S code changed')
    raw=os.environ.get('V4S_FAST_SPILL')
    need(raw,'set V4S_FAST_SPILL to a private directory on the fast filesystem')
    root=Path(raw).expanduser()
    need(root.is_absolute() and not root.is_symlink(),'absolute non-symlink fast spill directory required')
    root.mkdir(mode=0o700,parents=True,exist_ok=True);root=root.resolve()
    st=root.stat();need(st.st_uid==os.getuid() and stat.S_IMODE(st.st_mode)&0o077==0,'spill directory must be owned by user and private (0700)')
    lake=s.q.ROOT
    need(st.st_dev!=lake.stat().st_dev and not root.is_relative_to(lake),'fast spill must be on another filesystem/device')
    cap=int(os.environ.get('V4S_SPILL_LIMIT_GB','240'))
    reserve=int(os.environ.get('V4S_SPILL_RESERVE_GB','120'))
    need(20<=cap<=1000 and reserve>=100,'unsafe spill limits')
    return root,cap,reserve
def run():
    root,cap,reserve=config()
    def check_space():
        free=shutil.disk_usage(root).free
        need(free>=(cap+reserve)*10**9,f'fast filesystem needs at least {cap+reserve} GB free, has {free/10**9:.1f} GB')
    check_space()
    print(f'FASTSPILL root={root} cap={cap}GB headroom={reserve}GB',flush=True)
    with (root/'.v4s_fastspill.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        with tempfile.TemporaryDirectory(prefix='v4s_',dir=root) as run_tmp:
            original=s.g.orig_connect
            def connect(a,spill):
                check_space()
                dest=Path(tempfile.mkdtemp(prefix='duckdb_',dir=run_tmp))
                # The original connection constructor still sets memory,
                # insertion order and threads; only temporary files move.
                c=original(a,dest)
                try:
                    c.execute(f"SET max_temp_directory_size='{cap}GB'").fetchall()
                    c.execute("SELECT current_setting('temp_directory'), current_setting('max_temp_directory_size')").fetchall()
                except BaseException:
                    c.close();raise
                print('FASTSPILL_CONNECT',str(spill),str(dest),flush=True)
                return c
            s.g.orig_connect=connect
            try:s.main()
            finally:s.g.orig_connect=original
if __name__=='__main__':run()
