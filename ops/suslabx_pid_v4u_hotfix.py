#!/usr/bin/env python3
"""Resume V4U SP with the original frozen baseline chain.
V4U's selector replay loop shadows 'pol' with a single V4T selector.
Restore the verified V4Q/V4L inference chain at sp_data entry. Keep the
original V4U source and manifest untouched; explicitly log hotfix provenance.
No threshold, sample, training, or production changes.
"""
import hashlib
import json
import sys
from pathlib import Path

import suslabx_pid_v4u_consolidacao as u

OLD='bff2b81f3ddf0fa7288d37592f73dbec41749b918f0abc017e544f8c30ceb879'
KEYS={'h','j','k','l','jobs'}
need=u.need

def canonical(x):
    return json.loads(json.dumps(x,sort_keys=True))

def restore(a,received,idx,verify):
    """Only accept the chain already committed to the original run manifest."""
    manifest=u.t.readj(a.output/'manifest.json')
    need(manifest['code']==OLD and manifest['uf']=='SP','unexpected V4U manifest')
    chain,rank_index,frozen=verify(a)
    need(KEYS<=set(chain),'invalid frozen chain')
    need(canonical(frozen)==canonical(manifest['frozen']),'frozen SP manifest changed')
    need(canonical(chain)==canonical(manifest['frozen']['policies']),'chain mismatch')
    need(canonical(idx)==canonical(rank_index),'rank index mismatch')
    if KEYS<=set(received):
        need(canonical(received)==canonical(chain),'unexpected existing chain')
    else:
        need({'mode','tier','rule','cut','margin'}<=set(received),'unexpected shadowed selector')
    return chain

def selftest():
    import tempfile
    from types import SimpleNamespace
    with tempfile.TemporaryDirectory() as tmp:
        a=SimpleNamespace(output=Path(tmp))
        chain=dict(h=[{'config':'synthetic'}],j={'type':'SINGLE'},k=[],l=[],jobs={})
        frozen=dict(policies=chain,q_manifest='synthetic')
        idx={'cols':['one']}
        (a.output/'manifest.json').write_text(json.dumps(dict(code=OLD,uf='SP',frozen=frozen)))
        wrong=dict(mode='VETO',tier='SCREEN',rule='ALL',cut=.9,margin=0.)
        verifier=lambda a:(chain,idx,frozen)
        assert restore(a,wrong,idx,verifier)==chain
        assert restore(a,chain,idx,verifier)==chain
        try:restore(a,wrong,{'cols':['different']},verifier)
        except RuntimeError:pass
        else:raise AssertionError('accepted changed index')
        try:restore(a,wrong,idx,lambda a:(chain,idx,{**frozen,'q_manifest':'changed'}))
        except RuntimeError:pass
        else:raise AssertionError('accepted changed parent')
    print('SELFTEST_OK V4U_HOTFIX: policy restoration, manifest/index checks',flush=True)

def main():
    need(u.sha(u.__file__)==OLD,'original V4U source changed')
    if sys.argv[1:]==['--self-test-hotfix']:
        selftest();return
    original=u.sp_data
    # Cached separately for each process and manifest.
    restored={}
    def fixed(a,root,sp,pol,idx,svd,plan,held,side,previous):
        key=(str(a.output),a.msha)
        if key not in restored:
            chain=restore(a,pol,idx,u.s.verify_sp)
            restored[key]=chain
            u.t.atomic(a.output/'hotfix.json',dict(
                patch='V4U_SP_RESTORE_FROZEN_POLICY_CHAIN',
                original_code_sha256=OLD,hotfix_code_sha256=u.sha(__file__),
                manifest_sha256=a.msha,uf='SP',
                change='Restore verified H/J/K/L/jobs chain shadowed by T replay selector',
                no_policy_or_sample_change=True,production_assignments=0))
            print('V4U_HOTFIX_CHAIN_RESTORED',a.msha,flush=True)
        return original(a,root,sp,restored[key],idx,svd,plan,held,side,previous)
    u.sp_data=fixed
    u.EXTRA=tuple(dict.fromkeys(u.EXTRA+('hotfix.json',)))
    try:u.main()
    finally:u.sp_data=original

if __name__=='__main__':main()
