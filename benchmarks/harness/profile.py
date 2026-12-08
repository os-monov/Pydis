#!/usr/bin/env python3
"""Verify and measure the fourth workload across fresh SDK subprocess trees."""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import platform
import shutil
import statistics
import sys

from run import HERE, ROOT, COMMIT, command, packages, report, sha, size
from verify import compare_profile


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source',type=Path,required=True)
    parser.add_argument('--node',type=Path,required=True)
    parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--samples',type=int,default=5)
    args=parser.parse_args()
    if not __debug__ or args.samples<1:
        raise ValueError('assertions and at least one sample are required')
    source,node,output=args.source.resolve(),args.node.resolve(),args.output.resolve()
    assert command(['git','rev-parse','HEAD'],cwd=source)==COMMIT
    assert not command(['git','status','--porcelain','--untracked-files=no'],cwd=source)
    output.mkdir(parents=True,exist_ok=False)
    cwd=output/'workspace'
    fixture=output/'fixture.json'
    def argv(language,root,verify=''):
        if language=='typescript':
            return [node,HERE/'profile_reference.mjs',source,root,verify,cwd]
        return [sys.executable,HERE/'profile_python.py','run',root,fixture,cwd,verify]
    sources=list((ROOT/'pydis').rglob('*.py'))+list(HERE.glob('*.py'))+list(HERE.glob('*.mjs'))
    sources+=list((ROOT/'rust/codec/src').glob('*.rs'))+[ROOT/'rust/codec/Cargo.toml',ROOT/'rust/codec/Cargo.lock']
    hashes={str(p.relative_to(ROOT)):sha(p) for p in sources}
    artifacts={str(p.relative_to(source)):sha(p) for p in source.rglob('*.js')
               if ('/lib/' in str(p) or '/.dsh-build/' in str(p)) and '/node_modules/' not in str(p)}
    (output/'reference-artifacts.json').write_text(json.dumps(artifacts,indent=2))
    import pydis.codec
    codec_path=Path(pydis.codec.__file__)
    metadata={'createdAt':datetime.now(timezone.utc).isoformat(),'referenceCommit':COMMIT,
        'pydisBaseCommit':command(['git','rev-parse','HEAD']),'codeSha256':hashes,
        'compiledPythonArtifacts':{str(p.relative_to(ROOT)):sha(p) for p in (ROOT/'pydis').rglob('*.so') if not p.name.startswith('codec.')},
        'eventCodec':{'path':f'pydis/{codec_path.name}','sha256':sha(codec_path)},
        'referenceArtifactsSha256':sha(output/'reference-artifacts.json'),'referenceLockSha256':sha(source/'pnpm-lock.yaml'),
        'node':command([node,'--version']),'nodeBinarySha256':sha(node),'python':sys.version,
        'platform':platform.platform(),'architecture':platform.machine(),'cpuCount':os.cpu_count(),
        'packages':packages(),'samples':args.samples,
        'boundaries':'Client start -> subprocess initialize -> 100 serial run/idle operations -> shutdown and subprocess exit. Fixture setup and verification excluded.',
        'cpuScope':'Fresh supervisor RUSAGE_CHILDREN: entire client/runtime process tree lifetime, including imports before the wall timer.',
        'rssScope':'RUSAGE_CHILDREN high-water mark (largest individual process, not sum of simultaneous resident sets).',
        'adaptations':['pydis uses a benchmark stdio client/server, not a shipped public SDK',
            'full tool declarations match; pydis implements only the exercised regular-file view operation',
            'pydis model/selected is an extra durable event and notification',
            'pydis request/config combines provider/model/tools; reference header/context are checked separately before normalization',
            'user/system/step setup event ordering differs; actual model request ordering must match',
            'TypeScript also installs auth, inventory, PTY, image handling, token metering and retry/compaction policies; pydis omits these, and the fixture never triggers retries or compaction',
            'both keep default runtime GC and checkpoint before steps, requests, and top-level tool execution']}
    if sys.platform=='darwin':
        metadata['hardware']=command(['sysctl','-n','machdep.cpu.brand_string','hw.memsize','hw.ncpu'])
    (output/'metadata.json').write_text(json.dumps(metadata,indent=2))
    print('Verifying SDK TypeScript production profile',flush=True)
    report(argv('typescript',output/'verify-typescript',output/'typescript.json'),output/'verify-typescript')
    reference=json.loads((output/'typescript.json').read_text())
    fixture.write_text(json.dumps(reference['fixture']))
    print('Verifying SDK pydis subprocess profile',flush=True)
    report(argv('python',output/'verify-python',output/'python.json'),output/'verify-python')
    python=json.loads((output/'python.json').read_text())
    verification=compare_profile(reference,python)
    report([sys.executable,HERE/'profile_python.py','inspect',output/'verify-python',fixture,cwd,output/'reload.json'],output/'reload')
    assert json.loads((output/'reload.json').read_text())['events']==python['events']
    verification['checks'].append('fresh-process pydis reload preserves every event exactly; TypeScript audit reads the closed on-disk log')
    (output/'verification.json').write_text(json.dumps(verification,indent=2))
    metadata.update(fixtureSha256=sha(fixture),verificationSha256=sha(output/'verification.json'))
    (output/'metadata.json').write_text(json.dumps(metadata,indent=2))
    samples=[]
    for index in range(args.samples):
        for language in (('typescript','python') if index%2==0 else ('python','typescript')):
            root=output/f'sample-{index}-{language}'
            print(f'Timing SDK {index+1}/{args.samples}: {language}',flush=True)
            row=report([sys.executable,HERE/'profile_measure.py',*argv(language,root)],root)
            row.update(language=language,sample=index,persistedBytes=size(root/'profile-sessions'))
            samples.append(row)
            with (output/'samples.jsonl').open('a') as stream:
                stream.write(json.dumps(row)+'\n')
            shutil.rmtree(root)
    for path,digest in hashes.items():
        assert sha(ROOT/path)==digest, f'code changed during timing: {path}'
    assert sha(codec_path)==metadata['eventCodec']['sha256']
    for path,digest in metadata['compiledPythonArtifacts'].items():
        assert sha(ROOT/path)==digest, f'compiled module changed during timing: {path}'
    metrics=('totalMs','bootMs','turnsMs','closeMs','cpuUserMs','cpuSystemMs','peakRssMb','persistedBytes')
    summary={lang:{metric:{'median':statistics.median(r[metric] for r in samples if r['language']==lang),
        'min':min(r[metric] for r in samples if r['language']==lang),'max':max(r[metric] for r in samples if r['language']==lang)}
        for metric in metrics} for lang in ('typescript','python')}
    (output/'summary.json').write_text(json.dumps(summary,indent=2))
    print(json.dumps(summary,indent=2))


if __name__=='__main__':
    main()
