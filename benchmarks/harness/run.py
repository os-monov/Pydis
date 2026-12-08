#!/usr/bin/env python3
"""Verify shared workloads, then alternate fresh-process local timing samples."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from importlib.metadata import distributions
import os
from pathlib import Path
import platform
import shutil
import statistics
import subprocess
import sys

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(ROOT))
from verify import compare, compare_catalog
COMMIT = '2e39e70496aa02986ca6a820c5d497e816b69d7e'
SCENARIOS = ('request-history', 'tool-continuation', 'catalog')


def sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def packages() -> dict[str, str]:
    """Record installed versions without editable paths or package-index URLs."""
    return dict(sorted((dist.metadata['Name'], dist.version) for dist in distributions()))


def command(args: list[str], *, cwd: Path = ROOT, log: Path | None = None) -> str:
    env = dict(os.environ)
    env.pop('NODE_OPTIONS', None)
    env.pop('TSX_TSCONFIG_PATH', None)
    result = subprocess.run([str(arg) for arg in args], cwd=cwd, env=env, text=True,
                            capture_output=True, timeout=180)
    if log:
        log.with_suffix('.stdout.log').write_text(result.stdout)
        log.with_suffix('.stderr.log').write_text(result.stderr)
    if result.returncode:
        raise RuntimeError(f'{args[0]} failed ({result.returncode}): {result.stderr[-6000:]}')
    return result.stdout.strip()


def report(args: list[str], log: Path) -> dict:
    output = command(args, log=log)
    return json.loads(next(line for line in reversed(output.splitlines()) if line.startswith('{')))


def size(root: Path) -> int:
    return sum(path.stat().st_size for path in root.rglob('*') if path.is_file())


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source', type=Path, required=True, help='Clean, pinned, built reference checkout')
    parser.add_argument('--node', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--samples', type=int, default=5)
    parser.add_argument('--scenarios', nargs='+', choices=SCENARIOS, default=SCENARIOS)
    args = parser.parse_args()
    if not __debug__:
        raise RuntimeError('Run without -O: equivalence assertions must remain enabled')
    if args.samples < 1:
        parser.error('--samples must be positive')
    source, output, node = args.source.resolve(), args.output.resolve(), args.node.resolve()
    if command(['git','rev-parse','HEAD'], cwd=source) != COMMIT:
        raise RuntimeError('Reference revision differs from the pinned source')
    if command(['git','status','--porcelain','--untracked-files=no'], cwd=source):
        raise RuntimeError('Reference checkout has tracked changes')
    output.mkdir(parents=True, exist_ok=False)
    fixture_path = output / 'fixture.json'
    reference = [str(node), '--expose-gc', str(HERE / 'reference.mjs'), str(source)]
    python = [sys.executable, str(HERE / 'python_worker.py')]
    commands = {'typescript':reference, 'python':python}
    catalog_commands = {'typescript':[str(node), str(HERE / 'catalog.mjs'), str(source)],
                        'python':[sys.executable, str(HERE / 'catalog.py')]}
    meta = report([*reference, 'fixture', str(fixture_path)], output / 'fixture')
    fixture = json.loads(fixture_path.read_text())
    assert meta['sha256'] == sha(fixture_path)
    assert meta['historySha256'] == sha(output / 'history.json')
    catalog_path = output / 'catalog-fixture.json'
    if 'catalog' in args.scenarios:
        catalog_meta = report([*catalog_commands['typescript'],'fixture',str(catalog_path)], output / 'catalog-fixture')
        assert catalog_meta['sha256'] == sha(catalog_path)
        catalog_fixture = json.loads(catalog_path.read_text())
    tracked = command(['git','ls-files','pydis','benchmarks/harness'], cwd=ROOT).splitlines()
    authored = sorted(set([ROOT / name for name in tracked] + list((ROOT/'pydis').rglob('*.py')) + list(HERE.glob('*.py')) + list(HERE.glob('*.mjs'))))
    artifact_files = sorted(path for path in source.rglob('*.js') if '/lib/' in str(path) and '/node_modules/' not in str(path))
    artifact_files += [path for path in source.rglob('*.node') if '/node_modules/' not in str(path)]
    artifacts = {str(path.relative_to(source)):sha(path) for path in sorted(artifact_files)}
    (output / 'artifacts.json').write_text(json.dumps(artifacts, indent=2))
    metadata = {'createdAt':datetime.now(timezone.utc).isoformat(), 'referenceCommit':COMMIT,
        'pydisBaseCommit':command(['git','rev-parse','HEAD']), 'fixture':meta,
        'codeSha256':{str(path.relative_to(ROOT)):sha(path) for path in authored if path.is_file() and path.suffix in {'.py', '.pyi', '.mjs'}},
        'referenceArtifactsSha256':sha(output / 'artifacts.json'), 'node':command([str(node),'--version']),
        'nodeVersions':json.loads(command([str(node),'-p','JSON.stringify(process.versions)'])),
        'referenceLockSha256':sha(source / 'pnpm-lock.yaml'),
        'referenceSourceSha256':{name:sha(source / 'benchmarks/agent-continuation' / name) for name in ('workload.ts','agent-continuation.worker.ts')},
        'python':sys.version, 'platform':platform.platform(), 'architecture':platform.machine(),
        'cpuCount':os.cpu_count(), 'samples':args.samples, 'scenarios':args.scenarios,
        'warmup':'One verified fresh-process run per implementation/scenario; no in-process warmup.',
        'rssScope':'Whole child process including fixture parsing and setup; MiB, not interval delta.',
        'boundaries':'Setup, fixture decode, seeding, copying, GC, verification, cleanup excluded. request-history excludes resume; tool-continuation includes resume. Both include final flush. Catalog includes first and repeated immutable snapshots; neither worker decodes fixture data in timing samples.'}
    if 'catalog' in args.scenarios:
        metadata['catalogFixture'] = catalog_meta
    codec_sources = [ROOT / 'rust/codec/Cargo.toml', ROOT / 'rust/codec/Cargo.lock']
    codec_sources += list((ROOT / 'rust/codec/src').glob('*.rs'))
    metadata['eventCodecSources'] = {str(path.relative_to(ROOT)):sha(path)
                                      for path in codec_sources if path.exists()}
    metadata['compiledPythonArtifacts'] = {str(path.relative_to(ROOT)):sha(path)
                                           for path in (ROOT / 'pydis').rglob('*.so') if not path.name.startswith('codec.')}
    import pydis.codec
    codec_path = Path(pydis.codec.__file__)
    metadata['eventCodec'] = {'path':f'pydis/{codec_path.name}', 'sha256':sha(codec_path)}
    metadata['buildPackages'] = packages()
    cargo_rustc = Path.home() / '.cargo/bin/rustc'
    if cargo_rustc.exists():
        metadata['rustc'] = command([str(cargo_rustc), '--version', '--verbose'])
    if sys.platform == 'darwin':
        metadata['hardware'] = command(['sysctl','-n','machdep.cpu.brand_string','hw.memsize','hw.ncpu'])
    metadata['zstandard'] = command([sys.executable,'-c','import zstandard; print(zstandard.__version__, zstandard.ZSTD_VERSION)'])
    (output / 'metadata.json').write_text(json.dumps(metadata, indent=2))
    def case_commands(scenario):
        return catalog_commands if scenario == 'catalog' else commands
    def case_fixture(scenario):
        return catalog_path if scenario == 'catalog' else fixture_path
    def seed_dir(scenario, language):
        return output / f'seed-{language}' if scenario != 'catalog' else output / f'seed-catalog-{language}'
    def invocation(scenario, language, command, directory, verification=None):
        argv = [*case_commands(scenario)[language],command,str(case_fixture(scenario)),str(directory)]
        if scenario != 'catalog':
            argv.append(scenario)
        if verification:
            argv.append(str(verification))
        return argv
    for scenario in args.scenarios:
        for language, worker in case_commands(scenario).items():
            directory = seed_dir(scenario, language)
            if directory.exists():
                continue
            print(f'Seeding {scenario}: {language}', flush=True)
            report([*worker,'seed',str(case_fixture(scenario)),str(directory)], directory)
    checks = {}
    for scenario in args.scenarios:
        verified = {}
        for language in commands:
            print(f'Verifying {scenario}: {language}', flush=True)
            directory = output / f'verify-{scenario}-{language}'
            shutil.copytree(seed_dir(scenario, language), directory)
            verification = output / f'{scenario}-{language}.json'
            report(invocation(scenario,language,'run',directory,verification), output / f'verify-{scenario}-{language}')
            verified[language] = json.loads(verification.read_text())
            if scenario == 'catalog':
                continue  # Verification itself reloads all 17 logs outside the timer.
            reloaded_path = output / f'{scenario}-{language}-reloaded.json'
            report(invocation(scenario,language,'inspect',directory,reloaded_path), output / f'reload-{scenario}-{language}')
            reloaded = json.loads(reloaded_path.read_text())
            original = verified[language]['events']
            assert original == reloaded['events'][:len(original)], f'{language} restart changed events'
            extra = reloaded['events'][len(original):]
            assert (not extra if language == 'python' else len(extra) == 1 and extra[0]['type'] == 'session/end-seed'), 'Unexpected resume events'
            assert verified[language]['streams'] == reloaded['streams'], f'{language} restart changed streams'
        if scenario == 'catalog':
            checks[scenario] = compare_catalog(verified['typescript'], verified['python'], catalog_fixture)
        else:
            checks[scenario] = compare(verified['typescript'], verified['python'], fixture, scenario)
            checks[scenario]['checks'].append('fresh-process reload preserves exact persisted prefix and streams (reference appends one session/end-seed)')
        print(f'Equivalence checks passed: {scenario}', flush=True)
    (output / 'verification.json').write_text(json.dumps(checks, indent=2))
    samples = []
    for scenario in args.scenarios:
        for index in range(args.samples):
            order = ('typescript','python') if index % 2 == 0 else ('python','typescript')
            for language in order:
                directory = output / f'sample-{scenario}-{index}-{language}'
                shutil.copytree(seed_dir(scenario,language), directory)
                print(f'Timing {scenario} {index + 1}/{args.samples}: {language}', flush=True)
                measured = report(invocation(scenario,language,'run',directory), directory)
                measured.update(scenario=scenario, language=language, sample=index,
                    persistedBytes=size(directory), seedBytes=size(seed_dir(scenario,language)))
                samples.append(measured)
                # Raw metrics survive even if a later sample fails.
                with (output / 'samples.jsonl').open('a') as file:
                    file.write(json.dumps(measured) + '\n')
                shutil.rmtree(directory)
    summary = {}
    for scenario in args.scenarios:
        summary[scenario] = {}
        for language in commands:
            values = [row for row in samples if row['scenario'] == scenario and row['language'] == language]
            summary[scenario][language] = {metric:{'median':statistics.median(row[metric] for row in values),
                'min':min(row[metric] for row in values),'max':max(row[metric] for row in values)} for metric in
                (('totalMs','firstMs','repeatMs','cpuUserMs','cpuSystemMs','peakRssMb','persistedBytes') if scenario == 'catalog' else
                 ('totalMs','resumeMs','turnsMs','flushMs','cpuUserMs','cpuSystemMs','peakRssMb','persistedBytes'))}
    (output / 'summary.json').write_text(json.dumps(summary, indent=2))
    for group in ('codeSha256','eventCodecSources','compiledPythonArtifacts'):
        for path,digest in metadata[group].items():
            assert sha(ROOT/path)==digest, f'file changed during timing: {path}'
    assert sha(codec_path)==metadata['eventCodec']['sha256']
    print(json.dumps(summary, indent=2))


if __name__ == '__main__':
    main()
