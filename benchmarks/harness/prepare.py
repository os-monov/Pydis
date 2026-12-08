#!/usr/bin/env python3
"""Install the pinned Harness checkout and build its unmodified benchmark workers."""
import hashlib
import os
from pathlib import Path
import platform
import subprocess
import tarfile
import urllib.request

HERE = Path(__file__).resolve().parent
COMMIT = '2e39e70496aa02986ca6a820c5d497e816b69d7e'
VERSION = '26.12.1'
ARCHIVE = f'node-v{VERSION}-darwin-arm64.tar.gz'
SHA256 = '1901d539912c02afa10d1cc126943a8855a7eedebe830119463470db5e6c59e8'


def main():
    if (platform.system(), platform.machine()) != ('Darwin', 'arm64'):
        raise RuntimeError('This preparation pins the measured macOS ARM64 environment')
    runtime = HERE / 'runtime'
    runtime.mkdir(exist_ok=True)
    node_root = runtime / f'node-v{VERSION}-darwin-arm64'
    if not node_root.exists():
        archive = runtime / ARCHIVE
        urllib.request.urlretrieve(f'https://nodejs.org/dist/v{VERSION}/{ARCHIVE}', archive)
        if hashlib.sha256(archive.read_bytes()).hexdigest() != SHA256:
            raise RuntimeError('Node distribution SHA256 mismatch')
        with tarfile.open(archive) as source:
            source.extractall(runtime, filter='data')
    upstream = HERE / 'upstream'
    if not upstream.exists():
        subprocess.run(['git', 'init', str(upstream)], check=True)
        subprocess.run(['git', 'remote', 'add', 'origin', 'https://github.com/deepseek-ai/deepseek-harness.git'], cwd=upstream, check=True)
        subprocess.run(['git', 'fetch', '--depth=1', 'origin', COMMIT], cwd=upstream, check=True)
        subprocess.run(['git', 'checkout', '--detach', COMMIT], cwd=upstream, check=True)
    if subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=upstream, text=True).strip() != COMMIT:
        raise RuntimeError('Existing checkout is not the pinned commit; refusing to reset it')
    if subprocess.check_output(['git', 'status', '--porcelain', '--untracked-files=no'], cwd=upstream):
        raise RuntimeError('Existing checkout has tracked modifications; refusing to build')
    env = dict(os.environ)
    env['PATH'] = str(node_root / 'bin') + os.pathsep + env['PATH']
    logs = HERE / 'logs'
    logs.mkdir(exist_ok=True)
    for name, command in [('install', ['pnpm', 'install', '--frozen-lockfile']), ('build', ['pnpm', 'run', 'build:bench'])]:
        print(f'{name}: logging to {logs / (name + ".log")}', flush=True)
        with (logs / (name + '.log')).open('w') as log:
            subprocess.run(command, cwd=upstream, env=env, stdout=log, stderr=subprocess.STDOUT, check=True)
    print('Ready. Stop other builds and benchmarks before running timing samples.')


if __name__ == '__main__':
    main()
