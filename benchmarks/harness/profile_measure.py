"""Fresh supervisor: resource accounting includes the client and its runtime child."""
import json
import resource
import subprocess
import sys

result=subprocess.run(sys.argv[1:],text=True,capture_output=True,timeout=120)
usage=resource.getrusage(resource.RUSAGE_CHILDREN)
sys.stderr.write(result.stderr)
if result.returncode:
    sys.stderr.write(result.stdout)
    raise SystemExit(result.returncode)
report=json.loads(next(line for line in reversed(result.stdout.splitlines()) if line.startswith('{')))
report.update(cpuUserMs=usage.ru_utime*1000,cpuSystemMs=usage.ru_stime*1000,
    peakRssMb=usage.ru_maxrss/(1024**2 if sys.platform=='darwin' else 1024))
print(json.dumps(report))
