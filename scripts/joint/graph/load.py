"""Import a frozen JSONL snapshot into a new dedicated Neo4j Community 5.26 home."""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import shutil
import subprocess

from .stage import stage


def now():
    return datetime.now(timezone.utc).isoformat()


def java_command(java, installation, threads=4):
    return [java, f'-XX:ActiveProcessorCount={threads}', '-Xms512m', '-Xmx1100m',
            '--enable-native-access=ALL-UNNAMED', '--add-opens=java.base/java.nio=ALL-UNNAMED',
            '--add-opens=java.base/java.io=ALL-UNNAMED', '--add-opens=java.base/sun.nio.ch=ALL-UNNAMED',
            '-cp', str(installation / 'lib' / '*')]


def neo_env(work):
    return dict(os.environ, NEO4J_HOME=str(work), NEO4J_CONF=str(work / 'conf'))


def server_config(port):
    if not 1024 <= port <= 65535:
        raise ValueError('Choose a local HTTP port from 1024 to 65535')
    return f'''server.default_listen_address=127.0.0.1
server.http.enabled=true
server.http.listen_address=127.0.0.1:{port}
server.http.advertised_address=127.0.0.1:{port}
server.bolt.enabled=false
server.https.enabled=false
server.memory.heap.initial_size=512m
server.memory.heap.max_size=1100m
server.memory.pagecache.size=900m
dbms.security.auth_enabled=true
db.tx_log.rotation.retention_policy=2 days 2G
'''


def parser(description):
    p = argparse.ArgumentParser(description=description)
    p.add_argument('--home', type=Path, required=True, help='Read-only Neo4j 5.26.0 distribution')
    p.add_argument('--work', type=Path, required=True, help='Dedicated database home')
    p.add_argument('--java', default='java', help='Java executable on PATH or absolute path')
    return p


def main():
    p = parser(__doc__)
    p.add_argument('--source', type=Path, required=True)
    p.add_argument('--expected-manifest', type=Path, required=True)
    p.add_argument('--workers', type=int, default=4)
    p.add_argument('--threads', type=int, default=8)
    p.add_argument('--port', type=int, default=7476)
    args = p.parse_args()
    work = args.work.resolve()
    home = args.home.resolve(strict=True)
    source = args.source.resolve(strict=True)
    if not (home / 'lib' / 'neo4j-5.26.0.jar').is_file():
        p.error('Expected a Neo4j Community 5.26.0 distribution')
    if min(args.workers, args.threads) < 1 or home == work or home in work.parents:
        p.error('Use positive concurrency and a separate destination')
    config = server_config(args.port)
    started = now()
    inputs, metadata = stage(source, args.expected_manifest, work, args.workers)
    conf = work / 'conf'
    conf.mkdir()
    (conf / 'neo4j.conf').write_text(config, encoding='utf-8')
    for xml in ('user-logs.xml', 'server-logs.xml'):
        shutil.copyfile(home / 'conf' / xml, conf / xml)
    args_java = java_command(args.java, home, args.threads)
    cmd = args_java + ['org.neo4j.cli.AdminTool', 'database', 'import', 'full', 'neo4j',
                       '--strict=true', '--bad-tolerance=0', '--multiline-fields=true',
                       '--max-off-heap-memory=1250m', f'--threads={args.threads}',
                       '--report-file=import.report', '--high-parallel-io=on']
    cmd.extend(f'--{kind}={label}={file.as_posix()}' for kind, label, file in inputs)
    subprocess.run(cmd, cwd=work, env=neo_env(work), check=True)
    if not (work / 'data' / 'databases' / 'neo4j' / 'neostore').is_file():
        raise ValueError('No completed database in the dedicated directory')
    metadata.update(port=args.port, started_at=started, imported_at=now())
    with (work / 'import.json').open('x', encoding='utf-8') as f:
        json.dump(metadata, f, indent=2)
        f.write('\n')


if __name__ == '__main__':
    main()
