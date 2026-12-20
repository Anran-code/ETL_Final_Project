"""Run the dedicated database on loopback. Initialize credentials only on first launch."""
import json
import subprocess
from tempfile import TemporaryDirectory
from pathlib import Path

from .load import java_command, neo_env, parser, server_config


def main():
    p = parser(__doc__)
    p.add_argument('--initialize', action='store_true', help='First start only. Read GRAPH_PASSWORD from the environment.')
    args = p.parse_args()
    work = args.work.resolve(strict=True)
    home = args.home.resolve(strict=True)
    data = work / 'data'
    meta = json.loads((work / 'import.json').read_text(encoding='utf-8'))
    if (work / 'conf' / 'neo4j.conf').read_text(encoding='utf-8') != server_config(meta['port']):
        p.error('The dedicated loopback configuration has changed')
    if not (data / 'databases' / 'neo4j' / 'neostore').is_file():
        p.error('No imported database')
    java = java_command(args.java, home)
    env = neo_env(work)
    if args.initialize:
        if (data / 'databases' / 'system').exists() or (data / 'dbms' / 'auth.ini').exists():
            p.error('Refusing to reset credentials on an initialized database')
        if len(env.get('GRAPH_PASSWORD', '')) < 8:
            p.error('Set GRAPH_PASSWORD with at least eight characters')
        # Keep the password out of command lines and source files.
        with TemporaryDirectory(dir=work) as tmp:
            src = Path(tmp) / 'Initial.java'
            src.write_text(
                'class Initial { public static void main(String[] a) {'
                'org.neo4j.cli.AdminTool.main(new String[]{"dbms","set-initial-password",'
                'System.getenv("GRAPH_PASSWORD")}); }}\n', encoding='utf-8')
            subprocess.run(java + [str(src)], cwd=work, env=env, check=True)
    elif not (data / 'databases' / 'system').exists() and not (data / 'dbms' / 'auth.ini').exists():
        p.error('Use --initialize for the first start')
    env.pop('GRAPH_PASSWORD', None)
    cmd = java + ['org.neo4j.server.CommunityEntryPoint', '--home-dir=' + str(work),
                  '--config-dir=' + str(work / 'conf')]
    print(f"Listening on http://127.0.0.1:{meta['port']} after startup. Check logs/neo4j.log.", flush=True)
    with subprocess.Popen(cmd, cwd=work, env=env) as server:
        try:
            raise SystemExit(server.wait())
        except KeyboardInterrupt:
            # Ctrl+C reaches both processes. Give the JVM time to flush the transaction log.
            server.wait()


if __name__ == '__main__':
    main()
