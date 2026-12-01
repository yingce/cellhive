#!/usr/bin/env python3
"""Strict fleet upgrade and follower-loss E2E with real agent processes."""
import argparse
import concurrent.futures
import contextlib
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import socket
import sqlite3
import subprocess
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[2]
LEGACY_REVISION = 'ebf8e23a09fbea8592889b8806e7ecdf3ba2606a'
LEASE_SECONDS = 5


def build_legacy(work):
    binaries = work / 'old-bin'
    binaries.mkdir()
    with tempfile.TemporaryDirectory(dir=work) as tmp:
        archive = Path(tmp) / 'source.tar'
        subprocess.run(['git', 'archive', '--output', archive, LEGACY_REVISION], cwd=ROOT, check=True)
        subprocess.run(['tar', '-xf', archive], cwd=tmp, check=True)
        env = dict(os.environ, CGO_ENABLED='1', CGO_CFLAGS='-O2 -g -DSQLITE_ENABLE_FILESTAT')
        subprocess.run(['go', 'build', '-tags',
                        'sqlite_fts5 sqlite_dbstat sqlite_math_functions sqlite_column_metadata sqlite_preupdate_hook',
                        '-o', str(binaries) + '/', './cmd/cell-agent', './cmd/cellhive'], cwd=tmp, env=env, check=True)
    return binaries


def request(url, token=None, body=None):
    headers = {"Authorization": "Bearer " + token} if token else {}
    try:
        with urlopen(Request(url, data=body, headers=headers), timeout=90) as response:
            return response.status, response.read()
    except HTTPError as error:
        return error.code, error.read()


def wait_until(description, probe, seconds=120):
    deadline = time.monotonic() + seconds
    while True:
        try:
            if probe():
                return
        except (URLError, ConnectionError, TimeoutError):
            pass
        if time.monotonic() >= deadline:
            raise RuntimeError("timed out waiting for " + description)
        time.sleep(.5)


class Cluster:
    def __init__(self, args, work):
        self.base = args.port_base
        self.work = work
        self.procs = {}
        self.env = {k: v for k, v in os.environ.items()
                    if not k.startswith(('CELLHIVE_', 'COS_', 'AWS_', 'OSS_', 'E2E_'))
                    and not k.upper().endswith('_PROXY')}
        self.env.update(CELLHIVE_ROOT_KEY=secrets.token_hex(32), CELLHIVE_DURABILITY='fleet',
                        CELLHIVE_LEASE_TTL=f'{LEASE_SECONDS}s', CELLHIVE_UPLOAD_INTERVAL='30s',
                        E2E_TOKEN_TTL='3600', NO_PROXY='*', no_proxy='*')
        self.bucket = work / 'bucket'
        self.bucket.mkdir()
        self.env['CELLHIVE_BUCKET_DIR'] = str(self.bucket)
        self.s3 = None
        self.name = args.hk_bucket
        if args.hk_bucket:
            if args.hk_bucket == 'cellhive-e2e-hk-1376795072':
                raise ValueError('shared HK review bucket cannot host this isolated cluster')
            if not re.fullmatch(r'[a-z0-9-]+-[0-9]+', args.hk_bucket):
                raise ValueError('invalid HK COS bucket')
            import boto3
            from botocore.config import Config
            credentials = {}
            for line in args.credentials.read_text().splitlines():
                key, _, value = line.strip().removeprefix('export ').partition('=')
                if key in ('AWS_ACCESS_KEY_ID', 'AWS_SECRET_ACCESS_KEY'):
                    credentials[key] = value.strip().strip('"\'')
            access, secret = credentials['AWS_ACCESS_KEY_ID'], credentials['AWS_SECRET_ACCESS_KEY']
            self.s3 = boto3.client('s3', region_name='ap-hongkong',
                                   endpoint_url='https://cos.ap-hongkong.myqcloud.com',
                                   aws_access_key_id=access, aws_secret_access_key=secret,
                                   config=Config(proxies={}, s3={'addressing_style': 'virtual'}))
            if self.s3.list_objects_v2(Bucket=self.name, MaxKeys=1).get('Contents'):
                raise ValueError('HK test requires an exclusively allocated empty bucket')
            self.env.update(CELLHIVE_BUCKET='cos://' + self.name, COS_SECRET_ID=access,
                            COS_SECRET_KEY=secret, COS_ENDPOINT=f'https://{self.name}.cos.ap-hongkong.myqcloud.com')
        self.ns = 'upgrade-' + secrets.token_hex(5)
        self.ledger = {}
        self.binaries = args.new_bin.resolve()
        self.kv_token = self.token('scope', self.ns, 'kv', 'KV')
        self.internal = self.token('internal')

    def token(self, *args):
        return subprocess.check_output(['node', 'scripts/e2e/jwt.cjs', *args], cwd=ROOT,
                                       env=dict(self.env, E2E_BIN=str(self.binaries)), text=True).strip()

    def url(self, node):
        return f'http://127.0.0.1:{self.base + 2 * node}'

    def start(self, node, phase, disk):
        port = self.base + 2 * node
        env = dict(self.env, CELLHIVE_NODE_ID='fleet-' + str(node), CELLHIVE_DATA_DIR=str(self.work / disk),
                   CELLHIVE_REST_ADDR=f'127.0.0.1:{port}', CELLHIVE_ADMIN_ADDR=f'127.0.0.1:{port+1}',
                   CELLHIVE_PEER_URL=self.url(node), CELLHIVE_ADVERTISE=f'127.0.0.1:{port}')
        with (self.work / f'{phase}-{node}.log').open('x') as log:
            proc = subprocess.Popen([self.binaries / 'cell-agent'], env=env, stdout=log, stderr=log)
        self.procs[node] = proc
        def ready():
            if proc.poll() is not None:
                raise RuntimeError(f'{phase} node {node} exited {proc.returncode}')
            return request(self.url(node) + '/readyz')[0] == 200
        wait_until('agent readiness', ready)

    def stop(self, node, crash=False):
        proc = self.procs[node]
        if crash:
            proc.kill()
        else:
            proc.terminate()
        status = proc.wait(timeout=150)
        del self.procs[node]
        if status != (-9 if crash else 0):
            raise RuntimeError(f'agent {node} shutdown status {status}')

    def cli(self, *args):
        subprocess.run([self.binaries / 'cellhive', *args], cwd=ROOT, check=True,
                       env=dict(self.env, CELLHIVE_ADMIN_URL=f'http://127.0.0.1:{self.base+1}'))

    def kv(self, node, key, value=None):
        op = 'get' if value is None else 'put'
        return request(f'{self.url(node)}/v1/kv/{op}?ns={self.ns}&key={key}', self.kv_token, value)

    def counters(self, node):
        code, body = request(self.url(node) + '/metrics', self.internal)
        if code != 200:
            raise RuntimeError(f'metrics HTTP {code}')
        return {k: int(float(v)) for k, v in re.findall(
            r'^cellhive_commit_total\{mode="([^"]+)"\}\s+([\d.eE+-]+)$', body.decode(), re.M)}

    def record_ack(self, key, value, response):
        code, body = response
        if code != 200 or json.loads(body).get('applied') is not True:
            raise RuntimeError(f'{key}: HTTP {code} {body[:500]!r}')
        self.ledger[key] = value
        with (self.work / 'acked.jsonl').open('a') as ledger:
            print(json.dumps([key, value.hex()]), file=ledger)

    def batch(self, label, count):
        before = self.counters(0)
        previous = before
        for i in range(count):
            key = f'{label}-{i}'
            value = secrets.token_bytes(32)
            self.record_ack(key, value, self.kv(0, key, value))
            current = self.counters(0)
            if current.get('fleet', 0) <= previous.get('fleet', 0):
                raise RuntimeError(f'{key}: acknowledged without a new fleet commit')
            if any(current.get(k, 0) != previous.get(k, 0) for k in ('bucket-spool', 'bucket', 'bucket-batch')):
                raise RuntimeError(f'{key}: bucket commit during isolated ordinary write')
            previous = current
        delta = previous.get('fleet', 0) - before.get('fleet', 0)
        print(f'{label}: {count} HTTP acknowledgements, fleet delta={delta}, bucket commit delta=0', flush=True)

    def verify(self, node, label):
        key = next(iter(self.ledger))
        wait_until(label, lambda: self.kv(node, key) == (200, self.ledger[key]))
        for key, value in self.ledger.items():
            if self.kv(node, key) != (200, value):
                raise RuntimeError(f'{label}: missing or wrong value for {key}')
        code, body = request(self.url(node) + f'/v1/internal/resolve?scope={self.ns}/__kv__/KV', self.internal)
        owner = json.loads(body)
        if code != 200 or owner.get('expired') or owner.get('owner', {}).get('node') != f'fleet-{node}':
            raise RuntimeError(f'{label}: read served without expected owner: {body[:500]!r}')
        print(f'{label}: {len(self.ledger)}/{len(self.ledger)} acknowledged values', flush=True)

    def migrate(self):
        # These fixtures contain only never-deleted, first-generation host cells.
        # The migration tool checks the complete inventory, generation, cut and
        # restored image against the target before publishing anything.
        backup = self.work / 'backup'
        if self.s3 is None:
            shutil.copytree(self.bucket, backup)
        else:
            backup.mkdir()
            pages = self.s3.get_paginator('list_objects_v2').paginate(Bucket=self.name, Prefix='cells/')
            for page in pages:
                for obj in page.get('Contents', []):
                    key = obj['Key']
                    if '/ltx/' not in key:
                        continue
                    path = (backup / key).resolve()
                    if not path.is_relative_to(backup):
                        raise ValueError('unsafe replica key')
                    path.parent.mkdir(exist_ok=True, parents=True)
                    self.s3.download_file(self.name, key, str(path))
        source = {k: v for k, v in self.env.items() if not k.startswith('COS_') and k != 'CELLHIVE_BUCKET'}
        source['CELLHIVE_BUCKET_DIR'] = str(backup)
        plan = self.work / 'plan'
        for mode, env in [('prepare', source), ('apply', self.env)]:
            subprocess.run(['scripts/migrate-host-sqlite.sh', mode, '--offline', str(plan)], cwd=ROOT, check=True, env=env)
        entries = json.loads((plan / 'manifest.json').read_text())['Entries']
        converted = {e['Scope'] for e in entries if e['TargetHash']}
        if not {'__platform__/__control__/main', f'{self.ns}/__kv__/KV'} <= converted:
            raise RuntimeError('expected genuine legacy control and KV conversions')

    def outage(self, owner_disk, follower_disk):
        self.stop(1)
        before = self.counters(0)
        value = secrets.token_bytes(32)
        path = self.work / owner_disk / 'cells' / self.ns / '__kv__' / 'KV.db'
        def locally_committed():
            with contextlib.closing(sqlite3.connect(path.as_uri() + '?mode=ro', uri=True)) as db:
                return db.execute("SELECT value FROM _cf_kv WHERE key='outage'").fetchone() == (value,)

        # The public write can wait on its capture ticket. Prove it reached
        # SQLite, then check that it cannot return success until replication resumes.
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(self.kv, 0, 'outage', value)
            # A future version may explicitly reject the write instead of
            # holding the ticket. Only a replication-specific refusal qualifies.
            wait_until('outage write reached owner', lambda: pending.done() or locally_committed(), 15)
            code, body = request(self.url(0) + '/v1/diagnose', self.internal)
            if code != 200 or json.loads(body)['status'] != 'ok':
                raise RuntimeError('owner or object store unavailable during follower fault')
            time.sleep(LEASE_SECONDS * 2)  # Include peer expiry, when auto could fall back.
            rejected = pending.done()
            if rejected:
                code, body = pending.result()
                if code not in (500, 503) or b'fleet commit requires a durable acknowledgement' not in body:
                    raise RuntimeError(f'unexpected result during follower outage: {code} {body[:500]!r}')
            after = self.counters(0)
            if any(after.get(k, 0) != before.get(k, 0) for k in ('fleet', 'bucket-spool', 'bucket', 'bucket-batch')):
                raise RuntimeError('successful commit counter advanced with follower offline')
            self.start(1, 'rejoined', follower_disk)
            if rejected:
                print('outage: ordinary write explicitly refused; owner/bucket healthy, no ACK', flush=True)
                return
            self.record_ack('outage', value, pending.result(timeout=90))
            if self.counters(0).get('fleet', 0) <= after.get('fleet', 0):
                raise RuntimeError('missing fleet commit after follower rejoin')
            print('outage: local commit visible, owner/bucket healthy, no HTTP ACK; same request ACKed after follower rejoin', flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--case', choices=('upgrade', 'follower'), default='upgrade')
    parser.add_argument('--old-bin', type=Path, help='directory containing legacy cell-agent and cellhive')
    parser.add_argument('--new-bin', type=Path, default=ROOT / 'bin')
    parser.add_argument('--hk-bucket', help='exclusive empty ap-hongkong COS test bucket')
    parser.add_argument('--credentials', type=Path, default=Path('/opt/.secrets/s3'))
    parser.add_argument('--port-base', type=int, default=32630)
    args = parser.parse_args()
    with contextlib.ExitStack() as ports:
        for port in range(args.port_base, args.port_base + 6):
            sock = ports.enter_context(socket.socket())
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.bind(('127.0.0.1', port))
            sock.listen()
    work = Path(tempfile.mkdtemp(prefix='cellhive-fleet-upgrade-')).resolve()
    print(f'case={args.case} mode=fleet storage={args.hk_bucket or "fs"} artifacts={work}', flush=True)
    cluster = Cluster(args, work)
    try:
        upgrade = args.case == 'upgrade'
        if upgrade:
            cluster.binaries = args.old_bin.resolve() if args.old_bin else build_legacy(work)
        cluster.start(0, 'initial', 'a')
        cluster.start(1, 'initial', 'b')
        cluster.cli('app', 'create', cluster.ns)
        cluster.cli('resource', 'create', cluster.ns, 'kv', 'KV')
        cluster.batch('initial', 16)
        owner_disk, follower_disk = 'a', 'b'
        if upgrade:
            cluster.stop(0)
            cluster.stop(1)
            cluster.migrate()
            cluster.binaries = args.new_bin.resolve()
            owner_disk, follower_disk = 'new-a', 'new-b'
            time.sleep(LEASE_SECONDS + 1)  # A fresh disk has a new instance identity; let the old lease expire.
            cluster.start(0, 'upgraded', owner_disk)
            cluster.start(1, 'upgraded', follower_disk)
            cluster.verify(0, 'upgraded cold start')
            cluster.batch('upgraded', 16)
        cluster.outage(owner_disk, follower_disk)
        cluster.batch('rejoined', 8)
        cluster.stop(0, crash=True)
        (work / owner_disk).rename(work / 'unmounted-owner-disk')
        cluster.verify(1, 'follower takeover after owner SIGKILL and disk loss')
        cluster.stop(1)
        # A new node identity AND an empty disk exclude local/follower caches.
        cluster.start(2, 'cold', 'fresh-cold')
        cluster.verify(2, 'independent bucket cold restore')
        cluster.stop(2)
        print('PASS', flush=True)
    finally:
        for node in list(cluster.procs):
            proc = cluster.procs[node]
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=30)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()


if __name__ == '__main__':
    main()
