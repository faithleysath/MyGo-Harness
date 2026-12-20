#!/usr/bin/env python3
"""Offline workspace, import, schema and generated-asset checks."""
import json
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LAYERS = {
    'mygo-' + name: level
    for level, group in enumerate((
        'foundation',
        'state host sandbox events model ports',
        'engine drivers extensions mesh mcp',
        'harness',
    ), 1)
    for name in group.split()
}
BUILD = 'mygo-build-tools'
PLATFORM = {'install', 'signing', 'service'}


def run(*args):
    return subprocess.check_output(args, cwd=ROOT, text=True)


def banned(name):
    return {'mygo-model', 'rquickjs', 'axum'} if name == 'mygo-state' else {'rusqlite'}


def dependencies(packages):
    for name in set(packages) ^ (set(LAYERS) | {BUILD}):
        yield f'unexpected or missing workspace member: {name}'
    for name, package in packages.items():
        # Declarations retain original names, inactive targets and optional edges.
        for dep in package['dependencies']:
            target = dep['name']
            if target in banned(name):
                yield f'{name}: forbidden dependency {target}'
            if target == BUILD:
                allowed = dep['kind'] == 'build' and name != BUILD
            elif target in LAYERS:
                allowed = LAYERS[target] < LAYERS.get(name, 2)
            elif dep.get('path') or target.startswith('mygo-'):
                allowed = False
            else:
                continue
            if not allowed:
                yield f'{name} -> {target}: forbidden {dep["kind"] or "normal"} edge'


def imports(name, root):
    for path in root.rglob('*.rs'):
        rel = path.relative_to(root)
        if rel.parts[:2] == ('src', 'webui'):
            continue
        source = re.sub(r'//[^\n]*|/\*.*?\*/|"(?:\\.|[^"\\])*"', ' ', path.read_text(), flags=re.S)
        for dep in banned(name):
            if re.search(r'\b' + dep.replace('-', '_') + r'\b', source):
                yield f'{name}/{rel}: forbidden import {dep}'
        platform = (name == 'mygo-harness' and rel.parts[:2] == ('src', 'platform')
                    and Path(rel.parts[2]).stem in PLATFORM)
        if name == 'mygo-host' or rel == Path('build.rs') or platform:
            continue
        # Include grouped imports, module aliases and fully qualified calls.
        aliases = ['process', *re.findall(r'\bprocess\s+as\s+(\w+)', source)]
        module = r'\b(?:' + '|'.join(aliases) + r')\s*::\s*'
        if re.search(module + r'(?:Command\b|\*|\{[^}]*\bCommand\b)', source):
            yield f'{name}/{rel}: use mygo-host for process execution'


def schema(sql):
    sql = re.sub(r"--[^\n]*|/\*.*?\*/|'(?:''|[^'])*'", ' ', sql, flags=re.S).lower()
    if re.search(r'\b(?:references|foreign\s+key|create\s+(?:temp(?:orary)?\s+)?trigger)\b', sql):
        yield 'schema.sql: foreign keys and triggers are forbidden'
    for table in re.finditer(r'\bcreate\s+(?:temp(?:orary)?\s+)?table\s+([^;(]+)\(', sql):
        # Split only at depth one: CHECK expressions can contain lists and calls.
        columns = [[]]
        depth = 1
        for token in re.findall(r'\w+|[,();]', sql[table.end():].split(';', 1)[0]):
            depth += (token == '(') - (token == ')')
            if not depth:
                break
            if depth == 1 and token == ',':
                columns.append([])
            else:
                columns[-1].append(token)
        names = {col[0] for col in columns if col}
        for col in columns:
            if not col or col[0] in {'constraint', 'primary', 'unique', 'check', 'foreign'}:
                yield f'schema.sql: {table[1]}: expected column-level constraint'
            elif 'check' in col and (names - {col[0]}).intersection(col[col.index('check') + 1:]):
                yield f'schema.sql: {table[1]}.{col[0]}: cross-column CHECK'


def checks():
    data = json.loads(run('cargo', 'metadata', '--locked', '--offline', '--format-version', '1', '--no-deps'))
    packages = {p['name']: p for p in data['packages']}
    yield from dependencies(packages)
    for name, package in packages.items():
        yield from imports(name, Path(package['manifest_path']).parent)
    yield from schema((ROOT / 'crates/state/schema.sql').read_text())
    if run('git', 'ls-files', '--', 'crates/harness/src/webui/'):
        yield 'generated webui must not be tracked'
    source = (ROOT / 'crates/harness/src/routes.rs').read_text()
    routes = re.findall(r'\(\s*"(GET|PUT|POST|DELETE|PATCH)"\s*,\s*"([^"]+)"', source)
    spec = json.loads((ROOT / 'crates/harness/src/openapi.json').read_text())
    methods = {'get', 'put', 'post', 'delete', 'patch', 'options', 'trace', 'head'}
    documented = {(m.upper(), path) for path, item in spec['paths'].items()
                  for m in item if m in methods}
    if not routes or len(routes) != len(set(routes)):
        yield 'empty or duplicate route registry'
    for pair in sorted(set(routes) ^ documented):
        yield f'OpenAPI mismatch: {pair}'

    allowed = {
        'mcp_grants': 'server_entry_id,generation,auth_ref,auth_fingerprint,refresher_node,access_credentials,refreshable,revoked,hlc',
        'cluster_membership': 'cluster_id,algorithm,owner_public_key,signed_roster,owner_key_vault',
        'runs': 'id,branch_id,origin_node,driver,model_id,input_head,attempt_no,outcome,usage,metrics,error,times',
        'providers': 'id,name,base_url,protocol,endpoint_ref,archived,hlc',
        'models': 'id,provider_id,model_key,context_window,max_output,modalities,reasoning_options,cache_options,archived,hlc',
        'shared_secrets': 'id,owner_kind,owner_id,endpoint_binding,protected_value,revoked,hlc',
        'entries': 'id,parent_id,name,kind,ext_type,meta,field_clocks,deleted,deleted_ts',
        'file_revisions': 'id,entry_id,parents,blob_hash,byte_len,mime,author,ts',
        'snapshots': 'id,root_entry_id,label,manifest_hash,manifest_len,retained_refs',
        'records': 'id,parent,kind,body,ts',
        'stream_heads': 'stream_id,record_id,tag,removed',
        'turn_settled': 'record_id',
        'inbox': 'id,branch_id,kind,idempotency_key,request_hash,payload,source,target_node,origin_node,notify,withdrawn,ts',
    }
    source = (ROOT / 'crates/state/src/sync.rs').read_text()
    projections = re.findall(r'\(\s*"(\w+)"\s*,\s*"(\w+)"\s*,\s*"([^"]+)"\s*,?\s*\)', source)
    if len(projections) != len(allowed) or {t: cols for t, _, cols in projections} != allowed:
        yield 'sync projections differ from the business column allowlist'
    sql = (ROOT / 'crates/state/schema.sql').read_text()
    for table, key, cols in projections:
        match = re.search(r'CREATE TABLE ' + table + r'\s*\((.*?)\);', sql, re.S)
        names = set(re.findall(r'\b(\w+)\s+(?:TEXT|BLOB|INTEGER)\b', match[1])) if match else set()
        if key not in cols.split(',') or not names.issuperset(cols.split(',')):
            yield f'{table}: invalid sync key or missing columns'


if __name__ == '__main__':
    errors = list(checks())
    if errors:
        sys.exit('\n'.join(errors))
    print('Architecture checks passed')
