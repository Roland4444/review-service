#!/usr/bin/env python3
"""Install only the exact SBIS WebSocket location next to the active SBIS prefix.
Refuses unknown/custom layouts. Run as root on the existing Nginx host.
"""
import datetime
import os
import pathlib
import re
import shutil
import subprocess
import tempfile

PREFIX = re.compile(r'^([ \t]*)location[ \t]+\^~[ \t]+/sbis-review/[ \t]*\{', re.M)
EXACT = re.compile(r'^\s*location\s*=\s*/sbis-review/live\s*\{', re.M)
START = '# SBIS REVIEW LIVE BEGIN'
END = '# SBIS REVIEW LIVE END'
SNIPPET = pathlib.Path(__file__).with_name('nginx-websocket-location.conf').read_text()
SNIPPET = SNIPPET[SNIPPET.index(START):].rstrip()
EXPECTED = re.compile(r'\bproxy_pass\s+http://127\.0\.0\.1:8091/\s*;')


def transform(text):
    matches = list(PREFIX.finditer(text))
    if not matches:
        return text
    # Current SBIS prefix is a simple block. Never edit a custom nested one.
    for m in matches:
        rest = text[m.end():]
        close = rest.find('}')
        if close < 0 or '{' in rest[:close] or not EXPECTED.search(rest[:close]):
            raise ValueError('Unsupported SBIS location; install snippet manually')
    already = len(EXACT.findall(text))
    if already:
        if already == len(matches) == text.count(START) == text.count(END):
            # Also verify contents, not just markers.
            blocks = re.findall(re.escape(START)+r'(?s:.*?)'+re.escape(END), text)
            if all('\n'.join(line.strip() for line in b.splitlines()) ==
                   '\n'.join(line.strip() for line in SNIPPET.splitlines()) for b in blocks):
                return text
        raise ValueError('Custom or partial WebSocket location; inspect manually')
    def insert(m):
        indent = m.group(1)
        return '\n'.join(indent+line if line else '' for line in SNIPPET.splitlines())+'\n'+m.group(0)
    return PREFIX.sub(insert,text)


def atomic_write(path, data):
    st = path.stat()
    fd, temp = tempfile.mkstemp(prefix='.sbis-review-',dir=path.parent)
    try:
        with os.fdopen(fd,'wb') as f:
            f.write(data)
        os.chown(temp, st.st_uid, st.st_gid)
        shutil.copystat(path,temp)
        os.replace(temp,path)
    finally:
        if os.path.exists(temp):
            os.unlink(temp)


def main():
    if os.geteuid() != 0:
        raise SystemExit('Run with sudo on the Nginx host.')
    result = subprocess.run(['nginx','-T'], capture_output=True,text=True,check=True)
    paths = {pathlib.Path(p).resolve() for p in re.findall(r'^# configuration file (.+):$',result.stdout,re.M)}
    changes = []
    matched = 0
    for path in sorted(paths):
        original = path.read_bytes()
        text = original.decode('utf-8')
        if not PREFIX.search(text):
            continue
        matched += 1
        updated = transform(text).encode('utf-8')
        if updated != original:
            changes.append((path,original,updated))
    if not matched:
        raise SystemExit('Active SBIS prefix not found. Use nginx-websocket-location.conf inside the existing server block.')
    stamp = datetime.datetime.now().strftime('%Y%m%d-%H%M%S-%f')
    # Backups outside sites-enabled so a wildcard include cannot load them.
    backup_dir = pathlib.Path('/var/backups/sbis-review-nginx')/stamp
    written = []
    try:
        for i,(path,original,updated) in enumerate(changes):
            backup_dir.mkdir(parents=True,exist_ok=True,mode=0o700)
            backup = backup_dir/f'{i}-{path.name}'
            backup.write_bytes(original)
            backup.chmod(0o600)
            print(f'Backup: {path} -> {backup}',flush=True)
            written.append((path,original))
            atomic_write(path,updated)
        subprocess.run(['nginx','-t'],check=True)
        subprocess.run(['systemctl','reload','nginx'],check=True)
    except Exception:
        for path,original in reversed(written):
            atomic_write(path,original)
        if written:
            subprocess.run(['nginx','-t'],check=False)
            subprocess.run(['systemctl','reload','nginx'],check=False)
        raise
    print('SBIS WebSocket proxy configured; existing HTTP routes preserved.')


if __name__ == '__main__':
    main()
