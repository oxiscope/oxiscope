#!/usr/bin/env python3
"""Package an already built target. No upload or publication."""
import hashlib
import sys
import tarfile
import zipfile
from pathlib import Path
root = Path(__file__).resolve().parents[1]
target = sys.argv[1]
windows = 'windows' in target
name = 'oxiscope.exe' if windows else 'oxiscope'
binary = root / 'target' / target / 'release' / name
out = root / 'dist'
out.mkdir(exist_ok=True)
archive = out / f'oxiscope-{target}.{"zip" if windows else "tar.gz"}'
files = [(binary, name), (root / 'LICENSE', 'LICENSE'), (root / 'README.md', 'README.md'),
         (root / 'docs/deployment.md', 'docs/deployment.md'),
         (root / 'docs/sdk-compatibility.md', 'docs/sdk-compatibility.md')]
if windows:
    with zipfile.ZipFile(archive, 'w', zipfile.ZIP_DEFLATED) as z:
        for path, name in files: z.write(path, name)
else:
    with tarfile.open(archive, 'w:gz') as t:
        for path, name in files: t.add(path, arcname=name)
archive.with_suffix(archive.suffix + '.sha256').write_text(hashlib.sha256(archive.read_bytes()).hexdigest() + '  ' + archive.name + '\n')
