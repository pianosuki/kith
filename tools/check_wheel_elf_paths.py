"""Reject native wheel search paths that escape the package or search CWD."""

from __future__ import annotations

import argparse
import posixpath
import re
import subprocess
import tempfile
import zipfile
from pathlib import Path


_PLATFORM_LIBS = frozenset(
    {
        'ld-linux-x86-64.so.2',
        'libc.so.6',
        'libdl.so.2',
        'libgcc_s.so.1',
        'libm.so.6',
        'libpthread.so.0',
        'librt.so.1',
    }
)
_GLIBC_LIMIT = (2, 38, 0)


def validate_paths(member: str, dynamic_section: str) -> None:
    """Validate a wheel object's loader paths and direct dependency names."""
    for search_path in re.findall(r'\((?:RUNPATH|RPATH)\).*?\[([^]]*)\]', dynamic_section):
        for component in search_path.split(':'):
            if component != '$ORIGIN' and not component.startswith('$ORIGIN/'):
                raise ValueError(f'{member}: unsafe loader search component {component!r}')
            suffix = component.removeprefix('$ORIGIN').lstrip('/')
            destination = posixpath.normpath(
                posixpath.join('/wheel', posixpath.dirname(member), suffix)
            )
            if destination != '/wheel' and not destination.startswith('/wheel/'):
                raise ValueError(f'{member}: loader path escapes the wheel: {component}')
    for dependency in re.findall(r'\(NEEDED\).*?\[([^]]*)\]', dynamic_section):
        if '/' in dependency:
            raise ValueError(f'{member}: absolute or relative dependency path: {dependency}')


def validate_portable(member: str, sections: str, bundled: set[str]) -> None:
    """Require a closed native dependency graph and the release glibc floor."""
    for dependency in re.findall(r'\(NEEDED\).*?\[([^]]+)\]', sections):
        if dependency not in bundled and dependency not in _PLATFORM_LIBS:
            raise ValueError(f'{member}: unbundled dependency {dependency}')
    for name in re.findall(r'Name:\s+(GLIBC_\S+)', sections):
        version = re.fullmatch(r'GLIBC_(\d+)\.(\d+)(?:\.(\d+))?', name)
        if version is None or tuple(map(int, version.groups('0'))) > _GLIBC_LIMIT:
            raise ValueError(f'{member}: unsupported glibc requirement {name}')


def check(wheel_path: Path, *, portable: bool = False) -> int:
    """Inspect every ELF object's actual dynamic section inside a wheel."""
    if portable and not wheel_path.name.endswith('-manylinux_2_38_x86_64.whl'):
        raise ValueError(f'{wheel_path}: expected manylinux_2_38_x86_64')
    with zipfile.ZipFile(wheel_path) as archive, tempfile.TemporaryDirectory() as temporary:
        members = [m for m in archive.namelist() if archive.read(m)[:4] == b'\x7fELF']
        bundled = {Path(m).name for m in members}
        for member in members:
            path = Path(archive.extract(member, temporary))
            sections = subprocess.check_output(['readelf', '-d', '-V', str(path)], text=True)
            validate_paths(member, sections)
            if portable:
                validate_portable(member, sections, bundled)
    if not members:
        raise ValueError(f'{wheel_path}: no ELF objects found')
    return len(members)


def main() -> None:
    """Check the native loader paths of a built or repaired wheel."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('wheel', type=Path)
    parser.add_argument('--portable', action='store_true', help='verify the repaired release wheel')
    args = parser.parse_args()
    count = check(args.wheel, portable=args.portable)
    print(f'wheel ELF paths: {count} objects, package-relative search only')


if __name__ == '__main__':
    main()
