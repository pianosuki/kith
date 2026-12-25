"""Reject unsafe loader paths in actual ELF dynamic-section text."""

from __future__ import annotations

import pytest
import tools.check_wheel_elf_paths as checker


@pytest.mark.parametrize('value', ['', ':', '$ORIGIN:', ':$ORIGIN', '/usr/local/lib', '.', '$LIB'])
def test_current_directory_and_host_search_paths_are_rejected(value: str) -> None:
    with pytest.raises(ValueError, match='unsafe loader search'):
        checker.validate_paths(
            'kith/_libs/libkith_util.so.1', f'(RUNPATH) Library runpath: [{value}]'
        )


def test_private_graft_relative_path_is_allowed() -> None:
    checker.validate_paths(
        'kith/_libs/libkith_state.so.1',
        '(RPATH) Library rpath: [$ORIGIN:$ORIGIN/../../kith_fw.libs]',
    )


def test_origin_path_cannot_escape_wheel() -> None:
    with pytest.raises(ValueError, match='escapes the wheel'):
        checker.validate_paths(
            'kith/_libs/libkith_util.so.1', '(RUNPATH) [$ORIGIN/../../../outside]'
        )


def test_needed_entries_cannot_name_host_files() -> None:
    with pytest.raises(ValueError, match='dependency path'):
        checker.validate_paths(
            'kith/_libs/libkith_state.so.1', '(NEEDED) [/usr/local/lib/libhiredis.so]'
        )


def test_portable_wheel_resolves_grafts_and_platform_libraries() -> None:
    checker.validate_portable(
        'libkith_db.so.1',
        '(NEEDED) [libpq-12345678.so.5.19]\n(NEEDED) [libc.so.6]\n'
        'Name: GLIBC_2.9 Flags: none\nName: GLIBC_2.38 Flags: none',
        {'libpq-12345678.so.5.19'},
    )


@pytest.mark.parametrize('name', ['libpq.so.5', 'libldap.so.2', 'libgssapi_krb5.so.2'])
def test_portable_wheel_rejects_unbundled_clients(name: str) -> None:
    with pytest.raises(ValueError, match='unbundled dependency'):
        checker.validate_portable('libkith_db.so.1', f'(NEEDED) [{name}]', set())


@pytest.mark.parametrize('version', ['2.39', '2.38.1', '2.100', 'PRIVATE'])
def test_portable_wheel_rejects_unsupported_glibc_versions(version: str) -> None:
    with pytest.raises(ValueError, match='unsupported glibc'):
        checker.validate_portable('libpq.so.5', f'Name: GLIBC_{version} Flags: none', set())
