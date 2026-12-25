"""Verify the checkout's CI and development dependencies offline."""

from __future__ import annotations

import re
import sys
import tomllib
from pathlib import Path

import yaml
from packaging.requirements import Requirement
from packaging.specifiers import SpecifierSet


_LOADER = getattr(yaml, "CSafeLoader", yaml.SafeLoader)
_PROVISION = "scripts/provision-ci.sh"
_LOCAL = "scripts/ci-local.sh"
_DEV = ".devcontainer/Dockerfile"
_HOOKS = ".pre-commit-config.yaml"
_TEST = "scripts/test-requirements.txt"
_WORKFLOWS = ".github/workflows"
_REVIEW = "tools/ci-pins.toml"


class _Pins:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.errors: list[str] = []
        self.review = tomllib.loads(self.read(_REVIEW))
        self.project = tomllib.loads(self.read("pyproject.toml"))
        self.lock = tomllib.loads(self.read("uv.lock"))
        self.versions = {p["name"]: p["version"] for p in self.lock["package"] if "version" in p}
        self.workflows = {
            path.stem: yaml.load(path.read_text(), Loader=_LOADER)["jobs"]
            for path in sorted((root / _WORKFLOWS).glob("*.y*ml"))
        }

    def read(self, name: str) -> str:
        return (self.root / name).read_text(encoding="utf-8")

    def expect(self, where: str, actual: object, expected: object) -> None:
        if actual != expected:
            self.errors.append(f"{where}: expected {expected!r}, found {actual!r}")

    def matches(self, name: str, pattern: str) -> list[str]:
        lines = (line for line in self.read(name).splitlines() if not line.lstrip().startswith("#"))
        return re.findall(pattern, "\n".join(lines), re.MULTILINE)

    def single(self, name: str, pattern: str) -> str:
        values = set(self.matches(name, pattern))
        if len(values) != 1:
            raise ValueError(f"{name}: expected one value for {pattern}, found {sorted(values)}")
        return values.pop()

    def project_constraints(self) -> None:
        project = self.project["project"]
        uv = self.project["tool"]["uv"]
        self.expect("uv.lock Python", self.lock["requires-python"], project["requires-python"])
        self.expect("uv.lock cutoff", self.lock["options"]["exclude-newer"], uv["exclude-newer"])
        self.expect("pyproject.toml runtime dependencies", project["dependencies"], [])
        (root,) = (p for p in self.lock["package"] if p["name"] == project["name"])
        groups = self.project["dependency-groups"]
        self.expect("visual extra", project["optional-dependencies"]["visual"], groups["visual"])
        metadata = root["metadata"]
        self.expect("uv.lock dependency groups", sorted(metadata["requires-dev"]), sorted(groups))
        for group, requirements in groups.items():
            locked = metadata["requires-dev"][group]
            self.expect(
                f"uv.lock {group}",
                sorted(p["name"] + p["specifier"] for p in locked),
                sorted(requirements),
            )
            for text in requirements:
                requirement = Requirement(text)
                self.satisfies("uv.lock", requirement, self.versions[requirement.name])
        self.expect(
            "uv.lock visual extra",
            [p["name"] + p["specifier"] for p in metadata["requires-dist"]],
            groups["visual"],
        )
        tools = {
            key: self.single(_PROVISION, rf"\b{key}==([\d.]+)")
            for key in ("cmake", "ninja", "uv", "pre-commit")
        }
        tools["hatchling"] = self.single(_HOOKS, r"hatchling==([\d.]+)")
        for text in self.project["build-system"]["requires"]:
            requirement = Requirement(text)
            self.satisfies(_PROVISION, requirement, tools[requirement.name])
        self.satisfies(_PROVISION, Requirement("uv" + uv["required-version"]), tools["uv"])
        self.satisfies(
            _PROVISION,
            Requirement(
                "pre-commit>="
                + yaml.load(self.read(_HOOKS), Loader=_LOADER)["minimum_pre_commit_version"]
            ),
            tools["pre-commit"],
        )
        for tool in ("cmake", "pre-commit"):
            self.expect(f"{_DEV} {tool}", self.single(_DEV, rf"\b{tool}==([\d.]+)"), tools[tool])
        self.expect(f"{_DEV} ninja", self.single(_DEV, r"^ARG NINJA_VERSION=(.+)"), tools["ninja"])
        for name in (_LOCAL, "scripts/setup.sh", f"{_WORKFLOWS}/release.yml"):
            self.expect(f"{name} uv", self.single(name, r"uv==([\d.]+)"), tools["uv"])
        self.expect(f"{_DEV} uv", self.single(_DEV, r"astral-sh/uv:([\d.]+)@"), tools["uv"])

    def satisfies(self, where: str, requirement: Requirement, version: str) -> None:
        if version not in requirement.specifier:
            self.errors.append(f"{where}: {requirement.name} {version} violates {requirement}")

    def python_tools(self, llvm: str) -> None:
        tools = {}
        for line in self.read(_TEST).splitlines():
            name, version = line.split("==")
            if name in tools:
                raise ValueError(f"{_TEST}: duplicate pin for {name}")
            self.expect(f"{_TEST} {name}", version, self.versions[name])
            tools[name] = version
        hooks = yaml.load(self.read(_HOOKS), Loader=_LOADER)["repos"]
        revisions = {
            item["repo"].removeprefix("https://github.com/"): item["rev"]
            for item in hooks
            if item["repo"] != "local"
        }
        expected = self.review["hooks"] | {
            "pre-commit/mirrors-clang-format": "v" + llvm,
            "astral-sh/ruff-pre-commit": "v" + self.versions["ruff"],
        }
        for repo in sorted(revisions.keys() | expected.keys()):
            self.expect(f"{_HOOKS} {repo}", revisions.get(repo), expected.get(repo))
        dependencies = {}
        for item in hooks:
            for hook in item["hooks"]:
                pins = {}
                for pin in hook.get("additional_dependencies", []):
                    name, version = pin.split("==")
                    if name != "hatchling":
                        self.expect(f"{_HOOKS} {hook['id']} {name}", version, self.versions[name])
                    pins[name] = version
                dependencies[hook["id"]] = pins
        required = {"pytest", "pytest-xdist", "pyyaml", "clang2", "ruff"} | set(
            dependencies["mdformat"]
        )
        self.expect(_TEST, sorted(tools), sorted(required))
        for script in (_PROVISION, "scripts/verify.sh"):
            self.expect(script, self.matches(script, r"-r (scripts/\S+\.txt)"), [_TEST])
        self.expect(
            "free-threaded sanitizer",
            self.matches(f"{_WORKFLOWS}/sanitizers.yml", r"-c (scripts/\S+\.txt) pytest"),
            [_TEST],
        )

    def runtimes(self) -> list[str]:
        ci = self.workflows["ci"]
        rows = ci["build"]["strategy"]["matrix"]["include"]
        versions = [row["python"] for row in rows]
        floor = self.project["project"]["requires-python"]
        minors = [
            c.split(" :: ")[-1]
            for c in self.project["project"]["classifiers"]
            if re.fullmatch(r"Programming Language :: Python :: 3\.\d+", c)
        ]
        self.expect("ci.yml supported minors", [v.rsplit(".", 1)[0] for v in versions], minors)
        self.expect("pyproject.toml Python minimum", floor, ">=" + minors[0])
        for version in versions:
            if not re.fullmatch(r"3\.\d+\.\d+", version) or version not in SpecifierSet(floor):
                raise ValueError(f"ci.yml: expected a supported CPython patch, found {version}")
        for workflow, jobs in {
            "ci": ("free-threaded",),
            "coverage": ("coverage",),
            "stress": ("smoke-dense", "smoke-distributed"),
            "sanitizers": ("pytest-asan", "pytest-tsan", "pytest-asan-ft", "gcc-build"),
        }.items():
            for name in jobs:
                job = self.workflows[workflow][name]
                self.expect(f"{workflow}.yml {name}", job["strategy"]["matrix"]["python"], versions)
                if workflow != "ci":
                    self.expect(
                        f"{workflow}.yml {name}",
                        job["env"]["KITH_PYTHON_VERSION"],
                        "${{ matrix.python }}",
                    )
        for step in ci["free-threaded"]["steps"]:
            if step.get("run", "").endswith(" free-threaded"):
                self.expect(
                    "ci.yml free-threaded",
                    step["env"]["KITH_PYTHON_VERSION"],
                    "${{ matrix.python }}",
                )
        release = self.workflows["release"]
        rows = release["smoke-python"]["strategy"]["matrix"]["include"]
        self.expect(
            "release.yml smoke-python",
            sorted((r["base"], r["python"], r["free_threaded"]) for r in rows),
            sorted(
                (v, v + suffix, mode) for v in versions for suffix, mode in (("", "0"), ("t", "1"))
            ),
        )
        self.expect(
            "release.yml build Python",
            self.single(f"{_WORKFLOWS}/release.yml", r'python-version: "([^"]+)"'),
            versions[0],
        )
        threaded = [v + "t" for v in versions]
        self.expect(
            "scripts/setup.sh",
            self.single("scripts/setup.sh", r"if uv python install ([^>]+)>").split(),
            threaded,
        )
        self.expect(
            _DEV,
            self.single(_DEV, r"uv python install --no-bin (.+)").split()[:-1],
            versions + threaded,
        )
        self.expect(_DEV, sorted(set(self.matches(_DEV, r"uv python find ([\d.]+)"))), versions)
        self.expect(_LOCAL, self.matches(_LOCAL, r"python_version=([\d.]+)"), versions)
        self.expect(
            _PROVISION,
            self.single(_PROVISION, r"KITH_PYTHON_VERSION:-([\d.]+)\}\+freethreaded"),
            versions[0],
        )
        self.expect(
            "scripts/verify.sh",
            self.single("scripts/verify.sh", r"KITH_PYTHON_VERSION:-([^}]+)").split(),
            versions,
        )
        return versions

    def native(self) -> str:
        versions = {}
        archives = self.review["archives"]
        for key, path in {
            "llvm": "scripts/install-llvm.sh",
            "libpq": "scripts/build-wheel-libpq.sh",
            "hiredis": "scripts/build-wheel-hiredis.sh",
            "liburing": _PROVISION,
        }.items():
            version = self.single(path, r"^(?:version|LIBURING_VERSION)=(.+)$")
            digest = self.single(path, r"^(?:sha256|LIBURING_SHA256)=([0-9a-f]{64})$")
            self.expect(f"{path} {key}-{version}", digest, archives.get(f"{key}-{version}"))
            versions[key] = version
        self.expect(_DEV, self.single(_DEV, r"^ARG LIBURING_VERSION=(.+)"), versions["liburing"])
        self.expect(
            _DEV,
            self.single(_DEV, r"([a-f0-9]{64})  /tmp/liburing.tar.gz"),
            archives["liburing-" + versions["liburing"]],
        )
        llvm = versions["llvm"]
        parser = self.versions["clang2"].split(".")[0]
        for path in (_DEV, _PROVISION):
            self.expect(path, self.single(path, r"/llvm-(\d+\.\d+\.\d+)"), llvm)
            self.expect(path, self.single(path, r"clang-(\d+)\b"), parser)
        self.expect(_DEV, self.single(_DEV, r"ARG BINDINGS_LLVM_VERSION=(\d+)"), parser)
        self.expect(_DEV, self.single(_DEV, r"/usr/lib/llvm-(\d+)/lib/libclang.so"), parser)
        self.expect(_PROVISION, self.single(_PROVISION, r"/usr/lib/llvm-(\d+)/bin"), parser)
        self.expect(_PROVISION, self.single(_PROVISION, r"libclang1-(\d+)"), parser)
        self.expect(_PROVISION, self.single(_PROVISION, r"llvm-toolchain-noble-(\d+)"), parser)
        for path in (_DEV, _PROVISION, "scripts/setup.sh"):
            self.expect(path, self.single(path, r"clang-format==([\d.]+)"), llvm)
        for path in (
            _DEV,
            _PROVISION,
            "scripts/setup.sh",
            "scripts/format.sh",
            "cmake/checks.cmake",
        ):
            self.expect(path, self.single(path, r"clang-format-(\d+)"), llvm.split(".")[0])
        return llvm

    def actions(self) -> None:
        seen = set()
        for workflow, jobs in self.workflows.items():
            path = f"{_WORKFLOWS}/{workflow}.yml"
            pins = self.matches(path, r"^\s*(?:- )?uses:\s*(.+)$")
            steps = [s["uses"] for job in jobs.values() for s in job["steps"] if "uses" in s]
            self.expect(path, [p.split()[0] for p in pins], steps)
            for pin in pins:
                match = re.fullmatch(r"([^@ ]+)@([0-9a-f]{40})\s+#\s+(v[\d.]+)", pin)
                if not match:
                    raise ValueError(f"{path}: expected full action SHA and version for {pin}")
                action, sha, tag = match.groups()
                key = f"{action}@{tag}"
                self.expect(f"{path} {key}", sha, self.review["actions"].get(key))
                seen.add(key)
        self.expect(f"{_REVIEW} actions", sorted(seen), sorted(self.review["actions"]))

    def images(self, versions: list[str]) -> None:
        images = self.review["images"]

        def image(tag: str) -> str:
            digest = images[tag]
            if not re.fullmatch("[a-f0-9]{64}", digest):
                raise ValueError(f"{_REVIEW}: invalid digest for {tag}")
            return f"{tag}@sha256:{digest}"

        for runner in ("24.04", "26.04"):
            path = f"ci/ubuntu-{runner}/Dockerfile"
            self.expect(path, self.single(path, r"^FROM (\S+)"), image("ubuntu:" + runner))
        self.expect(
            _DEV,
            self.single(_DEV, r"^FROM (\S+)"),
            image("mcr.microsoft.com/devcontainers/base:ubuntu26.04"),
        )
        uv = self.single(_PROVISION, r"uv==([\d.]+)")
        self.expect(
            _DEV, self.single(_DEV, r"^COPY --from=(\S+)"), image("ghcr.io/astral-sh/uv:" + uv)
        )
        gcc = "scripts/install-gcc.sh"
        version = self.single(_PROVISION, r"gcc-(\d+\.\d+\.\d+)")
        self.expect(gcc, self.single(gcc, r"^image=(\S+)"), image("gcc:" + version))
        slim = self.workflows["release"]["smoke-portable"]["strategy"]["matrix"]["image"]
        self.expect(
            "release.yml smoke-portable", slim, [image(f"python:{v}-slim-trixie") for v in versions]
        )

        primary, compat = (
            image(tag)
            for tag in sorted((key for key in images if key.startswith("postgres:")), reverse=True)
        )
        compose = yaml.load(self.read(".devcontainer/docker-compose.yml"), Loader=_LOADER)[
            "services"
        ]
        service = compose["dev"]["environment"]["KITH_PG_HOST"]
        self.expect(".devcontainer/docker-compose.yml", compose[service]["image"], primary)
        self.expect(
            "scripts/dev-postgres.sh",
            self.single("scripts/dev-postgres.sh", r'^image="(.+)"'),
            primary,
        )
        self.expect(_LOCAL, self.matches(_LOCAL, r'^\s*pg_image="(.+)"'), [primary, compat])
        self.expect(
            _LOCAL,
            self.matches(_LOCAL, r'^\s*dockerfile="(.+)"'),
            ["ci/ubuntu-26.04/Dockerfile", "ci/ubuntu-24.04/Dockerfile"],
        )
        for workflow, jobs in self.workflows.items():
            for name, job in jobs.items():
                runner = "ubuntu-24.04" if workflow == "release" else "ubuntu-26.04"
                for step in job["steps"]:
                    if (
                        step.get("uses", "").startswith("actions/setup-python@")
                        and workflow != "release"
                    ):
                        self.expect(
                            f"{workflow}.yml {name}",
                            step["with"]["python-version"],
                            "${{ matrix.python }}",
                        )
                if name == "gcc-build":
                    runner = "${{ matrix.runner }}"
                    matrix = job["strategy"]["matrix"]
                    self.expect("sanitizers.yml GCC", matrix["gcc"], ["14", "16"])
                    self.expect(
                        "sanitizers.yml GCC runners",
                        matrix["include"],
                        [
                            {"gcc": "14", "runner": "ubuntu-24.04", "postgres": compat},
                            {"gcc": "16", "runner": "ubuntu-26.04", "postgres": primary},
                        ],
                    )
                where = f"{workflow}.yml {name}"
                self.expect(where, job["runs-on"], runner)
                if (
                    name
                    in {
                        "build",
                        "free-threaded",
                        "coverage",
                        "pytest-asan",
                        "pytest-asan-ft",
                        "pytest-tsan",
                        "gcc-build",
                    }
                    and workflow != "pages"
                ):
                    postgres = job["services"]["postgres"]["image"]
                    self.expect(
                        where,
                        postgres,
                        "${{ matrix.postgres }}" if name == "gcc-build" else primary,
                    )


def check(root: Path) -> list[str]:
    """Return dependency mismatches without installing or rewriting anything."""
    try:
        pins = _Pins(root)
        pins.project_constraints()
        llvm = pins.native()
        pins.python_tools(llvm)
        versions = pins.runtimes()
        pins.actions()
        pins.images(versions)
    except (
        OSError,
        ValueError,
        KeyError,
        TypeError,
        AttributeError,
        IndexError,
        yaml.YAMLError,
    ) as exc:
        return [f"invalid dependency input: {exc}"]
    return pins.errors


def main() -> int:
    """Report dependency drift in the current checkout."""
    errors = check(Path(__file__).resolve().parents[1])
    if errors:
        for error in errors:
            print(error, file=sys.stderr)
        return 1
    print("Dependency pins match the lockfile and reviewed CI inputs.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
