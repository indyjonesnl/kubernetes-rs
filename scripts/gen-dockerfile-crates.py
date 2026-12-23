#!/usr/bin/env python3
"""Write the per-crate blocks of the image Dockerfiles from the Cargo workspace.

The Dockerfiles build in two passes for layer caching (manifests + dummy sources,
then real sources), so they name every workspace member. Each block sits between
"# BEGIN generated: <name>" and "# END generated: <name>"; everything outside is
hand-written.

    python3 scripts/gen-dockerfile-crates.py          # rewrite the blocks
    python3 scripts/gen-dockerfile-crates.py --check  # fail if they are stale
"""
import pathlib
import re
import sys
import tomllib

ROOT = pathlib.Path(__file__).resolve().parent.parent

# file -> (build-context prefix, manifest destination prefix, stub directory)
DOCKERFILES = {
    "services.Dockerfile": ("", "", None),
    "all-in-one.Dockerfile": ("kubernetes-rs/", "./kubernetes-rs/", "/build/kubernetes-rs"),
}


def load(path):
    with open(path, "rb") as f:
        return tomllib.load(f)


def crates():
    for member in load(ROOT / "Cargo.toml")["workspace"]["members"]:
        directory = ROOT / member
        manifest = load(directory / "Cargo.toml")
        package = manifest["package"]
        libs, mains, benches = [], [], []
        if "lib" in manifest or (
            package.get("autolib", True) and (directory / "src/lib.rs").is_file()
        ):
            libs.append(manifest.get("lib", {}).get("path", "src/lib.rs"))
        for target in manifest.get("bin", []):
            default = "src/main.rs" if target["name"] == package["name"] else f"src/bin/{target['name']}.rs"
            mains.append(target.get("path", default))
        if package.get("autobins", True) and (directory / "src/main.rs").is_file():
            mains.append("src/main.rs")
        # Auto-discovered binaries (src/bin/x.rs and src/bin/x/main.rs).
        if package.get("autobins", True):
            found = [*directory.glob("src/bin/*.rs"), *directory.glob("src/bin/*/main.rs")]
            mains += [p.relative_to(directory).as_posix() for p in found]
        for target in manifest.get("bench", []):
            benches.append(target.get("path", f"benches/{target['name']}.rs"))
        yield member, directory, libs, sorted(set(mains)), benches


def manifests(context, dest):
    lines = []
    for member, directory, *_ in crates():
        lines.append(f"COPY {context}{member}/Cargo.toml {dest}{member}/Cargo.toml")
        # A build script and the protos it compiles are needed by the first pass.
        if (directory / "build.rs").is_file():
            lines.append(f"COPY {context}{member}/build.rs {dest}{member}/build.rs")
            if (directory / "proto").is_dir():
                lines.append(f"COPY {context}{member}/proto {dest}{member}/proto")
    return lines


def stubs(workdir):
    libs, mains = [], []
    for member, _, lib, main, benches in crates():
        libs += [f"{member}/{p}" for p in lib]
        mains += [f"{member}/{p}" for p in main + benches]

    def loop(files, body):
        return (
            ["    for f in \\"]
            + [f"        {f} \\" for f in files]
            + [f'    ; do mkdir -p "$(dirname "$f")" && {body}; done']
        )

    lines = ["RUN set -eux; \\"]
    if workdir:
        lines.append(f"    cd {workdir}; \\")
    first = loop(libs, ': > "$f"')
    first[-1] += "; \\"
    return lines + first + loop(mains, 'echo "fn main(){}" > "$f"')


def cleanup():
    # A crate left out keeps its dummy artefact, and pass 2 links the empty stub.
    return [
        f"        -p {load(directory / 'Cargo.toml')['package']['name']} \\"
        for _, directory, *_ in crates()
    ]


def sources(context):
    lines = []
    for sub in ("src", "tests"):
        for member, directory, *_ in crates():
            if (directory / sub).is_dir():
                lines.append(f"COPY {context}{member}/{sub} ./{member}/{sub}")
    return lines


def render(text, name, lines):
    pattern = re.compile(
        rf"(# BEGIN generated: {name}[^\n]*\n).*?(# END generated: {name}\n)", re.DOTALL
    )
    body = "".join(line + "\n" for line in lines)
    text, count = pattern.subn(lambda m: m.group(1) + body + m.group(2), text)
    if count != 1:
        sys.exit(f"expected one '{name}' block, found {count}")
    return text


def main():
    check = "--check" in sys.argv[1:]
    stale = []
    for file, (context, dest, workdir) in DOCKERFILES.items():
        path = ROOT / file
        old = path.read_text()
        new = render(old, "crate manifests", manifests(context, dest))
        new = render(new, "crate stubs", stubs(workdir))
        new = render(new, "crate sources", sources(context))
        new = render(new, "crate cleanup", cleanup())
        if new != old:
            stale.append(file)
            if not check:
                path.write_text(new)
    if check and stale:
        sys.exit(
            f"stale crate lists in {', '.join(stale)}: "
            "run python3 scripts/gen-dockerfile-crates.py and commit the result"
        )
    print(("checked" if check else "wrote"), ", ".join(DOCKERFILES))


if __name__ == "__main__":
    main()
