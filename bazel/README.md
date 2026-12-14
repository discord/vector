# Bazel build

This directory has the Bazel build of the `vector` binary for
`x86_64-unknown-linux-gnu`. The build uses the same features and the same
release profile as `make build-x86_64-unknown-linux-gnu`.

## Build the binary

```sh
bazel build --config=release //:vector
```

The binary is at `bazel-bin/vector`. A cold build takes about 30 minutes on
16 cores. Most of the time goes to the `vector` library crate.

To put the output base on a different disk, add a `user.bazelrc` file in the
repository root. Git ignores this file. Example:

```
startup --output_user_root=/var/tmp/vector-bazel
```

## How the build works

- `crate_universe` builds the third-party crates from this repository's
  `Cargo.lock`. The configuration is in `MODULE.bazel`.
- `bazel/gen_build_files.py` writes the `BUILD.bazel` files of the workspace
  crates. It reads the release feature set from `cargo tree`.
- The C toolchain is LLVM 20.1.2 from `toolchains_llvm`.
- The sysroot is Debian bookworm (glibc 2.36). `bazel/debian_sysroot.bzl`
  makes it from pinned Debian packages.
- `bazel/patches` has small patches for third-party build scripts that
  expect the directory layout of cargo.

## Update after a change to Cargo.toml or Cargo.lock

1. Run `python3 bazel/gen_build_files.py` from the repository root.
2. Copy `Cargo.lock` to `bazel/Cargo.bazel.lock`.
3. Run `bazel build --config=release //:vector`.
4. Commit the changed `BUILD.bazel` files and `bazel/Cargo.bazel.lock`.

Step 3 rewrites `bazel/Cargo.bazel.lock` without the workspace crates. If
the build changes other lines in that file, the two lock files do not agree.
Find the cause before you commit.

If a crate version changes, examine the `crate.annotation` calls in
`MODULE.bazel`. Some of them refer to a crate repository by its version, for
example `@crates__lua-src-550.0.0`.

## Publish a release

The workflow `.github/workflows/bazel_release.yml` builds the binary. You
start it by hand. Do not push a tag: the workflow creates the tag.

To build the binary without a release:

```sh
gh workflow run bazel_release.yml --ref <branch>
```

The binary is a workflow artifact for 7 days.

To publish a release, give a new tag of the form
`bazel-v<vector version>-<n>`:

```sh
gh workflow run bazel_release.yml --ref <branch> -f tag=bazel-v0.61.0-1
```

After the build, the workflow creates the tag on the built commit. It
attaches the binary to a GitHub release and stores a provenance attestation.
If the build fails, the workflow creates no tag.

Do not use a tag that starts with `v0.` or `v1.`. Those tags start
`release.yml`.

The release has two files: `vector-<tag>-x86_64-unknown-linux-gnu.tar.gz`
and its `.sha256` file. The archive has one file, `vector`.

## Known differences from the cargo build

- `crate_universe` resolves third-party features for the full workspace with
  default features. Some third-party crates get more features than in the
  release build. The binary has the same component list.
- Build scripts cannot use `pkg-config`. All C libraries come from the
  vendored sources. For example, zlib is linked statically.
- `make` and `perl` come from the host.
