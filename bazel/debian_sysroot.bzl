"""A C/C++ sysroot assembled from Debian packages.

Why is this here? The binary must run on the glibc of the image that ships
it (Debian bookworm, glibc 2.36). Prebuilt public sysroots either use an older
glibc or, like Chromium's, hide newer glibc symbols, which breaks C code that
uses them (librdkafka uses the C11 thread functions).
"""

_BUILD = """
filegroup(
    name = "sysroot",
    srcs = glob([
        "lib/**",
        "lib64/**",
        "usr/include/**",
        "usr/lib/**",
    ]),
    visibility = ["//visibility:public"],
)
"""

# Debian packages use absolute symlinks (for example libcrypt.so ->
# /lib/x86_64-linux-gnu/libcrypt.so.1). Bazel extracts them as absolute paths
# into this repository, which ties the sysroot to one output base. Make them
# relative.
_RELATIVIZE_LINKS = """
root="$(pwd)"
find . -type l -lname '/*' | while read -r link; do
    target="$(readlink "$link")"
    target="${target#"$root"}"
    up="$(dirname "$link" | sed -e 's#^\\./##' -e 's#[^/][^/]*#..#g')"
    ln -sfn "$up$target" "$link"
done
"""

def _debian_sysroot_impl(rctx):
    for pkg, urls in rctx.attr.packages.items():
        name, sha256 = pkg.split("@")

        # The `deb` type only unpacks the outer ar archive.
        rctx.download_and_extract(
            url = urls,
            sha256 = sha256,
            type = "deb",
            output = "_debs/" + name,
        )
        rctx.extract("_debs/{}/data.tar.xz".format(name))
    rctx.delete("_debs")
    result = rctx.execute(["sh", "-c", _RELATIVIZE_LINKS])
    if result.return_code != 0:
        fail("Could not rewrite sysroot symlinks: " + result.stderr)
    rctx.file("BUILD.bazel", _BUILD)

debian_sysroot = repository_rule(
    implementation = _debian_sysroot_impl,
    attrs = {
        "packages": attr.string_list_dict(
            mandatory = True,
            doc = "`<name>@<sha256>` of each .deb, mapped to its URLs.",
        ),
    },
)
