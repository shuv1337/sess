# Native MiniLM on Darwin ARM64 and Linux x86-64/ARM64

The pinned Rust baseline uses FastEmbed 4.9.1, ONNX Runtime C API v20
(`ort-sys` 2.0.0-rc.9), and Qdrant's AllMiniLM-L6-v2 model. The native
engine calls ONNX Runtime 1.20.1 directly through libffi from Blood. The
production path contains no Rust/C bridge, Python process, subprocess tokenizer,
network downloader, or cloud inference dependency. Python is used only for
offline source generation of Unicode property tables and independent tests.
The engine accepts independently checked platform profiles below and refuses all others.

## Files and provenance

- [Qdrant model repository at the selected exact revision](https://huggingface.co/Qdrant/all-MiniLM-L6-v2-onnx/tree/d13954661f83248295ba75c1ed411eef3b7b936e)
  `d13954661f83248295ba75c1ed411eef3b7b936e`.
- `model.onnx`, 90,387,630 bytes, SHA256
  `bbd7b466f6d58e646fdc2bd5fd67b2f5e93c0b687011bd4548c420f7bd46f0c5`
  matches the Qdrant/Hugging Face published LFS object digest.
- `vocab.txt`, SHA256
  `07eced375cec144d27c900241f3e339478dec958f92fddbc551f295c992038a3`;
  `tokenizer.json` independently used as reference, SHA256
  `851ca67100d372ca3ae031a6abd168f53489eebfd7d89523f35c5c9b4d372c3c`.
- [Official Microsoft v1.20.1 archive](https://github.com/microsoft/onnxruntime/releases/download/v1.20.1/onnxruntime-osx-arm64-1.20.1.tgz),
  size 7,878,242 bytes, locally observed download SHA256
  `b678fc3c2354c771fea4fba420edeccfba205140088334df801e7fc40e83a57a`.
  The Microsoft GitHub release asset API published the size but no SHA256;
  this is a locally measured pin, not a claimed publisher-signed checksum.
  The extracted exact dylib SHA256 is
  `530cdb5a0de774677d369a83ec8912b0242e9769acd12d34b61412ee6ae368ae`.
- The tested existing Homebrew arm64 libffi dylib SHA256 is
  `b307a19867089b54dc8e06cb7bc60210d7979c33526144f98ed33db9d955acd2`.
  Build with its `lib` directory in `LIBRARY_PATH`. Loader checks verify
  those exact paths/bytes and runtime reports v1.20.1/API 20. Keep both
  selected dylibs in an operator-controlled directory; path replacement by
  an actor trusted to modify that directory is outside this local profile.

Native linkage: system SQLite, Homebrew PCRE2 and libffi, and libSystem.
ONNX Runtime dynamically loads only the exact pinned dylib; its inspected
Mach-O dependencies are system CoreML, Foundation, CoreFoundation, libiconv,
libc++, libobjc, and libSystem. Existing Homebrew libraries warn that they
were built for macOS 27, so the current binary is a host-proven build, not a
macOS 15-compatible distribution.

The SDK offsetof probe confirmed versions, return/argument types, slots, and
Darwin ARM64 libffi ABI 1 with 40-byte/8-aligned cif. Implemented tensor
inputs are int64 [1,n] IDs, masks, types; runtime validates float output
[1,n,384] before access. Masked mean pooling and L2 normalization run in Blood.

## Opt-in standalone and normal app

```sh
blood build sess.minilm_cli.main --release -o /scratch/sess-minilm
/scratch/sess-minilm VOCAB MODEL RUNTIME_DYLIB LIBFFI_DYLIB 'public test'
```

With a private native corpus indexed explicitly, point the ordinary CLI at
a bounded `sess.native-minilm.v1` JSON config with absolute `vocab`, `model`,
`runtime` and `ffi` keys. Then run:

```sh
sess-blood --data-dir /scratch/native embed --host fixture-host \\
  --native-model-config /scratch/model-config.json --limit 128
sess-blood --data-dir /scratch/native search 'public test' --host fixture-host \\
  --native-model-config /scratch/model-config.json --json
```

Cache rows are scoped by conversation, immutable model ID and exact source
fingerprint. Source changes invalidate reads and trigger recomputation on the
next explicit `embed`; obsolete values never boost searches. Indexing without
`embed` never loads a model or computes embeddings. Query inference and cosine
RRF happen locally. Semantic input is scope-filtered and cannot add a
nonmatching lexical document. Max bounds: 512 indexing embeddings per run,
8,192 cached scoped vectors and 1,000 lexical results per semantic query;
larger sets fail or require additional explicit batches. Latest tests scope the
cache and do not use or alter any production transcript or index.

## Independent evidence

- Eleven tokenizer cases match exact HF tokenizer IDs: English, punctuation,
  accents, combining marks, Chinese/Japanese/Hangul, special tokens, controls,
  unknown tokens, 1000-byte UTF8 clipping, and 256-token truncation. Independent
  tokenizers 0.22.1 + ONNX Runtime 1.24.3 produces a maximum absolute vector
  delta of `3.5899803780409245e-07` on these fixtures.
- Original Rust Sess commit
  `a4304be929983bc2f9ca9dc41391978c1acbb0cf`, FastEmbed enabled, generated its
  own vector in an isolated cache on the same exact official model and ORT
  artifact. For the invented `[user] Hello world! Café and a duck` fixture,
  native max absolute delta `2.405182281117746e-08`; cosine
  `0.9999999999999979`. This does not assert blanket Unicode equivalence:
  native Unicode property generation is v16.0; verified fixture parity only.


## Performance profiles

The original working native port used an owned model copy with ONNX
`CreateSessionFromArray`. The optimized profile verifies the same measured
checksum through Darwin's established CommonCrypto SHA-256 and an already open
read-only descriptor, unmaps it, and invokes ONNX file-based `CreateSession`
through that exact FD. It checks the FD's size/mtime/ctime before and after
verification and loading. Settings: graph optimization ALL (same as Rust
FastEmbed), two intra-op threads, CPU arena and memory pattern off. Stocks and
subprocess tests remain out of the runtime. Runtime profile experiments on the
same generated workload:

| Profile | Native semantic search median | Median max RSS |
|---|---:|---:|
| Original array session/copy | 108.27 ms | 349.05 MiB |
| Mapped model, array session | 102.77 ms | 316.16 MiB |
| Verified FD, file session | 104.16 ms | 234.39 MiB |
| FD + platform hash, 2 threads | 92.94 ms | 224.45 MiB |
| FD + platform hash, 10 threads | 95.29 ms | 225.02 MiB |
| **FD + platform hash, 2 threads, no arena/pattern** | **91.57 ms** | **181.36 MiB** |

Each line's process-cold query results are synthetic workload observations,
not a production guarantee. The final paired stock Rust/FastEmbed reference
was 63.01 ms / 242.91 MiB; native still trades higher latency for lower RSS.
Index+embedding stage medians were 246.41 ms (Rust single invocation) vs
132.70 ms (native two invocations), on 20 invented Codex transcripts and an
already provisioned identical model. The final native 11-fixture and actual
Rust-vector comparisons retain the same numerical tolerances.

## Linux x86-64 host-proven profile

Verified using isolated Debian 13 x86-64, Blood release 0.0.19
(`#5e13f0cd`, store `#c0ae8ad1`), Debian Clang/lld 19.1.7, and the same
pinned vocabulary/model assets above. Nothing was installed system-wide.
The compiler archive verified against the upstream release SHA-256
`1ed9c1a22f26a5de04901a0cd2ac4e5dc86fc74dc1151231d30cc01f88a1b9c8`.
An independent probe built against official ONNX v1.20.1 and matching
Debian libffi 3.4.8-2 headers confirmed ORT API 20 and matching required
vtable slots, SysV x86-64 libffi ABI 2, and 32-byte/8-aligned `ffi_cif`.

Linux runtime model admission intentionally adds these exact host profile pins:

| Artifact | SHA-256 |
|---|---|
| Microsoft ONNX Runtime v1.20.1 Linux x64 archive (6,191,581 bytes) | `67db4dc1561f1e3fd42e619575c82c601ef89849afc7ea85a003abbac1a1a105` |
| Extracted `libonnxruntime.so.1.20.1` (16,559,416 bytes) | `a5faaf78a37590d3fe640f887620e74f6022d34550172b91ad2131bf0ad77d64` |
| Debian `/usr/lib/x86_64-linux-gnu/libffi.so.8.1.4` | `922024ec5a23f7de1095b1cff2f6cbfb377b5d58cd51fd0ec2e8fe35427653e2` |
| Debian `/usr/lib/x86_64-linux-gnu/libcrypto.so.3` | `95b6c56e628dbd98abd9b4a3c1b1e9784352d9209a05d29eb31e11aeb20178ab` |

The upstream ONNX GitHub release gives the size but no publisher checksum;
these runtime archive/library digests are observed pins of the official
asset. Other distro builds and patch levels still fail closed for
optional embeddings, not ordinary lexical recall. Trust libraries also
require exact absolute canonical paths in operator-controlled directories;
Unix dynamic loader control (e.g. `LD_PRELOAD`) must remain administrative.
ELF inference opens checked ORT and model descriptors under `/proc/self/fd`.
Standard OpenSSL 3 `SHA256` verifies the mapped immutable cached model;
no separately shipped cryptographic implementation is introduced.

ELF dependency closure on the verified host: Sess links libffi, SQLite,
PCRE2, libc, libm and the dynamic linker. The standalone MiniLM executable
links libffi and libc; the optional ONNX DSO adds `libstdc++`, `libgcc_s`,
`libm` and glibc's compatibility `libdl`, `librt`, `libpthread` names.
Distro libcrypto pulls system zlib and libzstd. All actual inference runs
used CPU in the native executable, with no Rust, Python or C runtime shim.
The independent C ABI/reference fixtures are only verification tools.

Independent Linux runtime result: five invented multilingual phrases each
matched the separately compiled ORT C API + mean/L2 reference, with max
absolute vector delta `5.55e-17` when fed the same verified tokenizer IDs.
The bad libffi symlink was denied. Full native `sess` indexed 12 generated
Codex conversations (48 messages), computed all 12 local embeddings, and
the synthesized lexical/hybrid query returned the same two scoped hits.
These are controlled fixtures, not production workload or platform-wide claims.

## Linux ARM64 emulated profile

A genuine AArch64 ELF linked with Blood 0.0.19, Clang/lld 19.1.7,
and a signed Debian GCC 14.2/glibc cross sysroot. It was executed on
QEMU Linux user-mode 10.0.13 on the x86-64 cloud scratch machine, **not
on native ARM hardware**. The official ONNX 1.20.1 ARM64 headers and
signed Debian arm64 libffi-dev independently attested ORT API20/vtable
slots and AArch64 Linux libffi ABI 1, 32-byte/8-aligned `ffi_cif`.
The selected Debian ARM64 profile requires these exact bytes:

| Asset | SHA-256 |
|---|---|
| Official Microsoft Linux AArch64 ONNX Runtime archive (5,366,376 bytes), measured locally | `ae4fedbdc8c18d688c01306b4b50c63de3445cdf2dbd720e01a2fa3810b8106a` |
| Extracted ARM64 ORT runtime (13,648,152 bytes) | `f8407a59e7e4c4dddf3b6e01198a24444aa66ac4ad93b4b4284b6e98d1f938b1` |
| Debian ARM64 libffi8 3.4.8-2, `/usr/lib/aarch64-linux-gnu/libffi.so.8.1.4` | `f0527ef7efeaf85fc2f5855d68fddb63bf7b3b90f1228c6b49fb6020b0dca490` |
| Debian ARM64 libssl3t64 3.5.9-1~deb13u1, `/usr/lib/aarch64-linux-gnu/libcrypto.so.3` | `5626fa63f2ab0d5452dbe2e65636e9e80b61917c2cef667af556c10961c8445e` |

The dynamic dependency families are unchanged from x86-64, but all are
AArch64 and the ELF uses `/lib/ld-linux-aarch64.so.1`. Use an independent
test-only reference to measure correctness, not QEMU timings to compare
performance with native hardware. This proof does not provision an ARM
production host or certify other distros' native libraries.

## Arch Linux ARM64 hardware profile

Verified on actual Arch Linux ARM hardware, outside QEMU and without the
Debian fixture namespace. The exact test base was 654ec3fa7a33, Blood
0.0.19 (#834b4810), native Clang 23.1.7 and kernel 7.3.0-21-1-ARCH.
Independent C probes on this machine found libffi default ABI 1,
32-byte/8-aligned cif, ONNX API 20 with the expected slot offsets, and
OpenSSL 3.5.10's SHA256 export.

The Arch profile is chosen only when the Linux ARM64 target and incoming
canonical libffi path are exactly /usr/lib/libffi.so.8.5.3. Both Arch
library fingerprints remain mandatory; paths, aliases, package upgrades
and other builds fail closed until a separately verified profile exists.
The pinned official ORT/model/tokenizer bytes are unchanged.

| Installed role | Known exact artifact SHA-256 |
|---|---|
| libffi 3.8.3-1, /usr/lib/libffi.so.8.5.3 | 2964c9c910ecca7087090b00ebb28f8888242759ed3c5b369b0425164fc9d135 |
| openssl-3 3.5.10-1, /usr/lib/libcrypto.so.3 | d938fe3dd0c7096a7c85a69438934abe34fdc5b066f2e34c988acbd717af574c |

Three standalone native vectors matched an independent ONNX C API
reference at max absolute delta 5.55e-17, with symlink and mismatched
Debian/Arch combinations refused. On six invented transcripts (24 turns),
the ordinary native CLI indexed all six, computed six embeddings, and
lexical and hybrid returned the same scoped result. Approximately 86 ms
process-cold median over three standalone invented samples is an isolated,
single-core test, not a general performance claim. The actual test used
ordinary Arch libraries and no compatibility wrapper or system installs.
