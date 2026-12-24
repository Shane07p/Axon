# Axon

Parallel, resumable file transfer over TCP, in C++20.

A nerve is a bundle of axons carrying signals side by side. Axon bundles
several TCP connections into one download, and if one is cut the others keep
going and the transfer resumes from the exact byte.

> Status: work in progress. `axon serve`, `axon list` and `axon fetch` work;
> a download can use several connections, also for a single large file, and
> survives dropped ones, server restarts, client restarts and files changed
> during a transfer. The server limits what any client can make it hold. Next:
> randomized tests with malformed input.

## Run

A dataset is a folder of topics; each topic is a sub-folder of files:

```
datasets/
├── animals/   cat.jpg  dog.jpg
└── plants/    fern.txt
```

```sh
axon serve --root ./datasets --port 9000
```

Ctrl+C stops the server cleanly (a second Ctrl+C forces it). Symlinks,
nested folders and unreadable files are skipped with a warning.

The server holds at most 256 connections (`--max-connections N`). Further clients
are told `BUSY`, and `axon fetch` tries again with backoff. A client must send its
first request within 10 seconds, and is dropped after a minute without activity.

```sh
axon list localhost:9000
# TOPIC     FILES       SIZE
# animals       2     <size>
# plants        1     <size>

axon fetch localhost:9000 animals --output ./downloads
# fetched animals: <files>, <size> in <seconds> (<MB/s>) into downloads/animals
```

Each file is downloaded to a hidden temporary file, checked against the CRC-32
the server announced, and only then renamed to its real name, so a file you
see is always complete. Other files in the folder are left alone.

`--connections N` shares the download over N connections, which take work from
a common queue a batch at a time: small files whole, larger ones in chunks of
8 MiB. On loopback (8 cores) one connection against eight: 323 and 1389 MB/s
for 400 files of 100 KB, 345 and 873 MB/s for a single file of 1 GB.

If a connection drops, its unfinished chunks go back to the queue (another
connection may take them over at once), and it reconnects with backoff and
rejoins the session; every chunk continues from the exact byte it has. To see
it, make the server cut connections on purpose:

```sh
axon serve --root ./datasets --fail-prob 0.7 --seed 1   # cut 70% of connections
axon fetch localhost:9000 animals --output ./downloads --connections 4
# axon: connection closed after <n> of <m> bytes; reconnecting in <t> ms
# ...
# fetched animals: ... into downloads/animals, <k> reconnect(s)
```

Rerun the same `axon fetch` command after an interruption to resume. While
downloading, Axon saves progress about once a second in
`downloads/animals/.axon-state`; a crash may require downloading the bytes
since the last checkpoint again. If a fetch gives up, it saves the exact
progress before reporting the error. Files whose name, size or SHA-256 changed
on the server start over. The checkpoint is removed when the download succeeds.
The file names `.axon-state` and `.axon-state.tmp` are reserved for this metadata.
Protocol version 2 uses SHA-256 to identify files across sessions and checkpoints;
CRC-32 still verifies transferred bytes. Upgrade the client and server together.
Checkpoints of older versions are ignored, so the first fetch after upgrading
starts fresh.

Files may change while the server runs. It compares each file's size and
modification time with its last scan when a download starts and after every read,
so bytes of an edited file are not sent under the old hash. The client then gets
`FILE_CHANGED` and starts a new session: the server rescans the topic, reading only
the files that changed, and the client fetches only those again. It gives up after
its retry limit if files keep changing.

For a client restart, interrupt a large fetch with Ctrl+C after a few seconds,
then rerun it with the same topic and output folder:

```sh
axon fetch localhost:9000 animals --output ./downloads
# Ctrl+C partway through, then:
axon fetch localhost:9000 animals --output ./downloads
# fetched animals: ... into downloads/animals, <size> kept from before
```

For a server restart, leave the fetch running in its terminal. In the server's
terminal, press Ctrl+C and promptly start it again on the same port:

```sh
axon serve --root ./datasets --port 9000
```

The client reconnects automatically and keeps every received byte of unchanged
files. Its final summary reports `<size> kept from before`. Restart promptly:
the default retry budget allows roughly five seconds without progress.

## Build

Requires Linux (or WSL), CMake 3.25+ and a C++20 compiler.

On WSL with the source under `/mnt/c`, put the build directory on the Linux
filesystem (e.g. `-B ~/axon-build/debug`): it is much faster, and Windows
Defender scanning `/mnt/c` can make the GoogleTest download step fail.

```sh
cmake -S . -B build
cmake --build build --parallel
ctest --test-dir build --output-on-failure
./build/axon --version
```

`ctest` runs the GoogleTest unit tests and an end-to-end test
(`tests/integration/serve_fetch.sh`) that starts the real `axon serve`, runs
`axon list` and `axon fetch` against it, compares the files with `diff -r`,
checks the exit codes of error cases and stops the server with Ctrl+C.
It also kills a client with SIGKILL and reruns it, and restarts a server during
a fetch; both must preserve progress and produce identical files.

Sanitizer build (AddressSanitizer + UndefinedBehaviorSanitizer):

```sh
cmake -S . -B build-asan -DCMAKE_BUILD_TYPE=Debug -DAXON_SANITIZE=address,undefined
cmake --build build-asan --parallel
ctest --test-dir build-asan --output-on-failure
```

## Layout

```
apps/axon/       CLI entry point
include/axon/    public headers of the core library
src/net/         sockets
src/protocol/    message encoding and framing
src/storage/     files and the dataset scanner
src/transfer/    server (one poll() loop per session) and client
tests/unit/      GoogleTest unit tests
```
