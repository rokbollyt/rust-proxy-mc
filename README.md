# rust-proxy-mc

[![Rust](https://img.shields.io/badge/Rust-2024%20Edition-orange?logo=rust)](https://www.rust-lang.org/)
[![Tokio](https://img.shields.io/badge/Runtime-Tokio-blue)](https://tokio.rs/)
[![Protocol](https://img.shields.io/badge/Minecraft-1.21.11%20--%2026.4.1-green)](https://minecraft.net/)

Lightweight, multi-version **Minecraft Java proxy** written in **Rust** (`tokio` + `flate2` + native `pumpkin-java-multiversion`).

Built to sit in front of **Pumpkin** (`26.4.1`, protocol `779`) and replace heavy JVM proxies (`ViaProxy` / `Velocity`) and slow WASM plugin boundaries.

---

## Benchmarks (real test, ~394–401 players online)

| Metric | ViaProxy (Java / Netty) | `rust-proxy-mc` |
| --- | :---: | :---: |
| **RAM (RSS)** | ~4,096 MB | **~16–34 MB** |
| **CPU (400 online)** | ~56% | **~6–26%** |
| **Native 26.4.1 path** | Netty pipeline | Zero-copy `copy_bidirectional` |
| **Multi-version layer** | JVM translation | Native Rust crate (no WASM) |

---

## Features

- **Zero-copy passthrough** for native `26.4.1` (`779`) clients and status pings (`tokio::io::copy_bidirectional`).
- **Native multi-version translation** for older Java clients (`1.21.11` – `26.4` and earlier) via `PacketTranslator` without WebAssembly overhead.
- **No client-side double compression**: keeps the `client ↔ proxy` leg uncompressed while speaking standard zlib framing to the backend (`proxy ↔ Pumpkin`).
- **LoginFinished translation** and deferred `SetCompression` timing matching Pumpkin's handshake behavior.
- **Resilient accept loop**: survives transient socket errors cleanly when paired with `ulimit -n 65536`.

---

## Architecture

```text
Minecraft Client (1.21.11 – 26.4.1)
          │
          ▼  0.0.0.0:25565 (uncompressed)
   ┌─────────────────┐
   │  rust-proxy-mc  │  • proto == 779 or status → zero-copy passthrough
   │   (Tokio async) │  • older proto → native PacketTranslator
   └─────────────────┘
          │
          ▼  127.0.0.1:25566
   ┌─────────────────┐
   │  Pumpkin 0.3.1  │  (pure 26.4.1 core, no WASM plugin)
   └─────────────────┘
```

---

## Build & Run

`Cargo.toml` references local checkouts of `Pumpkin` and `pumpkin-java-multiversion` (e.g. under `/opt/`):

```toml
pumpkin-java-multiversion = { path = "/opt/pumpkin-java-multiversion" }
pumpkin-util              = { path = "/opt/Pumpkin/crates/pumpkin-util" }
pumpkin-data              = { path = "/opt/Pumpkin/crates/pumpkin-data" }
pumpkin-plugin-api        = { path = "/opt/Pumpkin/crates/pumpkin-plugin-api" }
```

### Compile

```bash
cargo build --release
```

*(On low-RAM VPS hosts, use `CARGO_PROFILE_RELEASE_LTO=off cargo build --release -j 1`.)*

### Run

```bash
ulimit -n 65536
./target/release/rust-proxy
```

Default addresses (configured as constants in `src/main.rs`):

- `LISTEN_ADDR`: `0.0.0.0:25565`
- `BACKEND_ADDR`: `127.0.0.1:25566`
- `CURRENT_PROTO`: `779` (`26.4.1`)

---

## Project Structure

```text
.
├── Cargo.toml
├── README.md
└── src/
    └── main.rs
```

---

## Credits

- [Pumpkin-MC/Pumpkin](https://github.com/Pumpkin-MC/Pumpkin) — Rust Minecraft server core
- [Pumpkin-MC/pumpkin-java-multiversion](https://github.com/Pumpkin-MC/pumpkin-java-multiversion) — protocol translation tables & logic
