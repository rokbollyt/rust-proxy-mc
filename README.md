# rust-proxy-mc

[![Rust](https://img.shields.io/badge/Rust-2024%20Edition-orange?logo=rust)](https://www.rust-lang.org/)
[![Tokio](https://img.shields.io/badge/Runtime-Tokio-blue)](https://tokio.rs/)
[![Protocol](https://img.shields.io/badge/Minecraft-1.21.11%20--%2026.4.1-green)](https://minecraft.net/)

Лёгкий мультиверсионный **Minecraft Java прокси** на **Rust** (`tokio` + `flate2` + нативный `pumpkin-java-multiversion`).

Создан как замена тяжёлым JVM-прокси (`ViaProxy` / `Velocity`) и медленной WASM-прослойке перед ядром **Pumpkin** (`26.4.1`, протокол `779`).

---

## Замеры производительности (~394–401 онлайн)

| Метрика | ViaProxy (Java / Netty) | `rust-proxy-mc` |
| --- | :---: | :---: |
| **ОЗУ (RSS)** | ~4,096 MB | **~16–34 MB** |
| **CPU (400 онлайн)** | ~56% | **~6–26%** |
| **Нативный 26.4.1** | Netty pipeline | Zero-copy `copy_bidirectional` |
| **Мультиверсия** | JVM-трансляция | Нативный Rust-крейт (без WASM) |

---

## Возможности

- **Zero-copy passthrough** для нативных клиентов `26.4.1` (`779`) и status-пингов (`tokio::io::copy_bidirectional`).
- **Нативная мультиверсия** для клиентов `1.21.11` – `26.4` (и старее) через `PacketTranslator` без оверхеда WebAssembly.
- **Без двойного сжатия**: плечо `клиент ↔ прокси` без сжатия, бэкенд `прокси ↔ Pumpkin` работает по стандартному zlib-фреймингу.
- **Корректный трекинг метаданных сущностей** (`entity_data::join_viewer` / `for_viewer` / `forget_viewer`) — отображаются лежащие предметы, эффекты и абсорбция на всех версиях.
- **Устойчивый цикл `accept()`**: не падает при сетевых ошибках, держит тысячи соединений при `ulimit -n 65536`.

---

## Архитектура

```text
Minecraft Клиент (1.21.11 – 26.4.1)
          │
          ▼  0.0.0.0:25565 (без сжатия)
   ┌─────────────────┐
   │  rust-proxy-mc  │  • proto == 779 или status → zero-copy passthrough
   │   (Tokio async) │  • старые версии → нативный PacketTranslator
   └─────────────────┘
          │
          ▼  127.0.0.1:25566
   ┌─────────────────┐
   │  Pumpkin 0.3.1  │  (чистое ядро 26.4.1, без WASM-плагина)
   └─────────────────┘
```

---

## Сборка и запуск

В `Cargo.toml` указаны локальные пути к `Pumpkin` и `pumpkin-java-multiversion` (например, в `/opt/`):

```toml
pumpkin-java-multiversion = { path = "/opt/pumpkin-java-multiversion" }
pumpkin-util              = { path = "/opt/Pumpkin/crates/pumpkin-util" }
pumpkin-data              = { path = "/opt/Pumpkin/crates/pumpkin-data" }
pumpkin-plugin-api        = { path = "/opt/Pumpkin/crates/pumpkin-plugin-api" }
```

### Компиляция

```bash
cargo build --release
```

*(На слабых VPS с малым объёмом ОЗУ: `CARGO_PROFILE_RELEASE_LTO=off cargo build --release -j 1`.)*

### Запуск

```bash
ulimit -n 65536
./target/release/rust-proxy
```

Адреса по умолчанию (`src/main.rs`):

- `LISTEN_ADDR`: `0.0.0.0:25565`
- `BACKEND_ADDR`: `127.0.0.1:25566`
- `CURRENT_PROTO`: `779` (`26.4.1`)

---

## Структура проекта

```text
.
├── Cargo.toml
├── README.md
└── src/
    └── main.rs
```

---

## Благодарности

- [Pumpkin-MC/Pumpkin](https://github.com/Pumpkin-MC/Pumpkin) — Minecraft-сервер на Rust
- [Pumpkin-MC/pumpkin-java-multiversion](https://github.com/Pumpkin-MC/pumpkin-java-multiversion) — таблицы и логика трансляции протокола
