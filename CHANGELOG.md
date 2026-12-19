# Changelog: `toxi-queue`

Per-crate history extracted from the monolith changelog
([toxi-rs/toxi-queue](https://github.com/toxi-rs/toxi-queue/blob/main/CHANGELOG.md)),
which remains the full documentation hub.

## 4.0.0 - 2026-12-18

### Changed

- sqlx uses the ring TLS backend with no default features, so `aws-lc-sys` and sqlx's macro machinery are not built for it.

## 3.1.1 - 2026-09-28

- **toxi-queue** (`3.1.1`): in-memory backend uses priority and delay
  heaps (O(log n)) instead of scans with memmoves (O(n)); worker
  diagnostics go through the `log` facade.
