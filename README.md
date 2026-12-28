<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/zoubun-logo-dark.svg" />
  <img src="docs/assets/zoubun-logo-light.svg" alt="zōbun" width="240" />
</picture>

<sub><em><b>zōbun</b> (増分, ZOH-boon): Japanese for "increment". The Z is for Z-sets.</em></sub>

[![CI](https://img.shields.io/github/actions/workflow/status/LNSD/zoubun/ci.yml?branch=main&label=CI)](https://github.com/LNSD/zoubun/actions/workflows/ci.yml)

</div>

Delta stream processing for [Apache DataFusion](https://datafusion.apache.org/): incremental aggregation and
joins over blockchain data, with chain reorganizations handled inside the query engine.

This repository is a bootstrap. It holds the workspace, the tooling and the rules, and no engine code yet.

## Development

The Rust toolchain and every project tool come from the Nix flake in `flake.nix`, locally and in CI. Install Git
and [Nix](https://nixos.org/download) with [flakes enabled](https://wiki.nixos.org/wiki/Flakes#Setup), then enter
a shell. [just](https://just.systems/) runs every task in it; `just` alone lists them.

| Shell | For |
|---|---|
| `nix develop` | Formatting, checks, unit and integration tests, documents, commits |
| `nix develop .#e2e` | `just test` and `just test-e2e`: adds Anvil, for the end-to-end tests |
| `nix develop .#quint` | Specifications in `crates/<crate>/specs/`: adds [Quint](https://quint-lang.org/) |

- **One command:** `nix develop -c just check` runs a recipe without entering the shell.
- **direnv (optional):** run `direnv allow` once, and [direnv](https://direnv.net/) loads the default shell from
  `.envrc` whenever you enter the directory.
- **Git hooks:** run `just install-git-hooks` in the shell. The hooks use its tools, so commit and push from the
  shell too.
- **Platforms:** Linux on x86_64 and aarch64, and macOS on Apple silicon. Intel macOS is not supported, because
  nixpkgs dropped it. CI runs on x86_64 Linux only.

To update a pinned tool:

| Pin | How to move it |
|---|---|
| Rust compiler | Edit `channel` in `rust-toolchain.toml`. If Nix answers `Stable X is not available`, run `nix flake update rust-overlay` |
| Nightly rustfmt | Edit the `rustfmtNightly` date in `flake.nix`, run `just fmt` in a new shell, and commit both together |
| Quint | Edit the versions and hashes in `nix/quint.nix` |
| Lorecraft | Edit `LORECRAFT_VERSION` in the `justfile` |
| Everything else | `nix flake update`, which Renovate also runs twice a month. Read the comment on `nixpkgs` in `flake.nix` first |

- [AGENTS.md](AGENTS.md) describes the development workflow.
- [docs/](docs/) holds the code rules and the format specifications [Lorecraft](https://github.com/LNSD/lorecraft)
  checks the documents against.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
