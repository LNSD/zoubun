{
  description = "Zoubun's development toolchain";

  inputs = {
    # Locked at an older revision on purpose: newer ones fail to build gitlint, which every shell has. Do not
    # refresh it until https://github.com/NixOS/nixpkgs/issues/608011 is fixed.
    nixpkgs.url = "github:NixOS/nixpkgs/nixpkgs-unstable";
    # The Rust releases, with their hashes. A release newer than the locked revision fails with
    # `Stable X is not available` until `nix flake update rust-overlay`.
    rust-overlay = {
      url = "github:oxalica/rust-overlay";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs =
    { nixpkgs, rust-overlay, ... }:
    let
      # No x86_64-darwin: nixpkgs dropped it in 26.11.
      systems = [
        "x86_64-linux"
        "aarch64-linux"
        "aarch64-darwin"
      ];
      forAllSystems = f: nixpkgs.lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});

      # The nightly that formats the code, because `rustfmt.toml` sets unstable options. It provides rustfmt
      # alone: the compiler is the one `rust-toolchain.toml` names. A new date can format differently, so
      # change it together with the reformatted code.
      rustfmtNightly = "2026-12-01";
    in
    {
      devShells = forAllSystems (
        pkgs:
        let
          rust-bin = rust-overlay.lib.mkRustBin { } pkgs;

          # A shell with the tools every task needs, and `extraPackages`.
          mkShell =
            extraPackages:
            pkgs.mkShell {
              packages = [
                (rust-bin.fromRustupToolchainFile ./rust-toolchain.toml)
                pkgs.just
                pkgs.cargo-nextest
                pkgs.cargo-machete
                pkgs.uv
                pkgs.gitlint
                pkgs.pre-commit
              ]
              ++ extraPackages;

              # `cargo fmt` runs the rustfmt this names. The nightly stays off PATH.
              RUSTFMT = "${rust-bin.nightly.${rustfmtNightly}.rustfmt}/bin/rustfmt";
            };
        in
        {
          default = mkShell [ ];
          # Anvil, for the end-to-end tests.
          e2e = mkShell [ pkgs.foundry ];
          # Quint with its own Java, for the specifications in `crates/<crate>/specs/`.
          quint = mkShell [ (pkgs.callPackage ./nix/quint.nix { }) ];
        }
      );
    };
}
