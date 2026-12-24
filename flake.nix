{
  description = "Rust devshell for the Shuftle server";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    rust-overlay.url = "github:oxalica/rust-overlay";
    flake-utils.url = "github:numtide/flake-utils";
  };

  outputs =
    {
      nixpkgs,
      rust-overlay,
      flake-utils,
      ...
    }:
    flake-utils.lib.eachDefaultSystem (
      system:
      let
        overlays = [ (import rust-overlay) ];
        pkgs = import nixpkgs {
          inherit system overlays;
        };
      in
      with pkgs;
      {
        devShells.default = mkShell ({
          buildInputs = [
            bacon
            cargo-deny
            cargo-edit
            cargo-mutants
            rust-analyzer
            rust-bin.stable.latest.default
          ] ++ lib.optionals stdenv.hostPlatform.isLinux [ mold ];
        } // lib.optionalAttrs stdenv.hostPlatform.isLinux {
          "CARGO_TARGET_${stdenv.hostPlatform.rust.cargoEnvVarTarget}_RUSTFLAGS" = "-C link-arg=-fuse-ld=mold";
        });
      }
    );
}
