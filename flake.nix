{
  description = "The Shuftle server, its container image and its devshell";

  inputs = {
    # The build reads the protocol submodule.
    self.submodules = true;
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    rust-overlay.url = "github:oxalica/rust-overlay";
    flake-utils.url = "github:numtide/flake-utils";
    crane.url = "github:ipetkov/crane";
  };

  outputs =
    {
      nixpkgs,
      rust-overlay,
      flake-utils,
      crane,
      self,
      ...
    }:
    flake-utils.lib.eachDefaultSystem (
      system:
      let
        overlays = [ (import rust-overlay) ];
        pkgs = import nixpkgs {
          inherit system overlays;
        };
        craneLib = (crane.mkLib pkgs).overrideToolchain (p: p.rust-bin.stable.latest.minimal);
        args = {
          pname = "shuftle-server";
          version = (fromTOML (builtins.readFile ./Cargo.toml)).workspace.package.version;
          src = pkgs.lib.fileset.toSource {
            root = ./.;
            fileset = pkgs.lib.fileset.unions [
              (craneLib.fileset.commonCargoSources ./.)
              ./shuftle-protocol/proto
              ./shuftle-protocol/version.txt
            ];
          };
          strictDeps = true;
          # CI runs the tests, which need the test services.
          doCheck = false;
          cargoExtraArgs = "--locked --bin shuftle-server";
          # aws-lc-sys builds C code with these, through its own build script.
          nativeBuildInputs = [
            pkgs.cmake
            pkgs.perl
          ];
          dontUseCmakeConfigure = true;
        };
        server = craneLib.buildPackage (args // { cargoArtifacts = craneLib.buildDepsOnly args; });
        image = pkgs.dockerTools.buildLayeredImage {
          name = "shuftle-server";
          # The commit time comes first, so the newest tag sorts last.
          tag = "main-${self.lastModifiedDate}-${self.shortRev or self.dirtyShortRev}";
          # Root certificates, to reach the login server over HTTPS.
          contents = [ pkgs.cacert ];
          config = {
            Entrypoint = [ "${server}/bin/shuftle-server" ];
            User = "65532:65532";
            Labels."org.opencontainers.image.source" = "https://github.com/shuftle/shuftle-server";
          };
        };
      in
      with pkgs;
      {
        packages = lib.optionalAttrs stdenv.hostPlatform.isLinux { inherit server image; };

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
