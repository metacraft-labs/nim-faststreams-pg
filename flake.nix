# SPDX-License-Identifier: Apache-2.0
{
  description = "nim-faststreams-pg - non-blocking PostgreSQL client for Nim";

  inputs = {
    # Shared Nix inputs (nixpkgs, flake-parts, git-hooks.nix) come from one
    # place, so updating `nixos-modules` moves all of them together.
    nixos-modules.url = "github:metacraft-labs/devops-modules";
    nixpkgs.follows = "nixos-modules/nixpkgs-unstable";
    flake-parts.follows = "nixos-modules/flake-parts";
    git-hooks.follows = "nixos-modules/git-hooks-nix";

    # The Nim compiler: Nim 2.2.4 with the ownership (destructor) fixes that
    # Metacraft's Nim projects build with, applied to the nixpkgs above, so
    # the closure holds a single nixpkgs.
    nix-nim-development = {
      url = "github:metacraft-labs/nix-nim-development";
      inputs.nixos-modules.follows = "nixos-modules";
      inputs.nixpkgs.follows = "nixpkgs";
    };

    # The Nim libraries the library is built on, as source trees at their
    # upstream releases (flake.lock records the commits): faststreams, and
    # stew, which faststreams imports. The nimble file declares the same
    # dependency for Nimble users; docs/contributors/dependencies.md says how
    # the two are kept in step and how to move them.
    nim-faststreams = {
      url = "github:status-im/nim-faststreams/v0.6.0";
      flake = false;
    };
    nim-stew = {
      url = "github:status-im/nim-stew/v0.6.5";
      flake = false;
    };

    # chronos 4, for the chronos adapter (src/faststreams_pg/chronos.nim),
    # the only module that imports it, and results, which chronos imports
    # beside stew. The same kind of input as the two above, at upstream
    # release tags.
    nim-chronos = {
      url = "github:status-im/nim-chronos/v4.4.1";
      flake = false;
    };
    nim-results = {
      url = "github:arnetheduck/nim-results/v0.5.1";
      flake = false;
    };
  };

  outputs =
    inputs@{ flake-parts, ... }:
    flake-parts.lib.mkFlake { inherit inputs; } {
      systems = [
        "x86_64-linux"
        "aarch64-linux"
        "x86_64-darwin"
        "aarch64-darwin"
      ];

      perSystem =
        {
          config,
          pkgs,
          lib,
          system,
          ...
        }:
        let
          nim = inputs.nix-nim-development.packages.${system}.nim;

          # The servers the test suite starts for each run. Both PostgreSQL
          # majors are needed at once, so they cannot both be on PATH: the
          # harness (tests/harness) finds them through the variables below.
          postgresql16 = pkgs.postgresql_16;
          postgresql17 = pkgs.postgresql_17;
          # 1.25, the release deployments run; prepared statements in
          # transaction pooling need 1.21 or later.
          pgbouncer = pkgs.pgbouncer;

          # The package version has one source: the nimble file.
          version = builtins.head (
            builtins.match ''.*version += *"([^"]+)".*'' (builtins.readFile ./faststreams_pg.nimble)
          );
        in
        {
          devShells.default = pkgs.mkShell {
            packages = [
              nim
              pkgs.just
              pkgs.git

              # psql, pg_isready and the rest of the PostgreSQL 17 client
              # tools, for interactive use.
              postgresql17
              pgbouncer
              pkgs.nginx
              # Generates the test CA and the server certificates.
              pkgs.openssl

              # Linters and formatters (`just lint`, `just fmt`) and the tools
              # the committed .pre-commit-config.yaml runs. prek builds its
              # Python hook environments with uv; the uv it would download
              # for itself cannot run on NixOS.
              pkgs.nixfmt
              pkgs.prettier
              pkgs.editorconfig-checker
              pkgs.shellcheck
              pkgs.actionlint
              pkgs.prek
              pkgs.uv
            ];

            # libpq: its headers and library, for the C compiler that `nim c`
            # runs (`-lpq`). PostgreSQL 17's libpq is the oldest the library
            # supports.
            buildInputs = [ postgresql17 ];

            # The source trees of the Nim libraries above, which config.nims
            # puts on Nim's search path.
            FASTSTREAMS_PG_NIM_PATHS = lib.concatStringsSep ":" [
              "${inputs.nim-faststreams}"
              "${inputs.nim-stew}"
              "${inputs.nim-chronos}"
              "${inputs.nim-results}"
            ];

            FASTSTREAMS_PG_TEST_PG16_BINDIR = "${postgresql16}/bin";
            FASTSTREAMS_PG_TEST_PG17_BINDIR = "${postgresql17}/bin";
            FASTSTREAMS_PG_TEST_PGBOUNCER = lib.getExe pgbouncer;
          };

          # The library is distributed as source: consumers put `src/` on
          # their Nim path.
          packages.default = pkgs.stdenvNoCC.mkDerivation {
            pname = "nim-faststreams-pg";
            inherit version;
            src = lib.fileset.toSource {
              root = ./.;
              fileset = lib.fileset.unions [
                ./faststreams_pg.nimble
                ./README.md
                ./LICENSE
                (lib.fileset.maybeMissing ./src)
              ];
            };
            dontBuild = true;
            installPhase = ''
              runHook preInstall
              mkdir -p $out
              cp -R . $out/
              runHook postInstall
            '';
          };

          checks = {
            package = config.packages.default;
            devShell = config.devShells.default;
          };
        };
    };
}
