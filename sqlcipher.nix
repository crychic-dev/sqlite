{ pkgs }:
let
  inherit (pkgs) lib;
  llvm = pkgs.llvmPackages_22;
  tools = pkgs.symlinkJoin {
    name = "sqlite-llvm";
    paths = [
      llvm.clang
      llvm.llvm.dev
      llvm.llvm
    ];
    # Only the host pass needs the C++ wrapper. The freestanding engine
    # must use the generator's target flags, not host PIE/PIC flags.
    postBuild = ''
      ln -sfn ${llvm.clang-unwrapped}/bin/clang $out/bin/clang
    '';
  };
  arch = pkgs.fetchurl {
    url = "https://proxy.golang.org/golang.org/x/arch/@v/v0.32.0.zip";
    sha256 = "51c346aecdbbcfe8e64c4e7f2ad0434530871a4421acb8294e0e220341cf418f";
  };
  amalgamation = pkgs.stdenv.mkDerivation {
    pname = "sqlcipher-amalgamation";
    version = "4.21.0";
    src = pkgs.fetchurl {
      name = "sqlcipher.tar.gz";
      url = "https://codeload.github.com/sqlcipher/sqlcipher/tar.gz/refs/tags/v4.21.0";
      sha256 = "d5dbdde14020dcfaf30467b76481d3ea69abfd587197ada3faa56da85749895e";
    };
    nativeBuildInputs = [ pkgs.tcl ];
    configurePhase = "sh ./configure --disable-shared";
    buildPhase = ''
      make sqlite3.c
      patch --fuzz=0 -p1 < ${./engine/sqlcipher.patch}
    '';
    installPhase = ''
      mkdir -p $out
      cp sqlite3.c sqlite3.h $out/
      cp LICENSE.md $out/SQLCIPHER-LICENSE
    '';
  };
in
pkgs.stdenv.mkDerivation {
  name = "sqlite-sqlcipher-engine";
  src = lib.fileset.toSource {
    root = ./.;
    fileset = lib.fileset.unions [
      ./engine
      ./internal/goasm
      ./scripts
      ./go.mod
      ./go.sum
    ];
  };
  nativeBuildInputs = [
    pkgs.go
    pkgs.unzip
  ];
  LLVM_BIN = "${tools}/bin";
  buildPhase = ''
    export HOME=$TMPDIR GOPROXY=off GOTOOLCHAIN=local
    unzip -q ${arch}
    go mod edit -replace=golang.org/x/arch=./golang.org/x/arch@v0.32.0
    cp ${amalgamation}/* engine/
    mkdir -p internal/csqlite
    for target in amd64 arm64; do
      sh scripts/gen-engine.sh "$target"
    done
  '';
  installPhase = ''
    mkdir -p $out/engine $out/internal
    cp ${amalgamation}/* $out/engine/
    cp -r internal/csqlite $out/internal/
  '';
  passthru = {
    llvm = tools;
    sqlcipher = amalgamation.src;
  };
}
