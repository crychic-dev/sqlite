{ pkgs, sqlcipher }:
# The engine of package browser: engine/sqlite3.c with SQLCipher, built for a
# browser's worker by SQLite's own WebAssembly bindings (ext/wasm of the same
# SQLCipher release), with libtomcrypt for the cryptography.
# scripts/sync-browser.sh copies sqlite3.js and sqlite3.wasm into browser/.
let
  inherit (pkgs) lib emscripten;
  libtomcrypt = pkgs.stdenv.mkDerivation {
    pname = "libtomcrypt-wasm";
    inherit (pkgs.libtomcrypt) version src;
    nativeBuildInputs = [ emscripten ];
    dontConfigure = true;
    buildPhase = ''
      export HOME=$TMPDIR EM_CACHE=$TMPDIR/emcache
      make -j$NIX_BUILD_CORES -f makefile.unix CC=emcc AR=emar RANLIB=emranlib \
        CFLAGS="-O2 -DLTC_NO_ASM -DLTC_NO_TEST -fPIC" default
    '';
    installPhase = ''
      mkdir -p $out/lib $out/include
      cp libtomcrypt.a $out/lib/
      cp -r src/headers/. $out/include/
    '';
  };
  engine = lib.fileset.toSource {
    root = ./.;
    fileset = lib.fileset.unions [
      ./engine/sqlite3.c
      ./engine/sqlite3.h
      ./engine/wasm.c
    ];
  };
in
pkgs.stdenv.mkDerivation {
  name = "sqlite-sqlcipher-browser";
  src = sqlcipher;
  nativeBuildInputs = [
    emscripten
    pkgs.tcl
    pkgs.wabt
    pkgs.which
    pkgs.gawk
  ];
  configurePhase = "sh ./configure --disable-shared";
  buildPhase = ''
    export HOME=$TMPDIR EM_CACHE=$TMPDIR/emcache
    # ext/wasm builds its preprocessor against the amalgamation of the tree.
    make sqlite3.c
    mkdir $TMPDIR/engine
    cp ${engine}/engine/sqlite3.h $TMPDIR/engine/
    cp ${engine}/engine/sqlite3.c $TMPDIR/engine/sqlcipher.c
    cp ${engine}/engine/wasm.c $TMPDIR/engine/sqlite3.c
    cd ext/wasm
    # The preprocessor calls ceil and floor.
    substituteInPlace GNUmakefile --replace-fail "-DCMPP_OMIT_D_PIPE" "-DCMPP_OMIT_D_PIPE -lm"
    # No wasm-opt pass after emcc's own: binaryen's --all-features, which that
    # pass gives, writes compact imports, which browsers refuse.
    printf 'bin.bash = %s\nbin.emcc = %s\nbin.wasm-strip = %s\nbin.wasm-opt =\nSHELL = $(bin.bash)\n' \
      "$(command -v bash)" "$(command -v emcc)" "$(command -v wasm-strip)" > config.make
    EMCC_CFLAGS=-I${libtomcrypt}/include make jswasm/sqlite3.js jswasm/sqlite3.wasm \
      emcc_opt=-O2 sqlite3.c=$TMPDIR/engine/sqlite3.c emcc.flags=${libtomcrypt}/lib/libtomcrypt.a
  '';
  installPhase = ''
    mkdir -p $out
    cp jswasm/sqlite3.js jswasm/sqlite3.wasm $out/
  '';
  passthru = { inherit libtomcrypt; };
}
