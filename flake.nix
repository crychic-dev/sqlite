{
  description = "crychic-dev/sqlite SQLCipher engine generator";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";

  outputs =
    { nixpkgs, ... }:
    let
      systems = [
        "x86_64-linux"
        "aarch64-linux"
        "x86_64-darwin"
        "aarch64-darwin"
      ];
      forEachSystem = f: nixpkgs.lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});
    in
    {
      packages = forEachSystem (
        pkgs:
        let
          engine = import ./sqlcipher.nix { inherit pkgs; };
        in
        {
          default = engine;
          inherit (engine) llvm;
          browser = import ./browser.nix {
            inherit pkgs;
            inherit (engine) sqlcipher;
          };
        }
      );
    };
}
