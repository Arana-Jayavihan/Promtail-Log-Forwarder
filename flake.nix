{
  description = "Nix flake for LogForwarder";

  inputs = {
    nixpkgs.url = "github:nixos/nixpkgs/nixos-25.05";
    nixpkgs-unstable.url = "github:nixos/nixpkgs/nixos-unstable";
  };
  
  outputs = { self, nixpkgs, nixpkgs-unstable, ...}:

  let
    system = "x86_64-linux";
    pkgs = import nixpkgs { inherit system; };
    pkgs-unstable = import nixpkgs-unstable { inherit system; };
  in

  {
    devShells.${system}.default = pkgs-unstable.mkShell {
      buildInputs = (with pkgs-unstable; [
        python313Packages.aiohttp
        python313Packages.protobuf
        python313Packages.python-snappy
        python313Packages.aiofiles
      ])
      ++
      (with pkgs; [
        protobuf_28
        promtail
      ]);
    };
  };
}
