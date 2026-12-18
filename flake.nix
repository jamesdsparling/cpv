{
  description = "cpv - file copy with a live speed and progress graph";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-26.05";

  outputs =
    { self, nixpkgs }:
    let
      system = "x86_64-linux";
      pkgs = nixpkgs.legacyPackages.${system};
    in
    {
      devShells.${system}.default = pkgs.mkShell {
        packages = with pkgs; [
          rustc
          cargo
          clippy
          rustfmt
          rust-analyzer
          pkg-config
          acl
        ];
        RUST_SRC_PATH = "${pkgs.rustPlatform.rustLibSrc}";
      };

      packages.${system} = rec {
        cpv = pkgs.rustPlatform.buildRustPackage {
          pname = "cpv";
          version = "0.1.0";
          src = self;
          cargoLock.lockFile = ./Cargo.lock;
        };
        cpvd = pkgs.rustPlatform.buildRustPackage {
          pname = "cpvd";
          version = "0.1.0";
          src = self;
          cargoLock.lockFile = ./Cargo.lock;
          cargoBuildFlags = [
            "-p"
            "cpvd"
          ];
          cargoTestFlags = [
            "-p"
            "cpvd"
          ];
          postInstall = ''
            install -Dm644 contrib/systemd/cpvd.socket $out/lib/systemd/user/cpvd.socket
            install -Dm644 contrib/systemd/cpvd.service $out/lib/systemd/user/cpvd.service
            substituteInPlace $out/lib/systemd/user/cpvd.service --replace-fail @bindir@ $out/bin
          '';
          meta.mainProgram = "cpvd";
        };
        default = cpv;
      };

      homeManagerModules.default = import ./contrib/systemd/home-manager.nix {
        cpvdPackage = self.packages.${system}.cpvd;
      };

      checks.${system} = {
        cpvd-units =
          pkgs.runCommand "cpvd-units-check"
            {
              nativeBuildInputs = [
                pkgs.systemd
                pkgs.socat
              ];
            }
            ''
              cpvd=${self.packages.${system}.cpvd}
              ! grep -r @bindir@ $cpvd/lib/systemd/user
              export XDG_RUNTIME_DIR=$TMPDIR/run; mkdir -p $XDG_RUNTIME_DIR
              export SYSTEMD_UNIT_PATH=$cpvd/lib/systemd/user:${pkgs.systemd}/example/systemd/user
              systemd-analyze verify --user --man=no $cpvd/lib/systemd/user/cpvd.socket $cpvd/lib/systemd/user/cpvd.service
              sh ${./contrib/systemd/test-activation.sh} $cpvd/bin/cpvd
              touch $out
            '';

        # Evaluates the Home Manager module against stub options (home-manager is not an input).
        cpvd-hm-module =
          let
            stub = { lib, ... }: {
              options.home.packages = lib.mkOption { type = lib.types.listOf lib.types.package; };
              options.systemd.user.sockets = lib.mkOption {
                type = lib.types.attrs;
                default = { };
              };
              options.systemd.user.services = lib.mkOption {
                type = lib.types.attrs;
                default = { };
              };
            };
            eval = nixpkgs.lib.evalModules {
              modules = [
                stub
                self.homeManagerModules.default
                {
                  services.cpvd.enable = true;
                  services.cpvd.extraArgs = [
                    "--max-age-days"
                    "7"
                  ];
                }
              ];
            };
            cfg = eval.config;
            execStart = cfg.systemd.user.services.cpvd.Service.ExecStart;
          in
          assert cfg.home.packages == [ self.packages.${system}.cpvd ];
          assert cfg.systemd.user.sockets.cpvd.Socket.ListenStream == "%t/cpv/cpvd.sock";
          assert execStart == "${self.packages.${system}.cpvd}/bin/cpvd --max-age-days 7";
          pkgs.runCommand "cpvd-hm-module-check" { } "touch $out";
      };
    };
}
