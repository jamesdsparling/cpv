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

        # Evaluates the Home Manager module against stub options (home-manager is not an input), writes the files it
        # installs into a unit directory and verifies it (two ExecStart= lines fail verify, so the drop-in must reset it).
        cpvd-hm-module =
          let
            cpvd = self.packages.${system}.cpvd;
            stub = { lib, ... }: {
              options.home.packages = lib.mkOption { type = lib.types.listOf lib.types.package; };
              options.xdg.configFile = lib.mkOption {
                type = lib.types.attrsOf lib.types.attrs;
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
            files = cfg.xdg.configFile;
            install = name: file:
              if file ? source then
                "mkdir -p \"$(dirname \"$out/${name}\")\"; ln -s ${file.source} \"$out/${name}\""
              else
                "install -Dm644 ${pkgs.writeText "cpvd-hm-file" file.text} \"$out/${name}\"";
            tree = pkgs.runCommand "cpvd-hm-files" { } (
              nixpkgs.lib.concatStringsSep "\n" (nixpkgs.lib.mapAttrsToList install files)
            );
          in
          assert cfg.home.packages == [ cpvd ];
          assert files."systemd/user/cpvd.socket".source == "${cpvd}/lib/systemd/user/cpvd.socket";
          assert files."systemd/user/cpvd.service".source == "${cpvd}/lib/systemd/user/cpvd.service";
          assert files."systemd/user/sockets.target.wants/cpvd.socket".source == "${cpvd}/lib/systemd/user/cpvd.socket";
          pkgs.runCommand "cpvd-hm-module-check" { nativeBuildInputs = [ pkgs.systemd ]; } ''
            units=${tree}/systemd/user
            export XDG_RUNTIME_DIR=$TMPDIR/run; mkdir -p $XDG_RUNTIME_DIR
            export SYSTEMD_UNIT_PATH=$units:${pkgs.systemd}/example/systemd/user
            systemd-analyze verify --user --man=no $units/cpvd.socket $units/cpvd.service
            conf=$units/cpvd.service.d/extra-args.conf
            grep -qx 'ExecStart=' $conf
            grep -qxF 'ExecStart="${cpvd}/bin/cpvd" "--max-age-days" "7"' $conf
            touch $out
          '';
      };
    };
}
