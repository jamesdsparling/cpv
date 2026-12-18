# Home Manager module for cpvd: the user socket and service units, started on first connection.
#
#   inputs.cpv.url = "path:/home/james/doc/dev/cpv";   # or a git URL
#   home-manager.users.james.imports = [ inputs.cpv.homeManagerModules.default ];
#   home-manager.users.james.services.cpvd.enable = true;
#
# Copies survive logout only with linger on (users.users.<name>.linger = true, a system setting).
{ cpvdPackage }:
{ config, lib, ... }:
let
  cfg = config.services.cpvd;
in
{
  options.services.cpvd = {
    enable = lib.mkEnableOption "the cpv copy daemon (socket-activated user service)";
    package = lib.mkOption {
      type = lib.types.package;
      default = cpvdPackage;
      description = "The cpvd package.";
    };
    extraArgs = lib.mkOption {
      type = lib.types.listOf lib.types.str;
      default = [ ];
      example = [
        "--max-age-days"
        "7"
      ];
      description = "Extra arguments for cpvd.";
    };
  };

  config = lib.mkIf cfg.enable {
    home.packages = [ cfg.package ];

    systemd.user.sockets.cpvd = {
      Unit.Description = "cpv copy daemon socket";
      Socket = {
        ListenStream = "%t/cpv/cpvd.sock";
        SocketMode = "0600";
        DirectoryMode = "0700";
      };
      Install.WantedBy = [ "sockets.target" ];
    };

    systemd.user.services.cpvd = {
      Unit = {
        Description = "cpv copy daemon";
        Requires = [ "cpvd.socket" ];
        After = [ "cpvd.socket" ];
      };
      Service = {
        Type = "simple";
        ExecStart = lib.escapeShellArgs ([ "${cfg.package}/bin/cpvd" ] ++ cfg.extraArgs);
        Restart = "on-failure";
      };
    };
  };
}
