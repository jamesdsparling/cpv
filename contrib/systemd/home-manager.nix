# Home Manager module for cpvd: the user socket and service units, started on first connection.
#
#   inputs.cpv.url = "path:/home/james/doc/dev/cpv";   # or a git URL
#   home-manager.users.james.imports = [ inputs.cpv.homeManagerModules.default ];
#   home-manager.users.james.services.cpvd.enable = true;
#
# The units are the package's copies of contrib/systemd/cpvd.{socket,service} (one source); extraArgs go into a
# drop-in that replaces ExecStart. Copies survive logout only with linger on (users.users.<name>.linger = true, a
# system setting).
{ cpvdPackage }:
{ config, lib, ... }:
let
  cfg = config.services.cpvd;
  units = "${cfg.package}/lib/systemd/user";
  # One argument of a systemd command line: double-quoted, with backslash, quote, specifier and variable escapes.
  quote =
    arg:
    ''"${
      lib.replaceStrings
        [
          "\\"
          "\""
          "%"
          "$"
        ]
        [
          "\\\\"
          "\\\""
          "%%"
          "$$"
        ]
        arg
    }"'';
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

    # The same files and wants link Home Manager's systemd.user.* options would write.
    xdg.configFile = {
      "systemd/user/cpvd.socket".source = "${units}/cpvd.socket";
      "systemd/user/cpvd.service".source = "${units}/cpvd.service";
      "systemd/user/sockets.target.wants/cpvd.socket".source = "${units}/cpvd.socket";
    }
    // lib.optionalAttrs (cfg.extraArgs != [ ]) {
      "systemd/user/cpvd.service.d/extra-args.conf".text = ''
        [Service]
        ExecStart=
        ExecStart=${lib.concatMapStringsSep " " quote ([ "${cfg.package}/bin/cpvd" ] ++ cfg.extraArgs)}
      '';
    };
  };
}
