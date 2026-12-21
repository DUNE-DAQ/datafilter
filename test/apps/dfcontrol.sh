#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
config="${DATAFILTER_OKS_DATA_XML:-config/datafilter/example-config.data.xml}"
config_session="${DATAFILTER_CONFIG_SESSION:-datafilter-session}"
session="${DATAFILTER_SESSION_NAME:-${USER:-datafilter}-datafilter}"
process_manager="${DATAFILTER_PROCESS_MANAGER:-ssh-standalone}"
run_number="${DATAFILTER_RUN_NUMBER:-53}"
influx_app="${DATAFILTER_INFLUX_APP_ID:-DataFilter_0}"

usage() {
    cat <<'EOF'
Usage: dfcontrol.sh [start|shell|run DRUNC_COMMAND...|build|help]

  start  Boot, configure and start the example, then enter the drunc shell.
  shell  Enter the drunc shell without starting the session.
  run    Execute a sequence of drunc commands in batch mode.
  build  Build and install the dbt work area.

In the drunc shell use status, ps, logs, stop-run, scrap and terminate.
Exiting the shell terminates its session. The former standalone watchdog,
per-app start/stop, and separate status/log commands are not supported.

Set DATAFILTER_OKS_DATA_XML, DATAFILTER_CONFIG_SESSION,
DATAFILTER_SESSION_NAME, DATAFILTER_PROCESS_MANAGER, or DATAFILTER_RUN_NUMBER
to override the defaults. DATAFILTER_INFLUX_APP_ID selects the DataFilter
module for the optional InfluxDB bridge. Source the dbt work area's env.sh first.
EOF
}

command="${1:-shell}"
if (($#)); then shift; fi

case "$command" in
    help|-h|--help)
        usage
        exit 0
        ;;
    build)
        if (($#)); then echo "build takes no arguments" >&2; exit 2; fi
        : "${DBT_AREA_ROOT:?Source the dbt work area env.sh first}"
        cd "$DBT_AREA_ROOT"
        exec dbt-build -j 4
        ;;
    start)
        if (($#)); then echo "Per-app start is not supported; use the drunc shell." >&2; exit 2; fi
        set -- boot conf start --run-number "$run_number" enable-triggers start-shell
        ;;
    shell)
        if (($#)); then echo "shell takes no arguments" >&2; exit 2; fi
        ;;
    run)
        if (($# == 0)); then echo "run requires drunc commands" >&2; exit 2; fi
        ;;
    stop|kill|restart|status|log|monitor|supervise)
        echo "Use drunc commands in the active dfcontrol.sh shell; see dfcontrol.sh help." >&2
        exit 2
        ;;
    *)
        echo "Unknown command: $command" >&2
        usage >&2
        exit 2
        ;;
esac

config_file="$config"
if [[ ! -f "$config_file" ]]; then
    IFS=: read -r -a db_paths <<< "${DUNEDAQ_DB_PATH:-}"
    for db_path in "${db_paths[@]}"; do
        if [[ -f "$db_path/$config" ]]; then
            config_file="$db_path/$config"
            break
        fi
    done
fi
if [[ ! -f "$config_file" ]]; then
    echo "Configuration file not found: $config" >&2
    exit 1
fi

bridge="$script_dir/df_to_influx.py"
enabled="$(python3 "$bridge" --oks-config "$config_file" --app-id "$influx_app" --check-enabled)"
if [[ "$enabled" != 0 && "$enabled" != 1 ]]; then
    echo "Unexpected InfluxDB bridge enablement result: $enabled" >&2
    exit 1
fi
if [[ "$enabled" == 1 ]]; then
    python3 "$bridge" --oks-config "$config_file" --app-id "$influx_app" --check-ready
    PYTHONUNBUFFERED=1 python3 "$bridge" --oks-config "$config_file" \
        --app-id "$influx_app" --file "$PWD/datafilter_adc_histogram.json" &
    bridge_pid=$!
    stop_bridge() {
        local exit_status=$? bridge_status=0 stop_sent=0
        trap - EXIT
        if kill -0 "$bridge_pid" 2>/dev/null && kill "$bridge_pid" 2>/dev/null; then
            stop_sent=1
        fi
        wait "$bridge_pid" || bridge_status=$?
        if (( ! stop_sent || bridge_status != 143 )); then
            echo "InfluxDB bridge exited unexpectedly (status $bridge_status)." >&2
            if (( exit_status == 0 )); then exit_status=1; fi
        fi
        exit "$exit_status"
    }
    trap stop_bridge EXIT
    trap 'exit 130' INT
    trap 'exit 143' TERM
fi

drunc-unified-shell "$process_manager" "$config" "$config_session" "$session" "$@"
