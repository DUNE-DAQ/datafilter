#!/usr/bin/env bash
# dfcontrol.sh -- manage the DataFilter V5 pipeline
#
# Commands:
#   build                    -- build all four apps (dbt-build)
#   start   [app...]         -- start all apps (or named subset) in order
#   stop    [app...]         -- graceful stop (SIGTERM then SIGKILL after 10 s)
#   restart [app...]         -- stop then start
#   -f, --force start ...    -- start even if the input/output directory is
#                               missing (otherwise start refuses)
#   status                   -- show RUNNING/DEAD/STOPPED with PID and host,
#                               plus the DataFilter settings (OKS vs running DF)
#   log     [app...]         -- tail live logs (all apps if none named)
#   monitor                  -- tmux split: HDF5 dir watch + 4 log tails
#   supervise [--opts]       -- watchdog: restarts crashed apps
#                               uses supervisord if available, else in-house loop
#   supervise stop           -- stop the active watchdog
#
# Apps:  frw (FilterResultWriter)  fo (FilterOrchestrator)
#        trd (TRDispatcher)        df (DataFilter)
# Full names and OKS app names are also accepted.
#
# Environment:
#   DATAFILTER_WORK_DIR      -- override the work dir (default: $DBT_AREA_ROOT from
#                               env.sh, else the dbt work area holding this script)
#   DATAFILTER_BUILD_DIR     -- override build dir (default: WORK_DIR/build/datafilter/apps)
#   DATAFILTER_OUTPUT_DIR    -- HDF5 output dir shown in monitor
#   DATAFILTER_OKS_DATA_XML  -- override path to dfSession.data.xml
#                               (default: WORK_DIR/sourcecode/datafilter/test/config/dfSession.data.xml)
#   SSH_KEY                  -- private key for remote SSH
#                               e.g. SSH_KEY=~/.ssh/id_ed25519 dfcontrol.sh start
#   SETUP_SCRIPT             -- sourced on remote hosts to load the DUNE DAQ environment
#                               default: WORK_DIR/env.sh
#
# Multi-host: each app's host is read from the tcp://HOST:PORT address of its
# canonical NetworkConnection in test/config/dfSession.data.xml.
# Passwordless SSH required; run 'dfcontrol.sh' with no args for setup instructions.
#
# (logs/ and bookkeeping_*.json land in the directory dfcontrol.sh is run from)

# Directory the user invoked dfcontrol.sh from -- logs and bookkeeping JSON
# output land here, so different runs can use separate scratch directories.
INVOKE_DIR="$(pwd)"

# Work area: DATAFILTER_WORK_DIR, else DBT_AREA_ROOT (exported by
# dbt-workarea-env in env.sh), else the first parent of this script holding
# dbt-workarea-constants.sh, else the atlas13 default, else the current dir.
DEFAULT_WORK_DIR="/lcg/storage19/test-area/fddaq-v5-work_dir"
_find_work_area() {
    local d; d="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
    while [ "$d" != "/" ]; do
        [ -f "$d/dbt-workarea-constants.sh" ] && { echo "$d"; return 0; }
        d="$(dirname "$d")"
    done
    return 1
}
if [ -n "${DATAFILTER_WORK_DIR:-}" ]; then
    WORK_DIR="$DATAFILTER_WORK_DIR"
elif [ -n "${DBT_AREA_ROOT:-}" ] && [ -d "$DBT_AREA_ROOT" ]; then
    WORK_DIR="$DBT_AREA_ROOT"
elif WORK_DIR="$(_find_work_area)"; then
    :
elif [ -d "$DEFAULT_WORK_DIR" ]; then
    WORK_DIR="$DEFAULT_WORK_DIR"
else
    WORK_DIR="$(pwd)"
    echo "Note: using current directory as WORK_DIR: $WORK_DIR"
fi

BUILD_DIR="${DATAFILTER_BUILD_DIR:-$WORK_DIR/build/datafilter/apps}"
OKS_CFG="oksconflibs:test/config/dfSession.data.xml"
SESSION="test-session"
OUTPUT_DIR="${DATAFILTER_OUTPUT_DIR:-/lcg/storage18/dune/chen}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LOG_DIR="$INVOKE_DIR/logs"
PID_DIR="/tmp/datafilter-pids"

# --- supervise defaults (overridable via supervise CLI flags) ---
SUPERVISE_INTERVAL=2
SUPERVISE_MAX_RESTARTS=3
SUPERVISE_WINDOW=60
SUPERVISE_BACKOFF_MAX=16
SUPERVISE_HEALTHY_AFTER=30
SUPERVISE_LOG="$LOG_DIR/supervise.log"

# supervisor in-memory state (populated by cmd_supervise)
declare -A SUP_WATCH        # key -> 1 if opted-in for this run
declare -A SUP_FAILED       # key -> 1 if max-restarts hit, no longer watched
declare -A SUP_HISTORY      # key -> space-separated epoch timestamps of restarts
declare -A SUP_BACKOFF      # key -> next backoff seconds (1,2,4,...)
declare -A SUP_LAST_START   # key -> epoch of last start_one call
declare -A SUP_LAST_STATE   # key -> last printed state, to debounce status lines

# app_key -> binary name, OKS app name
declare -A BIN=( [frw]=filterresultwriter [fo]=filterorchestrator [trd]=trdispatcher [df]=datafilter2 )
declare -A APP=( [frw]=FilterResultWriter_0 [fo]=FilterOrchestrator_0 [trd]=TRDispatcher_0 [df]=DataFilter_0 )
# canonical label for each key (matches binary basename for pkill fallback)
declare -A LABEL=( [frw]=filterresultwriter [fo]=filterorchestrator [trd]=trdispatcher [df]=datafilter )
# start order (FRW/FO bind sockets first; TRD before DF so PUB socket is ready)
START_ORDER=(frw fo trd df)

# NetworkConnection id whose address (tcp://HOST:PORT) gives each app's host
declare -A CONN_ID=( [frw]=trwriter0 [fo]=FO_ctrl0 [trd]=trdispatcher0 [df]=conn_A1_G0_C0_ )
# WORK_DIR-relative: dfSession.data.xml only lives in the sourcecode tree
# (never installed), while SCRIPT_DIR varies by which copy of this script runs.
OKS_DATA_XML="${DATAFILTER_OKS_DATA_XML:-$WORK_DIR/sourcecode/datafilter/test/config/dfSession.data.xml}"

# Resolve APP/SESSION/OUTPUT_DIR/host from OKS; ambiguous cases warn and keep
# the hardcoded default. Host = the connection an app BINDS (kSendRecv ->
# inputs, kPubSub -> outputs), excluding any bind-eligible for >1 app.
_oks_eval="$(OKS_DATA_XML="$OKS_DATA_XML" python3 - <<'PYEOF'
import os, re, shlex, sys
import xml.etree.ElementTree as ET

oks_data_xml = os.environ.get("OKS_DATA_XML", "")

DAL_CLASS = {
    "frw": "FilterResultWriter",
    "fo": "FilterOrchestrator",
    "trd": "TRDispatcher",
    "df": "DataFilter",
}

def emit(key, val):
    print("{}={}".format(key, shlex.quote(val)))

def warn(msg):
    print("dfcontrol.sh: OKS lookup: " + msg, file=sys.stderr)

try:
    root = ET.parse(oks_data_xml).getroot()
except Exception as e:
    warn("could not parse {!r} ({}); keeping every hardcoded default".format(oks_data_xml, e))
    sys.exit(0)

def find_single(cls):
    matches = root.findall("obj[@class='{}']".format(cls))
    if len(matches) == 1:
        return matches[0]
    if not matches:
        warn("no <obj class='{}'> found; keeping hardcoded default".format(cls))
    else:
        warn("{} <obj class='{}'> found, not exactly one; keeping hardcoded default".format(len(matches), cls))
    return None

app_obj = {}
for key, cls in DAL_CLASS.items():
    obj = find_single(cls)
    if obj is not None:
        app_obj[key] = obj
        emit("_OKS_APP_{}".format(key), obj.get("id"))

session_obj = find_single("Session")
if session_obj is not None:
    emit("_OKS_SESSION", session_obj.get("id"))

frw_obj = app_obj.get("frw")
if frw_obj is not None:
    odir = frw_obj.find("attr[@name='odir']")
    if odir is not None and odir.get("val"):
        emit("_OKS_OUTPUT_DIR", odir.get("val"))
    else:
        warn("FilterResultWriter instance has no 'odir' attribute; keeping hardcoded OUTPUT_DIR")

# DataFilter / TRDispatcher settings for "status" (schema default if unset).
def attr_val(obj, name):
    a = obj.find("attr[@name='{}']".format(name)) if obj is not None else None
    return a.get("val") if a is not None else None

def norm(v):
    return {"true": "1", "false": "0"}.get(v.lower(), v)

for name, dflt in (("enable_roi_filter", "1"), ("enable_frame_filter", "0"),
                   ("filter_threads", "1"), ("roi_peak_threshold", "100"),
                   ("roi_channel_window", "10"), ("adc_threshold", "9130")):
    v = attr_val(app_obj.get("df"), name)
    emit("_OKS_CFG_" + name, norm(v) if v is not None else dflt)
    if v is None:
        emit("_OKS_CFGDEF_" + name, "1")
for name in ("storage_pathname", "json_file"):
    v = attr_val(app_obj.get("trd"), name)
    emit("_OKS_CFG_" + name, v if v is not None else "n/a")
emit("_OKS_CFG_odir", attr_val(app_obj.get("frw"), "odir") or "n/a")
for name in ("is_from_storage", "generate_trigger_record", "generate_time_slice"):
    v = attr_val(app_obj.get("trd"), name)
    emit("_OKS_CFG_" + name, norm(v) if v is not None else "0")
    if v is None:
        emit("_OKS_CFGDEF_" + name, "1")

conn_type = {}
conn_addr = {}
for obj in root.findall("obj[@class='NetworkConnection']"):
    cid = obj.get("id")
    ct = obj.find("attr[@name='connection_type']")
    addr = obj.find("attr[@name='address']")
    conn_type[cid] = ct.get("val") if ct is not None else None
    conn_addr[cid] = addr.get("val") if addr is not None else None

def ordered_bind_candidates(obj):
    # Preserve document order while de-duping; a bare set() would make
    # "first candidate" flip between runs (iteration order isn't stable).
    seen = set()
    result = []
    inp = obj.find("rel[@name='inputs']")
    if inp is not None:
        for ref in inp.findall("ref"):
            cid = ref.get("id")
            if conn_type.get(cid) == "kSendRecv" and cid not in seen:
                seen.add(cid)
                result.append(cid)
    outp = obj.find("rel[@name='outputs']")
    if outp is not None:
        for ref in outp.findall("ref"):
            cid = ref.get("id")
            if conn_type.get(cid) == "kPubSub" and cid not in seen:
                seen.add(cid)
                result.append(cid)
    return result

candidates = {key: ordered_bind_candidates(obj) for key, obj in app_obj.items()}

claim_count = {}
for key, cands in candidates.items():
    for c in cands:
        claim_count[c] = claim_count.get(c, 0) + 1
ambiguous = {c for c, n in claim_count.items() if n > 1}

def host_of(cid):
    addr = conn_addr.get(cid) or ""
    m = re.match(r"tcp://([^:]+):", addr)
    return m.group(1) if m else None

for key, cands in candidates.items():
    unique_cands = [c for c in cands if c not in ambiguous]
    if not unique_cands:
        warn("{}: no uniquely bind-eligible connection (every candidate is shared with another app); keeping hardcoded CONN_ID host".format(key))
        continue
    resolved = [(c, host_of(c)) for c in unique_cands]
    hosts_only = [h for _, h in resolved if h]
    if not hosts_only:
        warn("{}: bind-eligible connections have no tcp:// address; keeping hardcoded CONN_ID host".format(key))
        continue
    first_host = hosts_only[0]
    if any(h and h != first_host for _, h in resolved):
        warn("{}: bind-eligible connections disagree on host ({}); keeping hardcoded CONN_ID host".format(key, resolved))
        continue
    emit("_OKS_HOST_{}".format(key), first_host)
PYEOF
)"
eval "$_oks_eval"
unset _oks_eval

for _k in frw fo trd df; do
    _v="_OKS_APP_$_k"
    [ -n "${!_v:-}" ] && APP[$_k]="${!_v}"
done
[ -n "${_OKS_SESSION:-}" ] && SESSION="$_OKS_SESSION"
# DATAFILTER_OUTPUT_DIR still wins over both the OKS value and the hardcoded
# default -- only fill in from OKS when the user didn't override it.
[ -n "${_OKS_OUTPUT_DIR:-}" ] && [ -z "${DATAFILTER_OUTPUT_DIR:-}" ] && OUTPUT_DIR="$_OKS_OUTPUT_DIR"
declare -A OKS_HOST=()
for _k in frw fo trd df; do
    _v="_OKS_HOST_$_k"
    [ -n "${!_v:-}" ] && OKS_HOST[$_k]="${!_v}"
done
unset _k _v _OKS_APP_frw _OKS_APP_fo _OKS_APP_trd _OKS_APP_df _OKS_SESSION _OKS_OUTPUT_DIR \
      _OKS_HOST_frw _OKS_HOST_fo _OKS_HOST_trd _OKS_HOST_df
# DataFilter settings shown by "status" (CFGDEF[name]=1: schema default).
declare -A CFG=() CFGDEF=()
for _k in enable_roi_filter enable_frame_filter filter_threads roi_peak_threshold \
          roi_channel_window adc_threshold storage_pathname json_file odir \
          is_from_storage generate_trigger_record generate_time_slice; do
    _v="_OKS_CFG_$_k";    CFG[$_k]="${!_v:-}"
    _v="_OKS_CFGDEF_$_k"; CFGDEF[$_k]="${!_v:-}"
    unset "_OKS_CFG_$_k" "_OKS_CFGDEF_$_k"
done
unset _k _v

# Use supervisord if both supervisord and supervisorctl are available
USE_SUPERVISORD=0
if command -v supervisord &>/dev/null && command -v supervisorctl &>/dev/null; then
    USE_SUPERVISORD=1
fi
SUPERVISORD_CONF="$SCRIPT_DIR/supervisord.conf"
SUPERVISORD_SOCK="/tmp/datafilter-supervisor.sock"
SUPERVISORD_PID="/tmp/datafilter-supervisord.pid"
SUPERVISE_PID_FILE="/tmp/datafilter-supervise.pid"

# SSH_KEY: path to private key for remote operations; empty = agent/default
SSH_KEY="${SSH_KEY:-}"
# SETUP_SCRIPT: sourced on remote hosts to load the DUNE DAQ environment
SETUP_SCRIPT="${SETUP_SCRIPT:-$WORK_DIR/env.sh}"
# _SSH_OPTS: common flags for all ssh calls (avoids GSSAPI/hostbased consuming MaxAuthTries)
_SSH_OPTS="-o StrictHostKeyChecking=accept-new -o ControlMaster=no -o GSSAPIAuthentication=no -o HostbasedAuthentication=no -o BatchMode=yes"
[ -n "$SSH_KEY" ] && _SSH_OPTS="$_SSH_OPTS -o IdentitiesOnly=yes -i $SSH_KEY"

# Map user-friendly name to internal key. Checks live BIN/LABEL/APP values,
# not literal strings, so an OKS-resolved APP[key] is still recognized.
resolve_key() {
    local k
    for k in frw fo trd df; do
        case "$1" in
            "$k"|"${LABEL[$k]}"|"${BIN[$k]}"|"${APP[$k]}") echo "$k"; return 0 ;;
        esac
    done
    echo ""
    return 1
}

pid_file()  { echo "$PID_DIR/${1}.pid"; }
host_file() { echo "$PID_DIR/${1}.host"; }

_is_local() {
    local h="$1"
    [ -z "$h" ] || [ "$h" = "localhost" ] || [ "$h" = "127.0.0.1" ] || \
    [ "$h" = "$(hostname -s 2>/dev/null)" ] || [ "$h" = "$(hostname -f 2>/dev/null)" ] || \
    hostname -I 2>/dev/null | tr ' ' '\n' | grep -qFx "$h"
}

_remote_alive() {
    local host="$1" pid="$2"
    [ -n "$pid" ] || return 1
    if _is_local "$host"; then
        kill -0 "$pid" 2>/dev/null
    else
        ssh $_SSH_OPTS "$host" "kill -0 $pid" 2>/dev/null
    fi
}

# Prefer OKS_HOST[key] (resolved unambiguously at startup); otherwise fall
# back to CONN_ID[key]'s hardcoded connection address.
get_app_host() {
    local key="$1"
    if [ -n "${OKS_HOST[$key]:-}" ]; then
        echo "${OKS_HOST[$key]}"
        return
    fi
    python3 -c "
import xml.etree.ElementTree as ET, re, sys
root = ET.parse('$OKS_DATA_XML').getroot()
cid = '${CONN_ID[$key]}'
for obj in root.findall(\"obj[@class='NetworkConnection'][@id='\" + cid + \"']\"):
    a = obj.find(\"attr[@name='address']\")
    if a is not None:
        m = re.match(r'tcp://([^:]+):', a.get('val', ''))
        if m: print(m.group(1)); sys.exit(0)
print('localhost')
" 2>/dev/null || echo "localhost"
}

# max log archives to keep per app
declare -A LOG_KEEP=( [frw]=20 [df]=20 [trd]=5 [fo]=5 )

# rotate_log KEY -- archive existing log with timestamp, trim to LOG_KEEP[KEY]
rotate_log() {
    local key="$1"
    local logfile="$LOG_DIR/${key}.log"
    if [ -f "$logfile" ]; then
        local ts; ts="$(date +%Y%m%d_%H%M%S)"
        mv "$logfile" "$LOG_DIR/${key}_${ts}.log"
        local keep="${LOG_KEEP[$key]:-20}"
        ls -1t "$LOG_DIR/${key}_"*.log 2>/dev/null | tail -n +"$(( keep + 1 ))" | xargs -r rm -f
    fi
}

start_one() {
    local key="$1"
    local host; host=$(get_app_host "$key")
    local pf; pf="$(pid_file "$key")"
    local hf; hf="$(host_file "$key")"
    if [ -f "$pf" ] && _remote_alive "$host" "$(cat "$pf" 2>/dev/null)"; then
        echo "  $key already running (PID $(cat "$pf") on ${host})"
        return
    fi
    mkdir -p "$LOG_DIR" "$PID_DIR"
    rotate_log "$key"
    local logfile="$LOG_DIR/${key}.log"
    local cmd="\"$BUILD_DIR/${BIN[$key]}\" -n \"${APP[$key]}\" -s \"$SESSION\" -x \"$OKS_CFG\""
    local pid
    if _is_local "$host"; then
        eval "$cmd > \"$logfile\" 2>&1 &"
        pid=$!
    else
        local env_cmd="[ -f \"$SETUP_SCRIPT\" ] && source \"$SETUP_SCRIPT\" 2>/dev/null || true"
        pid=$(ssh $_SSH_OPTS "$host" "bash -c 'cd \"$INVOKE_DIR\" 2>/dev/null || true; $env_cmd; $cmd > \"$logfile\" 2>&1 & echo \$!'")
    fi
    echo "$pid" > "$pf"
    echo "$host" > "$hf"
    echo "  started ${BIN[$key]} as ${APP[$key]} on ${host}  PID=$pid  log=$logfile"
}

stop_one() {
    local key="$1"
    local pf; pf="$(pid_file "$key")"
    local hf; hf="$(host_file "$key")"
    local host="" pid=""
    [ -f "$hf" ] && host=$(cat "$hf")
    [ -f "$pf" ] && pid=$(cat "$pf")
    if [ -z "$pid" ] || ! _remote_alive "$host" "$pid"; then
        echo "  ${key} not running"
        rm -f "$pf" "$hf"
        return
    fi
    echo "  stopping ${key} (PID $pid on ${host:-localhost})..."
    if _is_local "$host"; then
        kill -TERM "$pid"
        local deadline=$(( $(date +%s) + 10 ))
        while kill -0 "$pid" 2>/dev/null; do
            if [ "$(date +%s)" -ge "$deadline" ]; then
                echo "  timeout -- force-killing ${key} (PID $pid)"
                kill -9 "$pid" 2>/dev/null
                break
            fi
            sleep 0.3
        done
    else
        ssh $_SSH_OPTS "$host" "kill -TERM $pid; sleep 5; kill -0 $pid 2>/dev/null && kill -9 $pid 2>/dev/null; true"
    fi
    rm -f "$pf" "$hf"
    echo "  ${key} stopped"
}

# --- df-to-influx bridge (optional; enabled via OKS DataFilter.enable_df_influx) ---

df_influx_pid_file() { echo "$PID_DIR/dfinflux.pid"; }

# --app-id only looks up enable_df_influx/df_influx_poll_interval_s in OKS.
# Read from APP[df] rather than hardcoded, so both stay in sync with
# whatever OKS resolved (or its fallback).
DF_INFLUX_APP_ID="${APP[df]}"

_df_influx_enabled() {
    if [ ! -f "$OKS_DATA_XML" ]; then
        echo "WARNING: OKS_DATA_XML not found at $OKS_DATA_XML -- treating df-influx as disabled" >&2
        echo "0"
        return
    fi
    python3 "$SCRIPT_DIR/df_to_influx.py" --oks-config "$OKS_DATA_XML" \
        --app-id "$DF_INFLUX_APP_ID" --check-enabled 2>/dev/null
}

start_df_influx() {
    local pf; pf="$(df_influx_pid_file)"
    if [ -f "$pf" ] && kill -0 "$(cat "$pf" 2>/dev/null)" 2>/dev/null; then
        echo "  df-influx already running (PID $(cat "$pf"))"
        return
    fi
    if [ "$(_df_influx_enabled)" != "1" ]; then
        echo "  df-influx: disabled (DataFilter.enable_df_influx=false in OKS config)"
        return
    fi
    mkdir -p "$LOG_DIR" "$PID_DIR"
    rotate_log "dfinflux"
    local logfile="$LOG_DIR/dfinflux.log"
    # Load INFLUXDB_* here so df-influx works without sourcing setup_influx.sh
    # by hand; already-exported values win. WORK_DIR-relative like
    # dfSession.data.xml, since setup_influx.sh is never installed either.
    local influx_setup="$WORK_DIR/sourcecode/datafilter/test/apps/setup_influx.sh"
    if [ -f "$influx_setup" ]; then
        # shellcheck disable=SC1090
        source "$influx_setup"
    else
        echo "  df-influx: setup_influx.sh not found at $influx_setup" \
             "(INFLUXDB_* must already be exported, or df-influx will fail)"
    fi
    python3 "$SCRIPT_DIR/df_to_influx.py" \
        --oks-config "$OKS_DATA_XML" --app-id "$DF_INFLUX_APP_ID" \
        --file "$INVOKE_DIR/datafilter_adc_histogram.json" \
        > "$logfile" 2>&1 &
    local pid=$!
    echo "$pid" > "$pf"
    echo "  started df-influx bridge  PID=$pid  log=$logfile"
}

stop_df_influx() {
    local pf; pf="$(df_influx_pid_file)"
    local pid=""
    [ -f "$pf" ] && pid=$(cat "$pf")
    if [ -z "$pid" ] || ! kill -0 "$pid" 2>/dev/null; then
        rm -f "$pf"
        return
    fi
    echo "  stopping df-influx (PID $pid)..."
    kill -TERM "$pid" 2>/dev/null
    local deadline=$(( $(date +%s) + 10 ))
    while kill -0 "$pid" 2>/dev/null; do
        if [ "$(date +%s)" -ge "$deadline" ]; then
            kill -9 "$pid" 2>/dev/null
            break
        fi
        sleep 0.3
    done
    rm -f "$pf"
    echo "  df-influx stopped"
}

do_start() {
    local keys=("$@")
    local start_extras=0
    if [ ${#keys[@]} -eq 0 ]; then
        keys=("${START_ORDER[@]}")
        start_extras=1
    fi
    cd "$INVOKE_DIR" || { echo "Cannot cd to $INVOKE_DIR"; exit 1; }
    check_dirs "${keys[@]}" || { echo "Not started."; exit 1; }
    for k in "${keys[@]}"; do
        start_one "$k"
        # brief pause between apps so sockets bind before the next connects
        sleep 0.4
    done
    # Only auto-manage the df-influx bridge on a full (no-args) start/stop,
    # so named-subset commands stay surgical.
    [ "$start_extras" -eq 1 ] && start_df_influx
}

do_stop() {
    local keys=("$@")
    if [ ${#keys[@]} -eq 0 ]; then
        stop_df_influx
        # stop in reverse order
        for (( i=${#START_ORDER[@]}-1; i>=0; i-- )); do
            stop_one "${START_ORDER[$i]}"
        done
    else
        for k in "${keys[@]}"; do stop_one "$k"; done
    fi
}

# Filter / filter-level text for the given enable_roi_filter, enable_frame_filter.
_filter_desc() {
    if [ "$1" = "1" ]; then
        echo "ROI (roi_peak_threshold=${CFG[roi_peak_threshold]}, roi_channel_window=${CFG[roi_channel_window]})"
    else
        echo "ADC threshold (adc_threshold=${CFG[adc_threshold]})"
    fi
}
_gran_desc() { [ "$1" = "1" ] && echo "frame level" || echo "fragment level"; }
_def() { [ -n "${CFGDEF[$1]:-}" ] && echo " (default)"; }
# Output dir FRW really uses: OKS odir (DATAFILTER_OUTPUT_DIR is script-only).
_out_dir() { [ "${CFG[odir]:-n/a}" != "n/a" ] && echo "${CFG[odir]}" || echo "$OUTPUT_DIR"; }
# True if dir $2 exists on app $1's host (ssh if remote).
_dir_exists() {
    local host; host=$(get_app_host "$1")
    if _is_local "$host"; then
        [ -d "$2" ]
    else
        ssh $_SSH_OPTS "$host" "test -d '$2'" 2>/dev/null
    fi
}
_dir_warn() {
    _dir_exists "$1" "$2" || echo "  -- WARNING: directory does not exist on $(get_app_host "$1")"
}

# Refuse to start trd/frw when their input/output dir is missing; prints the
# fix with a /tmp example. Returns 1 if any dir among the given apps is
# missing, unless -f/--force was given (then only warns).
check_dirs() {
    local rc=0 k in_dir out_dir
    in_dir="${CFG[storage_pathname]}"; out_dir="$(_out_dir)"
    for k in "$@"; do
        if [ "$k" = "trd" ] && [ "${CFG[is_from_storage]}" = "1" ] && ! _dir_exists trd "$in_dir"; then
            rc=1
            cat <<EOM
ERROR: input directory does not exist on $(get_app_host trd): $in_dir
  Create it, or set TRDispatcher_0 storage_pathname in $OKS_DATA_XML, e.g.:
    mkdir -p /tmp/datafilter/input
    cp <raw file>.hdf5 /tmp/datafilter/input/   # picked once older than 1 h
    <attr name="storage_pathname" type="string" val="/tmp/datafilter/input"/>
EOM
        fi
        if [ "$k" = "frw" ] && ! _dir_exists frw "$out_dir"; then
            rc=1
            cat <<EOM
ERROR: output directory does not exist on $(get_app_host frw): $out_dir
  Create it, or set FilterResultWriter_0 odir in $OKS_DATA_XML, e.g.:
    mkdir -p /tmp/datafilter/output
    <attr name="odir" type="string" val="/tmp/datafilter/output"/>
EOM
        fi
    done
    if [ "$rc" -ne 0 ]; then
        if [ "${FORCE:-0}" = "1" ]; then
            echo "-f/--force: starting anyway."
            return 0
        fi
        echo "Use 'dfcontrol.sh -f start' to start anyway."
    fi
    return $rc
}

# DataFilter settings from OKS; if DF runs, compare with what it loaded at conf
# (df.log conf line) -- OKS is only read at conf, so edits need a restart.
print_df_settings() {
    echo "  DataFilter settings (OKS ${OKS_DATA_XML#$WORK_DIR/sourcecode/datafilter/})"
    echo "    filter         : $(_filter_desc "${CFG[enable_roi_filter]}")$(_def enable_roi_filter)"
    echo "    filter level   : $(_gran_desc "${CFG[enable_frame_filter]}")$(_def enable_frame_filter)"
    echo "    filter_threads : ${CFG[filter_threads]}$(_def filter_threads)"
    # is_from_storage wins over the generate_* flags (TRD ignores them then).
    if [ "${CFG[is_from_storage]}" = "1" ]; then
        echo "    input dir      : ${CFG[storage_pathname]}  (json: ${CFG[json_file]})$(_dir_warn trd "${CFG[storage_pathname]}")"
    else
        echo "    input          : generated (is_from_storage=0$(_def is_from_storage), generate_trigger_record=${CFG[generate_trigger_record]}$(_def generate_trigger_record), generate_time_slice=${CFG[generate_time_slice]}$(_def generate_time_slice))"
    fi
    echo "    output dir     : $(_out_dir)$(_dir_warn frw "$(_out_dir)")"

    local pid=""; [ -f "$(pid_file df)" ] && pid=$(cat "$(pid_file df)")
    local host="localhost"; [ -f "$(host_file df)" ] && host=$(cat "$(host_file df)")
    local log="$LOG_DIR/df.log"
    [ -n "$pid" ] && _remote_alive "$host" "$pid" && [ -f "$log" ] || return 0
    local conf workers roi frame
    conf=$(grep -a "DataFilter: adc_threshold=" "$log" | tail -1)
    workers=$(grep -ao "[0-9]* filter worker(s)" "$log" | tail -1 | awk '{print $1}')
    [ -n "$conf" ] || return 0
    roi=$(sed -n 's/.*enable_roi_filter=\([01]\).*/\1/p' <<<"$conf")
    frame=$(sed -n 's/.*enable_frame_filter=\([01]\).*/\1/p' <<<"$conf")
    if [ "$roi" != "${CFG[enable_roi_filter]}" ] || [ "$frame" != "${CFG[enable_frame_filter]}" ] \
       || { [ -n "$workers" ] && [ "$workers" != "${CFG[filter_threads]}" ]; }; then
        echo "    running DF uses: $([ "$roi" = "1" ] && echo ROI || echo "ADC threshold"), $(_gran_desc "$frame"), filter_threads=${workers:-?} -- restart to apply OKS"
    else
        echo "    running DF matches these settings"
    fi
}

do_status() {
    for k in "${START_ORDER[@]}"; do
        local pf; pf="$(pid_file "$k")"
        local hf; hf="$(host_file "$k")"
        local pid="" host=""
        [ -f "$pf" ] && pid=$(cat "$pf")
        [ -f "$hf" ] && host=$(cat "$hf")
        host="${host:-localhost}"
        if [ -n "$pid" ] && _remote_alive "$host" "$pid"; then
            echo "  RUNNING  ${k} (${BIN[$k]})  PID=$pid  host=$host"
        elif [ -n "$pid" ]; then
            echo "  DEAD     ${k} (${BIN[$k]})  PID=$pid  host=$host (stale)"
        else
            echo "  STOPPED  ${k} (${BIN[$k]})"
        fi
    done
    # df-influx bridge is optional (OKS-gated); only show a line if it has
    # ever been started, to avoid clutter when the feature is left disabled.
    local oi_pf; oi_pf="$(df_influx_pid_file)"
    local oi_pid=""
    [ -f "$oi_pf" ] && oi_pid=$(cat "$oi_pf")
    if [ -n "$oi_pid" ] && kill -0 "$oi_pid" 2>/dev/null; then
        echo "  RUNNING  dfinflux (df_to_influx.py)  PID=$oi_pid  host=localhost"
    elif [ -n "$oi_pid" ]; then
        echo "  DEAD     dfinflux (df_to_influx.py)  PID=$oi_pid  host=localhost (stale)"
    fi
    print_df_settings
}

do_log() {
    local keys=("$@")
    [ ${#keys[@]} -eq 0 ] && keys=("${START_ORDER[@]}")
    local files=()
    for k in "${keys[@]}"; do
        [ -f "$LOG_DIR/${k}.log" ] && files+=("$LOG_DIR/${k}.log")
    done
    [ ${#files[@]} -eq 0 ] && { echo "No log files found in $LOG_DIR"; return; }
    tail -f "${files[@]}"
}

do_build(){
    dbt-build
}
do_monitor() {
    if ! command -v tmux &>/dev/null; then
        echo "tmux not found -- tailing all logs (interleaved):"
        tail -f "$LOG_DIR"/trd.log "$LOG_DIR"/fo.log \
                 "$LOG_DIR"/frw.log "$LOG_DIR"/df.log 2>/dev/null
        return
    fi

    local sn="datafilter-monitor"
    tmux kill-session -t "$sn" 2>/dev/null

    # tail lines per pane -- drives both the tail -n count and the pane height
    local n_watch=8 n_df=50 n_frw=50 n_fo=10 n_trd=10
    local total=$(( n_watch + n_df + n_frw + n_fo + n_trd ))
    local avail=$(( $(tput lines) - 6 ))   # subtract tmux borders/status

    # single-column layout, panes 0-4 top-to-bottom: watch, df, frw, fo, trd
    tmux new-session  -d -s "$sn" -x "$(tput cols)" -y "$(tput lines)" \
        "watch -n 2 'echo \"=== HDF5 output: $OUTPUT_DIR ===\"; ls -lth \"$OUTPUT_DIR\" 2>/dev/null | head -5'"
    tmux split-window -v -t "$sn:0.0" "tail -n $n_df  -f \"$LOG_DIR/df.log\"  2>/dev/null || { echo 'df.log not found';  sleep 9999; }"
    tmux split-window -v -t "$sn:0.1" "tail -n $n_frw -f \"$LOG_DIR/frw.log\" 2>/dev/null || { echo 'frw.log not found'; sleep 9999; }"
    tmux split-window -v -t "$sn:0.2" "tail -n $n_fo  -f \"$LOG_DIR/fo.log\"  2>/dev/null || { echo 'fo.log not found';  sleep 9999; }"
    tmux split-window -v -t "$sn:0.3" "tail -n $n_trd -f \"$LOG_DIR/trd.log\" 2>/dev/null || { echo 'trd.log not found'; sleep 9999; }"

    # resize proportionally (last pane gets the remainder)
    tmux resize-pane -t "$sn:0.0" -y $(( avail * n_watch / total ))
    tmux resize-pane -t "$sn:0.1" -y $(( avail * n_df    / total ))
    tmux resize-pane -t "$sn:0.2" -y $(( avail * n_frw   / total ))
    tmux resize-pane -t "$sn:0.3" -y $(( avail * n_fo    / total ))

    tmux select-pane -t "$sn:0.0"
    tmux attach-session -t "$sn"
}

# --- supervisord integration ---

generate_supervisord_conf() {
    mkdir -p "$LOG_DIR"
    cat > "$SUPERVISORD_CONF" <<EOF
[unix_http_server]
file=$SUPERVISORD_SOCK

[supervisord]
logfile=$LOG_DIR/supervisord.log
pidfile=$SUPERVISORD_PID
nodaemon=false

[rpcinterface:supervisor]
supervisor.rpcinterface_factory = supervisor.rpcinterface:make_main_rpcinterface

[supervisorctl]
serverurl=unix://$SUPERVISORD_SOCK

[program:frw]
command=$BUILD_DIR/${BIN[frw]} -n ${APP[frw]} -s $SESSION -x $OKS_CFG
directory=$INVOKE_DIR
autostart=false
autorestart=true
priority=10
stdout_logfile=$LOG_DIR/frw.log
redirect_stderr=true

[program:fo]
command=$BUILD_DIR/${BIN[fo]} -n ${APP[fo]} -s $SESSION -x $OKS_CFG
directory=$INVOKE_DIR
autostart=false
autorestart=true
priority=20
stdout_logfile=$LOG_DIR/fo.log
redirect_stderr=true

[program:trd]
command=$BUILD_DIR/${BIN[trd]} -n ${APP[trd]} -s $SESSION -x $OKS_CFG
directory=$INVOKE_DIR
autostart=false
autorestart=true
priority=30
stdout_logfile=$LOG_DIR/trd.log
redirect_stderr=true

[program:df]
command=$BUILD_DIR/${BIN[df]} -n ${APP[df]} -s $SESSION -x $OKS_CFG
directory=$INVOKE_DIR
autostart=false
autorestart=true
priority=40
stdout_logfile=$LOG_DIR/df.log
redirect_stderr=true
EOF
    echo "supervisord config written to $SUPERVISORD_CONF"
}

_supervisord_running() {
    [ -f "$SUPERVISORD_PID" ] && kill -0 "$(cat "$SUPERVISORD_PID")" 2>/dev/null
}

do_start_supervisord() {
    cd "$INVOKE_DIR" || { echo "Cannot cd to $INVOKE_DIR"; exit 1; }
    check_dirs "${START_ORDER[@]}" || { echo "Not started."; exit 1; }
    generate_supervisord_conf
    if ! _supervisord_running; then
        supervisord -c "$SUPERVISORD_CONF"
        sleep 1
    fi
    for key in "${START_ORDER[@]}"; do
        supervisorctl -c "$SUPERVISORD_CONF" start "$key"
        sleep 0.4
    done
}

do_stop_supervisord() {
    if ! _supervisord_running; then
        echo "supervisord is not running"
        return
    fi
    supervisorctl -c "$SUPERVISORD_CONF" stop all
    supervisorctl -c "$SUPERVISORD_CONF" shutdown
}

do_status_supervisord() {
    if ! _supervisord_running; then
        echo "supervisord is not running"
        return
    fi
    for k in "${START_ORDER[@]}"; do
        local hf; hf="$(host_file "$k")"
        local host="localhost"
        [ -f "$hf" ] && host=$(cat "$hf")
        local state
        state=$(supervisorctl -c "$SUPERVISORD_CONF" status "$k" 2>/dev/null | awk '{print $2}')
        printf "  %-8s %s (%s)  host=%s\n" "${state:-UNKNOWN}" "$k" "${BIN[$k]}" "$host"
    done
    print_df_settings
}

# --- supervise: auto-restart crashed apps ---

# timestamped log line, to stdout and supervise.log
sup_log() {
    local msg="$1"
    printf '[%s] %s\n' "$(date '+%Y-%m-%d %H:%M:%S')" "$msg" | tee -a "$SUPERVISE_LOG"
}

# archive previous supervise.log on each supervise invocation
rotate_supervise_log() {
    if [ -f "$SUPERVISE_LOG" ]; then
        local ts; ts="$(date +%Y%m%d_%H%M%S)"
        mv "$SUPERVISE_LOG" "$LOG_DIR/supervise_${ts}.log"
    fi
}

# parse --key=value flags for supervise; defaults watch every app in START_ORDER
parse_supervise_args() {
    local arg val k
    while [ $# -gt 0 ]; do
        arg="$1"
        case "$arg" in
            --apps=*)
                val="${arg#--apps=}"
                IFS=',' read -r -a _sup_apps <<< "$val"
                for k in "${_sup_apps[@]}"; do
                    local rk; rk="$(resolve_key "$k")"
                    if [ -z "$rk" ]; then
                        echo "supervise: unknown app '$k'" >&2; exit 1
                    fi
                    SUP_WATCH[$rk]=1
                done
                ;;
            --interval=*)       SUPERVISE_INTERVAL="${arg#--interval=}" ;;
            --max-restarts=*)   SUPERVISE_MAX_RESTARTS="${arg#--max-restarts=}" ;;
            --window=*)         SUPERVISE_WINDOW="${arg#--window=}" ;;
            --backoff-max=*)    SUPERVISE_BACKOFF_MAX="${arg#--backoff-max=}" ;;
            --healthy-after=*)  SUPERVISE_HEALTHY_AFTER="${arg#--healthy-after=}" ;;
            *)
                echo "supervise: unknown flag '$arg'" >&2
                exit 1
                ;;
        esac
        shift
    done
    # default: watch every app
    if [ ${#SUP_WATCH[@]} -eq 0 ]; then
        for k in "${START_ORDER[@]}"; do SUP_WATCH[$k]=1; done
    fi
}

# drop timestamps older than NOW - SUPERVISE_WINDOW from SUP_HISTORY[key]
prune_restart_history() {
    local key="$1" now="$2" cutoff t kept=""
    cutoff=$(( now - SUPERVISE_WINDOW ))
    for t in ${SUP_HISTORY[$key]:-}; do
        if [ "$t" -ge "$cutoff" ]; then
            kept+=" $t"
        fi
    done
    SUP_HISTORY[$key]="${kept# }"
}

restart_count() {
    local key="$1"
    # shellcheck disable=SC2086
    set -- ${SUP_HISTORY[$key]:-}
    echo $#
}

# 0=alive, 1=PID file present but process dead, 2=PID file absent (user-stopped)
app_pid_alive() {
    local key="$1" pf pid host
    pf="$(pid_file "$key")"; hf="$(host_file "$key")"
    [ -f "$pf" ] || return 2
    pid=$(cat "$pf" 2>/dev/null)
    host=""; [ -f "$hf" ] && host=$(cat "$hf")
    [ -n "$pid" ] && _remote_alive "$host" "$pid" && return 0
    return 1
}

should_restart_app() {
    local key="$1" now="$2"
    [ "${SUP_WATCH[$key]:-0}" = "1" ] || return 1
    [ -z "${SUP_FAILED[$key]:-}" ] || return 1
    app_pid_alive "$key"
    [ $? -eq 1 ] || return 1
    local last="${SUP_LAST_START[$key]:-0}"
    local cooldown="${SUP_BACKOFF[$key]:-1}"
    [ $(( now - last )) -ge "$cooldown" ] || return 1
    return 0
}

# reset backoff/history if the app has been up for SUPERVISE_HEALTHY_AFTER seconds
supervise_check_healthy() {
    local key="$1" now="$2"
    app_pid_alive "$key"; [ $? -eq 0 ] || return 0
    local last="${SUP_LAST_START[$key]:-0}"
    [ "$last" -gt 0 ] || return 0
    if [ $(( now - last )) -ge "$SUPERVISE_HEALTHY_AFTER" ] \
       && [ "${SUP_BACKOFF[$key]:-1}" -ne 1 -o -n "${SUP_HISTORY[$key]:-}" ]; then
        SUP_BACKOFF[$key]=1
        SUP_HISTORY[$key]=""
        sup_log "$key: healthy for ${SUPERVISE_HEALTHY_AFTER}s, backoff reset"
    fi
}

mark_app_failed() {
    local key="$1"
    SUP_FAILED[$key]=1
    sup_log "FAILED $key: exceeded $SUPERVISE_MAX_RESTARTS restarts in ${SUPERVISE_WINDOW}s; no longer watching"
}

supervise_restart_one() {
    local key="$1" now="$2"
    prune_restart_history "$key" "$now"
    local n; n=$(restart_count "$key")
    if [ "$n" -ge "$SUPERVISE_MAX_RESTARTS" ]; then
        mark_app_failed "$key"
        return
    fi
    local bk="${SUP_BACKOFF[$key]:-1}"
    SUP_HISTORY[$key]="${SUP_HISTORY[$key]:-} $now"
    sup_log "restart attempt $(( n + 1 ))/$SUPERVISE_MAX_RESTARTS for $key (backoff was ${bk}s)"
    if ! check_dirs "$key" >>"$SUPERVISE_LOG" 2>&1; then
        sup_log "$key not restarted: input/output directory missing (see above)"
        return
    fi
    start_one "$key"
    SUP_LAST_START[$key]="$now"
    local next=$(( bk * 2 ))
    [ "$next" -gt "$SUPERVISE_BACKOFF_MAX" ] && next="$SUPERVISE_BACKOFF_MAX"
    SUP_BACKOFF[$key]="$next"
}

# one pass over all watched apps
supervise_one_cycle() {
    local now="$1" k state rc
    for k in "${START_ORDER[@]}"; do
        [ "${SUP_WATCH[$k]:-0}" = "1" ] || continue
        [ -z "${SUP_FAILED[$k]:-}" ] || continue
        app_pid_alive "$k"; rc=$?
        case "$rc" in
            0) state="running" ;;
            1) state="dead"    ;;
            2) state="stopped" ;;
        esac
        if [ "${SUP_LAST_STATE[$k]:-}" != "$state" ]; then
            sup_log "$k: $state"
            SUP_LAST_STATE[$k]="$state"
        fi
        supervise_check_healthy "$k" "$now"
        if should_restart_app "$k" "$now"; then
            supervise_restart_one "$k" "$now"
        fi
    done
}

_cmd_supervise_inhouse() {
    parse_supervise_args "$@"
    mkdir -p "$LOG_DIR" "$PID_DIR"
    cd "$INVOKE_DIR" || { echo "Cannot cd to $INVOKE_DIR"; exit 1; }
    rotate_supervise_log
    echo "$$" > "$SUPERVISE_PID_FILE"
    local k
    for k in "${!SUP_WATCH[@]}"; do
        SUP_BACKOFF[$k]=1
        SUP_HISTORY[$k]=""
        SUP_LAST_START[$k]=0
        SUP_LAST_STATE[$k]=""
    done
    trap 'sup_log "supervisor exiting (apps left running)"; rm -f "$SUPERVISE_PID_FILE"; exit 0' INT TERM
    sup_log "supervisor started; watching=${!SUP_WATCH[*]} interval=${SUPERVISE_INTERVAL}s max=${SUPERVISE_MAX_RESTARTS}/${SUPERVISE_WINDOW}s backoff_cap=${SUPERVISE_BACKOFF_MAX}s healthy_after=${SUPERVISE_HEALTHY_AFTER}s"
    while true; do
        supervise_one_cycle "$(date +%s)"
        sleep "$SUPERVISE_INTERVAL"
    done
}

do_stop_supervise() {
    if _supervisord_running; then
        supervisorctl -c "$SUPERVISORD_CONF" stop all
        supervisorctl -c "$SUPERVISORD_CONF" shutdown
        echo "supervisord stopped"
    elif [ -f "$SUPERVISE_PID_FILE" ]; then
        local pid; pid=$(cat "$SUPERVISE_PID_FILE")
        if kill -0 "$pid" 2>/dev/null; then
            kill -TERM "$pid"
            echo "supervise watchdog (PID $pid) stopped"
        else
            echo "supervise watchdog not running (stale PID file)"
        fi
        rm -f "$SUPERVISE_PID_FILE"
    else
        echo "no supervise watchdog running"
    fi
}

cmd_supervise() {
    if [ "$USE_SUPERVISORD" -eq 1 ]; then
        cd "$INVOKE_DIR" || { echo "Cannot cd to $INVOKE_DIR"; exit 1; }
        for key in "${START_ORDER[@]}"; do
            local rhost; rhost=$(get_app_host "$key")
            if ! _is_local "$rhost"; then
                echo "WARNING: supervisord cannot manage remote apps ($key on $rhost)."
                echo "  For multi-host deployments use: dfcontrol.sh supervise (in-house mode)"
            fi
        done
        generate_supervisord_conf
        if ! _supervisord_running; then
            supervisord -c "$SUPERVISORD_CONF"
            sleep 1   # wait for daemon socket to be ready
        fi
        for key in "${START_ORDER[@]}"; do
            local host; host=$(get_app_host "$key")
            stop_one "$key"   # hand over: stop direct instance if running
            supervisorctl -c "$SUPERVISORD_CONF" start "$key"
            echo "$host" > "$(host_file "$key")"
            sleep 0.4
        done
        echo "supervisord managing apps. Use: supervisorctl -c $SUPERVISORD_CONF status"
    else
        _cmd_supervise_inhouse "$@"
    fi
}

# --- main ---
# -f / --force (anywhere on the line): start even if input/output dir is missing.
FORCE=0
_args=()
for _a in "$@"; do
    case "$_a" in
        -f|--force) FORCE=1 ;;
        *) _args+=("$_a") ;;
    esac
done
set -- "${_args[@]}"
unset _a _args
cmd="${1:-}"
shift || true

# supervise uses --key=value flags, not bare app names; bypass the resolve loop
if [ "$cmd" = "supervise" ]; then
    if [ "${1:-}" = "stop" ]; then
        do_stop_supervise
    else
        cmd_supervise "$@"
    fi
    exit 0
fi

# Resolve any extra args to internal keys
resolved_keys=()
for arg in "$@"; do
    k=$(resolve_key "$arg")
    if [ -z "$k" ]; then
        echo "Unknown app '$arg'. Valid: frw fo trd df (or full names)."
        exit 1
    fi
    resolved_keys+=("$k")
done

case "$cmd" in
    start)        do_start "${resolved_keys[@]}" ;;
    stop|kill)
        if _supervisord_running; then do_stop_supervisord
        else do_stop "${resolved_keys[@]}"; fi ;;
    restart)
        if _supervisord_running; then
            supervisorctl -c "$SUPERVISORD_CONF" restart all
        else do_stop "${resolved_keys[@]}"; sleep 1; do_start "${resolved_keys[@]}"; fi ;;
    status)
        if _supervisord_running; then do_status_supervisord
        else do_status; fi ;;
    log)          do_log "${resolved_keys[@]}" ;;
    build)        do_build ;;
    monitor)      do_monitor ;;
    *)
        awk 'NR==1{next} !/^#/{exit} {sub(/^# ?/,""); print}' \
            "${BASH_SOURCE[0]}"
        exit 1
        ;;
esac
