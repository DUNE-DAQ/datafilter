import h5py
from pathlib import Path

import integrationtest.data_classes as data_classes
import integrationtest.log_file_checks as log_file_checks
import integrationtest.utility_functions as utility_functions

pytest_plugins = "integrationtest.integrationtest_drunc"

run_duration = 20
expected_records = 10

conf_dict = data_classes.integtest_params_for_predefined_dunedaq_config()
conf_dict.predefined_config_db = str(Path(__file__).resolve().parents[1] / "config/datafilter/example-config.data.xml")
conf_dict.config_session_name = "datafilter-session"
conf_dict.op_env = "integtest"
confgen_arguments = {"SimpleFilter": conf_dict}

dunerc_command_list = (
    "boot conf start --run-number 101 wait 1 enable-triggers wait".split()
    + [str(run_duration)]
    + "disable-triggers drain-dataflow stop-trigger-sources stop scrap terminate".split()
)


def test_dunerc_success(run_dunerc, caplog):
    utility_functions.basic_checks(run_dunerc, caplog, print_test_name=False)


def test_log_files(run_dunerc):
    for application in ("datafilter", "filterorchestrator", "filterresultwriter", "trdispatcher"):
        assert any(
            f"{run_dunerc.daq_session_name}_{application}" in str(path)
            for path in run_dunerc.log_files
        ), f"No log for {application}"
    assert log_file_checks.logs_are_error_free(
        run_dunerc.log_files, True, True, {}, verbosity_helper=run_dunerc.verbosity_helper
    )


def test_filtered_records(run_dunerc):
    files = list(run_dunerc.run_dir.glob("datafilter*.hdf5"))
    assert files, "No filtered HDF5 files were produced"
    records = 0
    for path in files:
        with h5py.File(path, "r") as data_file:
            records += sum(name.startswith("TriggerRecord") for name in data_file)
    assert records == expected_records
