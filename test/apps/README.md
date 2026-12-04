# looking for signals HDF5 on np04-02 /data0, /data1, /data2
for h5file in `ls /data2/*.hdf5`; do     echo $h5file; python3 scan_np04_detect_signals.py $h5file|tee>>t1.txt;done

# Estimate the raw data processing rate from test/apps
python3 phase_timing.py --logdir logs

