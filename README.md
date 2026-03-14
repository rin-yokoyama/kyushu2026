# Analysis directory for Kyushu2026 experiment
After login, run following to setup environment
```
conda activate spark-oedo
```
## To scan files
Run scan.sh with runnumber as an argument
```
./scan.sh XXXX
```
It runs ridf_to_parquet.py, ridf_parquet_processor.py, mira_to_parquet.py, si_processor.py, csi_processor.py and merge_data.py at a time for a run specifiec by a 4-digit runnumber.
## To run notebooks
Launch jupyter notebook (with nice command to set the priority lower)
```
nice -n 10 jupyter notebook
```

## python files
Each script has `--help` argument available for usage.
- waveform_fitter.py:
  pandas udf for waveform fitting. Called in csi_processor with --fit-waveform option. Not for direct call.
- si_processor.py:
  A script to process mpv data
- csi_processor.py:
  A script to process two mira data <br>
  options:<br>
  `--fit-waveform`: perform waveform fitting with `fit_params` column in the output <br>
  `--output-waveform`: with this flag, output parquet contains a column named `wavefrom_b` as the baseline subtracted waveform
- merge_data.py:
  Merge Si and CsI data
