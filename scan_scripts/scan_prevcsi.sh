#!/bin/bash

ANALYSIS_FILE_PATH=/home/kyushu2026/minis02/analysis
RAWDATA_FILE_PATH=/home/kyushu2026/minis02/rawdata

#### CsI (MIRA) data scan #####
mira_to_parquet.py ${RAWDATA_FILE_PATH}/run${1}_105.dat ${ANALYSIS_FILE_PATH}/run${1}_105.parquet
mira_to_parquet.py ${RAWDATA_FILE_PATH}/run${1}_107.dat ${ANALYSIS_FILE_PATH}/run${1}_107.parquet

python csi_processor.py ${ANALYSIS_FILE_PATH}/run${2}_105.parquet --input-file2 ${ANALYSIS_FILE_PATH}/run${2}_107.parquet --output-file ${ANALYSIS_FILE_PATH}/run${2}_csi.parquet  --output-waveform --trace-filter --fit-waveform

#### Merge two data streams #####
python merge_data.py ${ANALYSIS_FILE_PATH}/run${2}_si.parquet ${ANALYSIS_FILE_PATH}/run${2}_csi.parquet --output-file ${ANALYSIS_FILE_PATH}/run${2}_merged.parquet --gpu
