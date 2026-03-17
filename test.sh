#!/bin/bash

ANALYSIS_FILE_PATH=/home/kyushu2026/minis02/analysis
RAWDATA_FILE_PATH=/home/kyushu2026/minis02/rawdata
#ridf_to_parquet.py ${RAWDATA_FILE_PATH}/run${1}.ridf ${ANALYSIS_FILE_PATH}/run${1}.parquet #--max-blocks 100000
#ridf_parquet_processor.py ${ANALYSIS_FILE_PATH}/run${1}.parquet ${ANALYSIS_FILE_PATH}/run${1}_segdata.parquet
#python si_processor.py ${ANALYSIS_FILE_PATH}/run${1}_segdata.parquet --output-file ${ANALYSIS_FILE_PATH}/run${1}_si.parquet --gpu

mira_to_parquet.py ${RAWDATA_FILE_PATH}/run${1}_105.dat ${ANALYSIS_FILE_PATH}/run${1}_105.parquet
#mira_to_parquet.py ${RAWDATA_FILE_PATH}/run${1}.dat ${ANALYSIS_FILE_PATH}/run${1}_test.parquet
mira_to_parquet.py ${RAWDATA_FILE_PATH}/run${1}_107.dat ${ANALYSIS_FILE_PATH}/run${1}_107.parquet

python csi_processor.py ${ANALYSIS_FILE_PATH}/run${1}_105.parquet --input-file2 ${ANALYSIS_FILE_PATH}/run${1}_107.parquet --output-file ${ANALYSIS_FILE_PATH}/run${1}_csi_decoded.parquet --decode-only --output-waveform --trace-filter #--fit-waveform #--output-waveform
#python csi_processor.py ${ANALYSIS_FILE_PATH}/run${1}.parquet --output-file ${ANALYSIS_FILE_PATH}/run${1}_csi.parquet --output-waveform #--fit-waveform
#python merge_data.py ${ANALYSIS_FILE_PATH}/run${1}_si.parquet ${ANALYSIS_FILE_PATH}/run${1}_csi.parquet --output-file ${ANALYSIS_FILE_PATH}/run${1}_merged.parquet
#python csi_processor.py ${ANALYSIS_FILE_PATH}/run${1}_test.parquet --output-file ${ANALYSIS_FILE_PATH}/run${1}_csi_test.parquet --output-waveform --fit-waveform --gpu
