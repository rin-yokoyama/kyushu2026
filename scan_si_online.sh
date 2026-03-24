#!/bin/bash

ANALYSIS_FILE_PATH_SI=/home/kyushu2026/notebooks/online
RAWDATA_FILE_PATH_SI=/home/kyushu2026/minis02/rawdata

#ANALYSIS_FILE_PATH_CSI=/home/kyushu2026/minis02/analysis
#RAWDATA_FILE_PATH_CSI=/home/kyushu2026/minis02/rawdata

#### rsync file ####
rsync -avP ${RAWDATA_FILE_PATH_SI}/run${1}.ridf ${ANALYSIS_FILE_PATH_SI}/run${1}.ridf
#rsync -avP ${RAWDATA_FILE_PATH_CSI}/run${1}_105.dat ${ANALYSIS_FILE_PATH_CSI}/run${1}_105.dat
#rsync -avP ${RAWDATA_FILE_PATH_CSI}/run${1}_107.dat ${ANALYSIS_FILE_PATH_CSI}/run${1}_107.dat

#### Si (MPV) data scan #####
ridf_to_parquet.py ${ANALYSIS_FILE_PATH_SI}/run${1}.ridf ${ANALYSIS_FILE_PATH_SI}/run${1}.parquet #--max-blocks 100000
ridf_parquet_processor.py ${ANALYSIS_FILE_PATH_SI}/run${1}.parquet ${ANALYSIS_FILE_PATH_SI}/run${1}_segdata.parquet
python si_processor.py ${ANALYSIS_FILE_PATH_SI}/run${1}_segdata.parquet --output-file ${ANALYSIS_FILE_PATH_SI}/run${1}_si.parquet --gpu

#### CsI (MIRA) data scan #####
#mira_to_parquet.py ${ANALYSIS_FILE_PATH_CSI}/run${1}_105.dat ${ANALYSIS_FILE_PATH_CSI}/run${1}_105.parquet
#mira_to_parquet.py ${ANALYSIS_FILE_PATH_CSI}/run${1}_107.dat ${ANALYSIS_FILE_PATH_CSI}/run${1}_107.parquet
##mira_to_parquet.py ${RAWDATA_FILE_PATH}/run${1}.dat ${ANALYSIS_FILE_PATH}/run${1}.parquet

#python csi_processor.py ${ANALYSIS_FILE_PATH_CSI}/run${1}_105.parquet --input-file2 ${ANALYSIS_FILE_PATH_CSI}/run${1}_107.parquet --output-file ${ANALYSIS_FILE_PATH_CSI}/run${1}_csi.parquet  --output-waveform --trace-filter --fit-waveform
#python csi_processor.py ${ANALYSIS_FILE_PATH}/run${1}.parquet --output-file ${ANALYSIS_FILE_PATH}/run${1}_csi.parquet --output-waveform #--fit-waveform
##python csi_processor.py ${ANALYSIS_FILE_PATH}/run${1}.parquet --output-file ${ANALYSIS_FILE_PATH}/run${1}_csi.parquet --output-waveform --gpu --fit-waveform

#### Merge two data streams #####
#python merge_data.py ${ANALYSIS_FILE_PATH}/run${1}_si.parquet ${ANALYSIS_FILE_PATH}/run${1}_csi.parquet --output-file ${ANALYSIS_FILE_PATH}/run${1}_merged.parquet --gpu
