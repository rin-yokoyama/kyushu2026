RUNFILES=(1060, 1062, 1063)

for file in "${RUNFILES[@]}" ; do
    echo "[ Sorting data for run_number ${file}...]"
    echo "[ ...   for Si (2 PAD & 4 YY1) using Si_check.ipynb code...]"
    echo "[ ... & for CsI(Tl) (18 det) using CsI_check.ipynb]"
    ./scan_data_online.sh ${file}
done
