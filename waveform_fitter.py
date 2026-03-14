import pandas as pd
import numpy as np
from scipy.optimize import curve_fit
from scipy.special import erf
from pyspark.sql.functions import pandas_udf
from pyspark.sql.types import DoubleType, StructType, StructField

RISETIME=30
DECAYTIME=12500
#TOFFSET=725 #Fixed offset
HALF_RISETIME=RISETIME/2

# Fit 関数の定義
def model(x, A, t0, d):
    return A * (1+erf((x-t0)/RISETIME))*0.5*np.exp(-(x-t0)/d)
    
# 返り値のデータフレームのSchema
schema = StructType([
    StructField("amplitude", DoubleType()),
    StructField("t0", DoubleType()),
    StructField("decay", DoubleType()),
])

# Scipy curve_fitをするUDFの定義
@pandas_udf(schema)
def fit_waveforms(wave: pd.Series) -> pd.DataFrame:
    # 通常のfitを行う関数。 引数yはアレイを仮定
    def fit_wave(y):
        y = np.asarray(y, dtype=float)
        x = np.arange(len(y), dtype=float)
        popt, _ = curve_fit(
            model, x, y,
            #p0=[y.max(), TOFFSET, DECAYTIME],
            p0=[y.max(), np.argmax(y) - HALF_RISETIME, DECAYTIME],
            bounds=([1e-6, 0, 1e-6], [np.inf,np.inf,np.inf])
        )
        return [float(popt[0]), float(popt[1]), float(popt[2])]
    # UDFとしてはamplitude, t0, decayの3パラメータのStructureを返す。
    return pd.DataFrame(wave.apply(fit_wave).tolist(), columns=["amplitude","t0","decay"])
