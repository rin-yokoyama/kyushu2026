import pandas as pd
import numpy as np
from scipy.optimize import curve_fit
from scipy.special import erf
from pyspark.sql.functions import pandas_udf
from pyspark.sql.types import DoubleType, StructType, StructField

RISETIME=30
DECAYTIME=1250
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
        toffset = np.argmax(y) - HALF_RISETIME
        if toffset < 50 or toffset > 400:
            toffset = 100
        try:
            popt, _ = curve_fit(
                model, x, y,
                #p0=[y.max(), TOFFSET, DECAYTIME],
                p0=[y.max(), toffset, DECAYTIME],
                bounds=([1e-6, 0, 1e-6], [np.inf,np.inf,np.inf])
            )
            return [float(popt[0]), float(popt[1]), float(popt[2])]
        except RuntimeError:
            # Fit failed
            return [0.0,0.0,0.0]
    # UDFとしてはamplitude, t0, decayの3パラメータのStructureを返す。
    return pd.DataFrame(wave.apply(fit_wave).tolist(), columns=["amplitude","t0","decay"])
