import pandas as pd
from numpy import nan
data = pd.read_csv(r"Datasets\transactions.csv",nrows=10000)

json_data = (
    data
    .replace({pd.NA: None})
    .replace({nan: None})
    .to_dict(orient="records")
)