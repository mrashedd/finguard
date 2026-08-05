from pandas import read_csv,NA
from numpy import nan

data = read_csv(r"Datasets\transactions.csv",nrows=10000)

json_data = (
    data
    .replace({NA: None})
    .replace({nan: None})
    .to_dict(orient="records")
)