from pandas import read_csv,NA
from numpy import nan

data = read_csv("/Volumes/finguard/bronze/source_data/transactions_data.csv")

json_data = (
    data
    .replace({NA: None})
    .replace({nan: None})
    .to_dict(orient="records")
)