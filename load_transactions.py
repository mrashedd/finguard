from pandas import DataFrame as df, read_csv,NA
from numpy import nan

data = read_csv("D:\\Transactions Dataset\\archive\\transactions_data.csv")

json_data = (
    data.head(10)
    .replace({NA: None})
    .replace({nan: None})
    .to_dict(orient="records")
)

