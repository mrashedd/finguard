import pandas as pd
from numpy import nan
from dotenv import load_dotenv
import os
load_dotenv()
project_root = os.getenv('project_root')
data = pd.read_csv(project_root +'/Datasets/transactions.csv',nrows=10000)

json_data = (
    data
    .replace({pd.NA: None})
    .replace({nan: None})
    .to_dict(orient="records")
)