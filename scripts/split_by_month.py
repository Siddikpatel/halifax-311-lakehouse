import pandas as pd
from pathlib import Path

src = "../Cityworks_Service_Requests.csv"
out = Path("monthly")
out.mkdir(exist_ok=True)

df = pd.read_csv(src, dtype=str)

DATE_COL = "DATE_INITIATED"

dates = pd.to_datetime(df[DATE_COL], format='mixed')

df["_month"] = dates.dt.strftime("%Y_%m")

for month, chunk in df.dropna(subset=["_month"]).groupby("_month"):
    chunk.drop(columns="_month").to_csv(out / f"requests_{month}.csv", index=False)
