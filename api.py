"""
內部查詢 API，讓其他專案（例如 inventory-adjustment）使用批次查詢成本
沒有登入驗證，只供 Docker 內部網路使用，請勿對外開放 port
"""
from typing import Literal

import pandas as pd
from fastapi import FastAPI
from pydantic import BaseModel

from cost_query import query_latest_cost

app = FastAPI(title="BOM Cost API")


class LatestCostRequest(BaseModel):
    key: Literal["ODM_PN", "MPN"] = "ODM_PN"
    parts: list[str]


@app.post("/latest-cost")
def latest_cost(req: LatestCostRequest) -> list[dict]:
    """每個查到的料號回傳一筆，欄位與網頁輸出相同；查不到的料號不會出現在結果中"""
    parts = list(dict.fromkeys(p.strip() for p in req.parts if p.strip()))
    df = query_latest_cost(req.key, parts).astype(object)
    return df.where(pd.notna(df), None).to_dict("records")
