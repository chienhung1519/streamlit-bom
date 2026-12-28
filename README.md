# Bill of Materials (BOM) made by Streamlit

## 專案結構

```
bom_manager/
├── app.py              # Streamlit 主程式
├── cost_query.py       # 批次查詢成本的查詢邏輯
├── api.py              # 給其他專案使用的查詢 API
├── requirements.txt    # 依賴套件
├── database.db         # (執行後自動產生)
└── metadata.json       # (執行後自動產生)
```

## 執行方式

```bash
# 1. 安裝依賴
pip install -r requirements.txt

# 2. 啟動應用程式
streamlit run app.py
```

## 功能摘要

### 上傳資料

* 上傳 `.xlsx` 檔案
* 自動從檔名第 3 個底線區段解析 `Project_Name`
* 讀取 `EE_BOM` 和 `Cost_Adder_Logistic` 兩個 Sheet
* 自動去重（所有欄位相同才視為重複）
* 顯示新增/重複筆數統計

### 產生報表

* 選擇 Table 後動態載入篩選條件
* 多選篩選（欄位內 OR、欄位間 AND）
* 預覽前 100 筆資料
* 下載完整 Excel 報表

### 批次查詢成本

* 以 `ODM_PN`（預設）或 `MPN` 查詢，多行輸入，每行一個，同一行也可用 `/` `\` `,` `;` `|`、Tab 或空格分隔（資料庫中存在的完整料號不會被切開）
* 每個料號輸出一筆：先取最新 Quarter，再取 Blended Unit Cost 最大者
* `Dell Program` 為該料號在所有 Quarter 出現過的 `Project_Name`，以逗號合併
* `Multi-source` 為 `Y` 表示該料號在任一 Quarter 是替代料（沒有成本：`EXT_COST` 為 0 或空白，或 `BLENDED_UNIT_COST` 空白），或同一個 BOM 項目裡有其他替代料
* `EM_DM` 為該料號在輸出 Quarter 的值，同時有多種時以逗號合併
* 下載 Excel 報表，找不到的料號列在第二個頁籤 `Not_Found`


### 查詢 API（給其他專案使用）

* `POST /latest-cost`，內容為 `{"key": "ODM_PN", "parts": ["料號1", "料號2"]}`，回傳欄位與批次查詢成本相同
* Docker 中由 `bom-api` 容器提供，只有 `bom-net` 網路內的容器可用 `http://bom-api:8000` 連線
* 本機執行：`uvicorn api:app --port 8000`

## 補充說明

* 資料庫：使用 SQLite，檔案會自動產生在同目錄下
* **Metadata** 排序：每次上傳後重新掃描，unique values 按 `created_at` 由新到舊排序
* 欄位保留：Excel 原始欄位全部保留，額外加入 Project_Name 和 `created_at`