"""批次查詢成本的查詢邏輯，由 app.py（網頁）與 api.py（給其他專案使用）共用"""
import json
import re
import sqlite3

import pandas as pd

DB_PATH = "database.db"


def get_db_connection():
    """取得唯讀的資料庫連線（上傳資料寫入中時最多等待 60 秒）"""
    conn = sqlite3.connect(f"file:{DB_PATH}?mode=ro", uri=True, timeout=60)
    conn.row_factory = sqlite3.Row
    return conn


def table_exists(table_name: str) -> bool:
    """檢查 table 是否存在"""
    conn = get_db_connection()
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table_name,)
    ).fetchone()
    conn.close()
    return row is not None


# 資料庫中部分料號前後帶有空白、Tab 或換行，比對前先去除（SQL TRIM 的字元參數）
SQL_WHITESPACE = "' ' || char(9, 10, 13, 160)"


def get_known_parts(key_col: str) -> set:
    """取得資料庫中所有不重複的 ODM_PN 或 MPN"""
    if key_col not in ("ODM_PN", "MPN"):
        raise ValueError(f"不支援的查詢欄位：{key_col}")
    if not table_exists("EE_BOM"):
        return set()
    conn = get_db_connection()
    rows = conn.execute(
        f"SELECT DISTINCT TRIM({key_col}, {SQL_WHITESPACE}) FROM EE_BOM WHERE {key_col} IS NOT NULL"
    ).fetchall()
    conn.close()
    return {row[0] for row in rows}


def split_by_known_parts(text: str, separators: str, known: set) -> list:
    """
    以 separators（regex 字元集）切開文字，但保留資料庫中存在的完整料號
    例如 "BAT54SW/G/ABC" 在 "BAT54SW/G" 存在時，切成 ["BAT54SW/G", "ABC"]
    """
    # 奇數位置為分隔符號，偶數位置為內容
    tokens = re.split(f"([{separators}])", text)
    parts = []
    i = 0
    while i < len(tokens):
        # 由長到短找出存在的料號；料號內的分隔符號很少，最多合併 8 段
        for end in range(min(len(tokens), i + 15), i + 1, -2):
            candidate = "".join(tokens[i:end]).strip()
            if candidate in known:
                parts.append(candidate)
                i = end + 1
                break
        else:
            if tokens[i].strip():
                parts.append(tokens[i].strip())
            i += 2
    return parts


def parse_part_numbers(text: str, key_col: str) -> list:
    """
    解析使用者輸入的料號清單，去除重複並保留輸入順序
    - 換行、Tab、\\ ; | 與全形符號：一律切開（料號中不會出現）
    - / 與 ,：切開，但資料庫中存在的完整料號會保留（部分料號本身含有這些符號）
    - 空格：只有切開後每一段都是存在的料號時才切開
    """
    # 去除零寬字元，以及從 Excel 複製多行儲存格時帶入的雙引號
    text = re.sub('[\u200b\ufeff"]', "", text)
    chunks = [c.strip() for c in re.split(r"[\r\n\v\f\t\\;|、，；／＼｜]", text) if c.strip()]

    # 只有需要判斷時才查詢資料庫
    known = get_known_parts(key_col) if any(re.search(r"[/,\s]", c) for c in chunks) else set()

    parts = []
    for chunk in chunks:
        # 所有分隔符號一起切，若每一段都是存在的料號就直接採用
        whole = split_by_known_parts(chunk, r"/,\s", known)
        if all(p in known for p in whole):
            parts.extend(whole)
            continue
        for part in split_by_known_parts(chunk, "/,", known):
            by_space = split_by_known_parts(part, r"\s", known)
            parts.extend(by_space if all(p in known for p in by_space) else [part])
    return list(dict.fromkeys(parts))


def query_latest_cost(key_col: str, keys: list) -> pd.DataFrame:
    """
    批次查詢最新 Blended Unit Cost，每個 key 回傳一筆，順序與輸入相同
    - 先取最新 Quarter，同一 Quarter 有多筆時取金額最大（沒有成本的資料排最後）
    - Dell Program 為該 key 在所有 Quarter 出現過的 Project_Name
    - EM_DM 為該 key 在輸出 Quarter 的值，同時有多種時以逗號合併
    - Multi-source：在任一 Quarter 符合以下其中一項時為 "Y"
      1. 該 key 有沒有成本的資料（本身是替代料）。替代料通常仍有 Blended Unit Cost，
         但不計入成本（EXT_COST 為 0 或空白），因此以 EXT_COST 判斷
      2. 該 key 所在的 BOM 項目有其他沒有成本的料號（本身是主料，但有替代料）
    key_col: "ODM_PN" 或 "MPN"
    """
    output_cols = ["ODM_PN", "MPN", "Quarter", "Blended Unit Cost", "Dell Program", "Multi-source", "EM_DM"]
    if key_col not in ("ODM_PN", "MPN"):
        raise ValueError(f"不支援的查詢欄位：{key_col}")
    if not keys or not table_exists("EE_BOM"):
        return pd.DataFrame(columns=output_cols)

    no_cost = "(COALESCE(EXT_COST, 0) = 0 OR BLENDED_UNIT_COST IS NULL)"
    conn = get_db_connection()
    df = pd.read_sql(
        f"""
        SELECT DISTINCT
            TRIM(ODM_PN, {SQL_WHITESPACE}) AS ODM_PN,
            TRIM(MPN, {SQL_WHITESPACE}) AS MPN,
            Quarter,
            BLENDED_UNIT_COST AS "Blended Unit Cost",
            Project_Name,
            EM_DM,
            {no_cost} AS _has_no_cost
        FROM EE_BOM
        WHERE TRIM({key_col}, {SQL_WHITESPACE}) IN (SELECT value FROM json_each(?))
        """,
        conn,
        params=[json.dumps(keys)],
    )
    if df.empty:
        conn.close()
        return pd.DataFrame(columns=output_cols)

    # 本身有沒有成本資料的 key 已確定是 multi-source，其餘再檢查同一 BOM 項目是否有替代料
    multi_source = set(df.loc[df["_has_no_cost"] == 1, key_col])
    remaining = [key for key in df[key_col].unique() if key not in multi_source]
    if remaining:
        # CROSS JOIN 固定由 EE_BOM 掃描一次、再查 items，避免對每個項目重複掃描整張表
        rows = conn.execute(
            f"""
            WITH items AS MATERIALIZED (
                SELECT DISTINCT
                    TRIM({key_col}, {SQL_WHITESPACE}) AS item_key,
                    File_Name AS f, PARENT_DPN AS p, REV AS r, ITEM_NUMBER AS i
                FROM EE_BOM
                WHERE TRIM({key_col}, {SQL_WHITESPACE}) IN (SELECT value FROM json_each(?))
            )
            SELECT DISTINCT item_key
            FROM EE_BOM CROSS JOIN items
                ON i = ITEM_NUMBER AND p = PARENT_DPN AND f = File_Name AND r IS REV
            WHERE {no_cost} AND ODM_PN IS NOT NULL
            """,
            [json.dumps(remaining)],
        ).fetchall()
        multi_source.update(row[0] for row in rows)
    conn.close()

    programs = df.groupby(key_col)["Project_Name"].agg(
        lambda names: ", ".join(sorted(names.dropna().unique()))
    )

    df["Blended Unit Cost"] = pd.to_numeric(df["Blended Unit Cost"], errors="coerce")
    df["_no_cost"] = df["Blended Unit Cost"].isna()
    # 最後以 ODM_PN、MPN 排序，讓金額相同時的結果固定
    latest = df.sort_values(
        ["_no_cost", "Quarter", "Blended Unit Cost", "ODM_PN", "MPN"],
        ascending=[True, False, False, True, True],
    ).drop_duplicates(subset=key_col)
    latest["Dell Program"] = latest[key_col].map(programs)
    latest["Multi-source"] = latest[key_col].map(lambda key: "Y" if key in multi_source else "")

    em_dm = df.dropna(subset=["EM_DM"]).groupby([key_col, "Quarter"])["EM_DM"].agg(
        lambda values: ", ".join(sorted(values.unique()))
    ).to_dict()
    latest["EM_DM"] = [em_dm.get(pair, "") for pair in zip(latest[key_col], latest["Quarter"])]

    order = {key: i for i, key in enumerate(keys)}
    latest = latest.sort_values(key_col, key=lambda col: col.map(order))
    return latest[output_cols].reset_index(drop=True)
