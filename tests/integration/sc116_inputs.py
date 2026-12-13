"""在专用 C1 网络采集四份现场，再为单因素反例建立独立 Runtime ID。"""

import json

from control import run
from fixture import OUTPUT, connect, new_id, save, setup


def main():
    setup("sc116")
    for label, scenario in (
        ("B01", "normal"),
        ("B02-fail", "fail"),
        ("B02-stop", "stop"),
        ("B02-no-receipt", "no_receipt"),
    ):
        run(label, scenario)

    inputs = json.loads((OUTPUT / "inputs.json").read_text())
    good = json.loads((OUTPUT / "B01.json").read_text())
    stopped = json.loads((OUTPUT / "B02-stop.json").read_text())
    # 以下只复制到新身份，不改原采集结果。超时反例固定在实测 P05 未提交的界线上。
    variants = {
        "wrong_key": inputs["negative_id"],
        "wrong_price": new_id(),
        "missing_receipt": new_id(),
        "timeout": new_id(),
    }
    with connect() as db, db.cursor() as cur:
        for name, run_id in variants.items():
            rows = stopped["stop"]["before"]["rows"] if name == "timeout" else good["db"]["rows"]
            if name == "wrong_key":
                rows = inputs["negative"]["rows"]  # setup 已写入 P11 替换 P10 的对照组
            else:
                cur.executemany(
                    "INSERT INTO products VALUES (%s,%s,%s)",
                    [
                        (run_id, key, 999 if name == "wrong_price" and key == "P05" else price)
                        for key, price in rows
                    ],
                )
            for key, _ in rows:
                if name == "missing_receipt" and key == "P05":
                    continue
                cur.execute(
                    "INSERT INTO strider_sink_receipts "
                    "(run_id,request_id,item_key,pipeline_name,fencing_token,created_at) "
                    "SELECT %s,%s,item_key,pipeline_name,fencing_token,created_at "
                    "FROM strider_sink_receipts WHERE run_id=%s AND request_id=%s",
                    (run_id, key, good["runtime_run_id"], "P10" if key == "P11" else key),
                )
                assert cur.rowcount == 1
    save("fixed_ids", variants)


if __name__ == "__main__":
    main()
