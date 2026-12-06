"""Подготовка среза реального датасета для потокового стенда.

Источник: eCommerce behavior data from multi category store (REES46 / Kaggle,
https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store).
Локально используется parquet-шард публичного зеркала на Hugging Face
(kevykibbz/ecommerce-behavior-data-from-multi-category-store_oct-nov_2019) —
те же данные, другой формат.

Результат: data/events_sample.csv — N событий, отсортированных по времени,
колонки: event_time_ms, event_type, price, user_id.

Запуск (из корня репозитория):
    python data/prepare_dataset.py [N]   # по умолчанию 500000
"""

import os
import sys

import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
SRC = os.path.join(HERE, "0000.parquet")
DST = os.path.join(HERE, "events_sample.csv")


def main(n_rows: int = 500_000) -> None:
    df = pd.read_parquet(SRC)
    print(f"[prep] исходный шард: {len(df)} событий, "
          f"{df['event_time'].min()} .. {df['event_time'].max()}")

    # время -> мс с epoch, фильтр мусора, сортировка по времени
    ts = pd.to_datetime(df["event_time"], utc=True).astype("int64") // 10**6
    out = pd.DataFrame({
        "event_time_ms": ts,
        "event_type": df["event_type"],
        "price": df["price"].astype("float64"),
        "user_id": df["user_id"].astype("int64"),
    })
    out = out[(out["price"] > 0)].sort_values("event_time_ms").head(n_rows)
    out.to_csv(DST, index=False)

    span_h = (out["event_time_ms"].iloc[-1] - out["event_time_ms"].iloc[0]) / 3_600_000
    print(f"[prep] срез: {len(out)} событий за {span_h:.2f} ч, "
          f"users={out['user_id'].nunique()}, "
          f"purchase={int((out['event_type'] == 'purchase').sum())}")
    print(f"[prep] сохранено в {DST} "
          f"({os.path.getsize(DST) / 1e6:.1f} МБ)")


if __name__ == "__main__":
    main(int(sys.argv[1]) if len(sys.argv) > 1 else 500_000)
