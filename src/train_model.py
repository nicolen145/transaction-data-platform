"""Train an XGBoost model to predict transaction decline risk."""

import json
import os

import pandas as pd
import psycopg2
from sklearn.metrics import average_precision_score, precision_score, recall_score
from sklearn.model_selection import train_test_split
from xgboost import XGBClassifier

conn = psycopg2.connect(
    host=os.environ.get("DB_HOST", "localhost"),
    port=5432,
    dbname="transactions",
    user="nicole",
    password=os.environ.get("DB_PASSWORD", "local_dev_only"),
)
df = pd.read_sql("SELECT * FROM gold.transaction_features", conn)
df["transaction_ts"] = pd.to_datetime(df["transaction_ts"])
df = df[df["transaction_ts"] >= "2026-12-28"]
conn.close()

# customer_decline_rate is excluded on purpose: it is computed over all
# transactions including the one being predicted, which would leak the label.
feature_cols = [
    "amount",
    "txn_hour",
    "day_of_week",
    "is_weekend",
    "customer_txn_count",
    "customer_avg_amount",
]
X = pd.get_dummies(df[feature_cols + ["category", "segment"]],
                   columns=["category", "segment"], dtype=float)
y = df["is_declined"]

X_train, X_test, y_train, y_test = train_test_split(
    X, y, test_size=0.25, random_state=42, stratify=y
)

model = XGBClassifier(
    n_estimators=200, max_depth=4, learning_rate=0.05,
    eval_metric="logloss", random_state=42,
)
model.fit(X_train, y_train)

proba = model.predict_proba(X_test)[:, 1]
pred = (proba >= 0.5).astype(int)
print(f"Test rows: {len(y_test)}, decline rate: {y_test.mean():.2%}")
print(f"PR-AUC:    {average_precision_score(y_test, proba):.3f}")
print(f"Precision: {precision_score(y_test, pred, zero_division=0):.3f}")
print(f"Recall:    {recall_score(y_test, pred, zero_division=0):.3f}")

os.makedirs("models_ml", exist_ok=True)
model.save_model("models_ml/decline_model.json")
with open("models_ml/feature_columns.json", "w") as f:
    json.dump(list(X.columns), f)
print("Saved model to models_ml/decline_model.json")