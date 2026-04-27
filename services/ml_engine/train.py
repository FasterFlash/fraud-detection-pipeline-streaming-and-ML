import duckdb
import pandas as pd
import xgboost as xgb
import mlflow
import mlflow.xgboost
from sklearn.model_selection import train_test_split
from sklearn.metrics import classification_report, confusion_matrix
from sklearn.preprocessing import LabelEncoder
from loguru import logger
import os

def train_model():
    # 1. Connect to DuckDB
    db_path = "data/fraud_warehouse.duckdb"
    if not os.path.exists(db_path):
        logger.error("Warehouse not found!")
        return

    con = duckdb.connect(db_path, read_only=True)
    df = con.execute("SELECT * FROM gold_features").df()
    con.close()

    if len(df) < 10:
        logger.warning("Not enough data to train yet.")
        return

    # 2. Advanced Preprocessing
    # We now have 'us_state', 'merchant', and 'category' as strings. 
    # We MUST encode them all.
    categorical_cols = ['merchant', 'category', 'us_state']
    le = LabelEncoder()
    
    for col in categorical_cols:
        if col in df.columns:
            df[col] = le.fit_transform(df[col].astype(str))

    # 3. Feature Selection
    # Drop IDs, raw timestamps, and the target
    drop_cols = ['tx_id', 'user_id', 'timestamp', 'ts', 'ip_address', 'is_fraud', 'ip_prefix']
    X = df.drop(columns=[c for c in drop_cols if c in df.columns])
    y = df['is_fraud']

    X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42)

    # 4. MLflow Tracking
    mlflow.set_tracking_uri("http://localhost:5000")
    mlflow.set_experiment("Fraud_Detection_v2_GeoAware")

    # Calculate balance ratio
    fraud_count = sum(y == 1)
    legit_count = sum(y == 0)
    spw = legit_count / fraud_count if fraud_count > 0 else 1

    with mlflow.start_run():
        logger.info(f"Training Geo-Aware Model. Fraud Ratio: {fraud_count}:{legit_count}")
        
        model = xgb.XGBClassifier(
            scale_pos_weight=spw,
            n_estimators=100,
            max_depth=5,
            learning_rate=0.1,
            objective='binary:logistic'
        )
        
        model.fit(X_train, y_train)

        # 5. Logging Metrics & Artifacts
        preds = model.predict(X_test)
        acc = (preds == y_test).mean()
        
        mlflow.log_metric("accuracy", acc)
        mlflow.log_param("features_used", list(X.columns))
        
        # Save the model
        mlflow.xgboost.log_model(model, "model")
        
        logger.success(f"Model V2 Trained! Accuracy: {acc:.2%}")
        print("\n--- Feature Importance ---")
        # Quick view of what the model values
        importance = pd.Series(model.feature_importances_, index=X.columns).sort_values(ascending=False)
        print(importance)

if __name__ == "__main__":
    train_model()