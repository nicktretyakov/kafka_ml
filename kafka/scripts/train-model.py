"""
ML Model Training - Train Random Forest model for notification predictions
Обучение ML-модели - обучение модели случайного леса для предсказания уведомлений

This script generates synthetic training data and trains a Random Forest classifier
to predict the likelihood of a user opening a notification based on their behavior.
"""

import pandas as pd
from sklearn.ensemble import RandomForestClassifier
from sklearn.model_selection import train_test_split
import joblib
import numpy as np

def generate_synthetic_data(n_samples=10000):
    """
    Generate synthetic training data for the ML model
    
    Args:
        n_samples: Number of training samples to generate
        
    Returns:
        DataFrame: Synthetic data with features and labels
    """
    print(f"Generating {n_samples} synthetic training samples...")
    
    data = {
        'session_duration': np.random.randint(10, 3600, n_samples),
        'action_type': np.random.choice(['login', 'purchase', 'view_page', 'logout'], n_samples),
        'device_type': np.random.choice(['mobile', 'desktop', 'tablet'], n_samples),
        'lat': np.random.uniform(-90, 90, n_samples),
        'lon': np.random.uniform(-180, 180, n_samples),
        'opened': np.random.choice([0, 1], n_samples, p=[0.7, 0.3])  # 30% open rate
    }
    
    return pd.DataFrame(data)

def preprocess_data(df):
    """
    Preprocess data with one-hot encoding for categorical features
    
    One-hot encoding converts categorical data (e.g., device types) into binary columns
    that machine learning models can understand.
    
    Args:
        df: DataFrame with raw features
        
    Returns:
        tuple: (X features, y labels)
    """
    print("Preprocessing data with one-hot encoding...")
    
    # Convert categorical columns to one-hot encoding
    df = pd.get_dummies(df, columns=['action_type', 'device_type'])
    
    # Separate features and labels
    X = df.drop('opened', axis=1)
    y = df['opened']
    
    return X, y

def train_model():
    """
    Train Random Forest model and save to disk
    
    Random Forest is an ensemble learning method that uses multiple decision trees
    to make predictions. It's robust and works well for classification tasks.
    """
    print("=" * 60)
    print("ML Model Training Pipeline")
    print("=" * 60)
    
    # Generate synthetic data
    df = generate_synthetic_data()
    X, y = preprocess_data(df)
    
    # Split data into training and testing sets
    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, random_state=42
    )
    
    print(f"Training set: {len(X_train)} samples")
    print(f"Test set: {len(X_test)} samples")
    
    # Train Random Forest model
    print("\nTraining Random Forest model...")
    model = RandomForestClassifier(
        n_estimators=100,  # Number of trees in the forest
        max_depth=10,      # Maximum depth of each tree
        n_jobs=-1,         # Use all CPU cores
        random_state=42
    )
    model.fit(X_train, y_train)
    
    # Evaluate model
    score = model.score(X_test, y_test)
    print(f"\n✓ Model trained successfully!")
    print(f"✓ Accuracy: {score:.2%}")
    
    # Save model to disk
    model_path = 'notification_model.pkl'
    joblib.dump(model, model_path)
    print(f"✓ Model saved to {model_path}")
    
    # Display feature importance
    print("\nTop 5 Most Important Features:")
    feature_importance = pd.DataFrame({
        'feature': X.columns,
        'importance': model.feature_importances_
    }).sort_values('importance', ascending=False)
    
    for idx, row in feature_importance.head(5).iterrows():
        print(f"  {row['feature']}: {row['importance']:.4f}")
    
    print("\n" + "=" * 60)

if __name__ == "__main__":
    train_model()
