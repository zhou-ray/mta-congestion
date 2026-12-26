"""Fit one retrospective classifier without changing the public planner."""
from src.dataset import TRAIN, VALIDATION, dataset
from src.model import BUNDLE, evaluate, prepare_features, save_model, train
from src.station_features import fit_station_features


if __name__ == "__main__":
    stations, thresholds = fit_station_features()
    X_train, y_train = prepare_features(dataset(TRAIN, stations, thresholds))
    X_val, y_val = prepare_features(dataset(VALIDATION, stations, thresholds))
    print(f"Training rows {len(y_train):,}, validation rows {len(y_val):,}")
    model = train(X_train, y_train)
    model.fit(X_train, y_train, eval_set=[(X_val, y_val)], verbose=50)
    evaluate(model, X_val, y_val)
    save_model({"model": model, "stations": stations, "thresholds": thresholds}, BUNDLE)
