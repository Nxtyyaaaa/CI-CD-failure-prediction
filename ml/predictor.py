import joblib

model = joblib.load("models/best_model.pkl")


def predict(df):

    pred = model.predict(df)[0]

    prob = model.predict_proba(df)[0][1]

    if prob < 0.30:

        risk = "LOW"

    elif prob < 0.70:

        risk = "MEDIUM"

    else:

        risk = "HIGH"

    return pred, prob, risk
    