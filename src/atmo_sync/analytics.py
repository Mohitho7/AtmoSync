
import json
from pathlib import Path

import pandas as pd
import numpy as np


# ==========================================
# PROJECT PATHS
# ==========================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = PROJECT_ROOT / "data"
REPORTS_DIR = PROJECT_ROOT / "reports"

# ==========================================
# 1. LOAD JSON DATA
# ==========================================

def load_json_data(filename):

    file_path = DATA_DIR / filename

    if not file_path.exists():
        raise FileNotFoundError(f"File not found: {file_path}")

    with open(file_path, "r", encoding="utf-8") as file:
        return json.load(file)


# ==========================================
# 2. LOAD SENSOR DATA
# ==========================================

def load_sensor_data():

    data = load_json_data("sample_sensor_event.json")

    sensor_record = {
        "event_id": data["event_id"],
        "timestamp": data["event_timestamp"],
        "shipment_id": data["shipment_id"],
        "container_id": data["container_id"],
        "commodity": data["commodity"],
        "temperature_c": data["readings"]["temperature_c"],
        "humidity_pct": data["readings"]["humidity_pct"],
        "vibration_g": data["readings"]["vibration_g"],
        "latitude": data["location"]["latitude"],
        "longitude": data["location"]["longitude"],
    }

    return pd.DataFrame([sensor_record])


# ==========================================
# 3. DATA CLEANING
# ==========================================

def clean_sensor_data(df):

    df = df.copy()

    df["timestamp"] = pd.to_datetime(
        df["timestamp"], utc=True, errors="coerce"
    )

    numeric_columns = [
        "temperature_c",
        "humidity_pct",
        "vibration_g",
        "latitude",
        "longitude",
    ]

    for column in numeric_columns:
        df[column] = pd.to_numeric(df[column], errors="coerce")

    df = df.drop_duplicates(subset=["event_id"]).copy()

    missing_values = df.isnull().sum()

    invalid_readings = (
        (df["humidity_pct"] < 0)
        | (df["humidity_pct"] > 100)
        | (df["vibration_g"] < 0)
        | (df["latitude"] < -90)
        | (df["latitude"] > 90)
        | (df["longitude"] < -180)
        | (df["longitude"] > 180)
    )

    print("\n--- DATA QUALITY REPORT ---")
    print("\nMissing Values:")
    print(missing_values)

    print("\nDuplicate Events:", df["event_id"].duplicated().sum())
    print("Invalid Sensor Readings:", invalid_readings.sum())

    return df


# ==========================================
# 4. EXPLORATORY DATA ANALYSIS
# ==========================================

def perform_eda(df):

    sensor_columns = [
        "temperature_c",
        "humidity_pct",
        "vibration_g",
    ]

    print("\n--- EXPLORATORY DATA ANALYSIS ---")

    print("\nAverage Readings:")
    print(df[sensor_columns].mean())

    print("\nMinimum Readings:")
    print(df[sensor_columns].min())

    print("\nMaximum Readings:")
    print(df[sensor_columns].max())

    print("\nCommodity-wise Statistics:")
    print(
        df.groupby("commodity")[sensor_columns]
        .agg(["mean", "min", "max"])
    )

    print("\nContainer-wise Statistics:")
    print(df.groupby("container_id")[sensor_columns].mean())


# ==========================================
# 5. SPOILAGE RISK ANALYSIS
# ==========================================

def analyze_spoilage_risk(sensor_df):

    prediction = load_json_data(
        "sample_shipment_prediction.json"
    )

    if prediction["shipment_id"] not in set(sensor_df["shipment_id"]):
        raise ValueError("Shipment ID mismatch in prediction data.")

    risk_report = {
        "shipment_id": prediction["shipment_id"],
        "container_id": prediction["container_id"],
        "commodity": sensor_df.iloc[0]["commodity"],
        "estimated_hours_to_spoilage":
            prediction["estimated_hours_to_spoilage"],
        "predicted_spoilage_pct":
            prediction["predicted_spoilage_pct"],
        "risk_stage": prediction["risk_stage"],
        "confidence_score": prediction["confidence_score"],
        "model_version": prediction["model_version"],
    }

    risk_df = pd.DataFrame([risk_report])

    print("\n--- SPOILAGE RISK ANALYSIS ---")
    print(risk_df.to_string(index=False))

    return risk_df


# ==========================================
# 6. MARKET OPPORTUNITY AND ARBITRAGE
# ==========================================

def analyze_market_opportunity(sensor_df):

    offer = load_json_data("sample_market_offer.json")

    route = load_json_data("sample_route_risk_assessment.json")

    recommendation = load_json_data(
        "sample_intervention_recommendation.json"
    )

    print("\n--- MARKET OPPORTUNITY ANALYSIS ---")

    shipment_id = sensor_df.iloc[0]["shipment_id"]

    # Check linked records
    if offer["shipment_id"] != shipment_id:
        raise ValueError("Market offer shipment ID mismatch.")

    if route["shipment_id"] != shipment_id:
        raise ValueError("Route shipment ID mismatch.")

    if recommendation["shipment_id"] != shipment_id:
        raise ValueError("Recommendation shipment ID mismatch.")

    if route["market_id"] != offer["market_id"]:
        raise ValueError("Market ID mismatch in route assessment.")

    if recommendation["offer_id"] != offer["offer_id"]:
        raise ValueError("Offer ID mismatch in recommendation.")

    if recommendation["assessment_id"] != route["assessment_id"]:
        raise ValueError("Route assessment ID mismatch.")

    # Validate price and quantity
    quoted_price = float(offer["quoted_price"])
    available_quantity = int(offer["available_quantity"])

    if quoted_price < 0 or available_quantity <= 0:
        raise ValueError("Invalid market price or quantity.")

    if offer["currency"] != route["currency"]:
        raise ValueError("Currency mismatch between offer and route.")

    if offer["price_unit"] != f'{offer["currency"]}/container':
        raise ValueError("Unsupported market price unit.")

    # Revenue calculation
    saleable_percentage = float(route["estimated_saleable_pct"])

    if not 0 <= saleable_percentage <= 100:
        raise ValueError("Invalid saleable percentage.")

    gross_revenue = (
        quoted_price * available_quantity
        * saleable_percentage / 100
    )

    transport_cost = float(route["additional_transport_cost"])

    if transport_cost < 0:
        raise ValueError("Transport cost cannot be negative.")

    net_revenue = gross_revenue - transport_cost

    # Spoilage eligibility
    predicted_spoilage = float(
        recommendation["predicted_spoilage_pct"]
    )

    maximum_spoilage = float(
        recommendation["maximum_allowed_spoilage_pct"]
    )

    reroute_eligible = predicted_spoilage <= maximum_spoilage

    # Verify calculations against recommendation
    calculation_matches = (
        np.isclose(
            gross_revenue,
            float(recommendation["gross_expected_revenue"])
        )
        and np.isclose(
            transport_cost,
            float(recommendation["additional_costs"])
        )
        and np.isclose(
            net_revenue,
            float(recommendation["expected_net_revenue"])
        )
    )

    if not calculation_matches:
        raise ValueError(
            "Calculated revenue does not match recommendation."
        )

    # Final opportunity report
    opportunity = {
        "shipment_id": shipment_id,
        "market_name": offer["market_name"],
        "commodity": offer["commodity"],
        "quoted_price": quoted_price,
        "currency": offer["currency"],
        "saleable_percentage": saleable_percentage,
        "gross_expected_revenue": round(gross_revenue, 2),
        "transport_cost": transport_cost,
        "expected_net_revenue": round(net_revenue, 2),
        "predicted_spoilage_pct": predicted_spoilage,
        "maximum_allowed_spoilage_pct": maximum_spoilage,
        "reroute_eligible": reroute_eligible,
        "recommendation_action": recommendation["recommendation_action"],
        "calculation_matches": calculation_matches,
        "data_source": offer["source"],
    }

    opportunity_df = pd.DataFrame([opportunity])

    print("\nMarket:", offer["market_name"])
    print("Quoted Price:", quoted_price, offer["currency"])
    print("Saleable Percentage:", saleable_percentage, "%")
    print("Gross Revenue:", gross_revenue)
    print("Transport Cost:", transport_cost)
    print("Expected Net Revenue:", net_revenue)
    print("Reroute Eligible:", reroute_eligible)
    print("Calculation Matches:", calculation_matches)

    print("\n--- FINAL MARKET OPPORTUNITY REPORT ---")
    print(opportunity_df.to_string(index=False))

    return opportunity_df


# ==========================================
# 7. MAIN EXECUTION
# ==========================================

def export_analytics_outputs(sensor_df, risk_df, opportunity_df):

    REPORTS_DIR.mkdir(parents=True, exist_ok=True)

    sensor_df.to_csv(
        REPORTS_DIR / "processed_sensor_data.csv",
        index=False
    )

    risk_df.to_csv(
        REPORTS_DIR / "spoilage_risk_report.csv",
        index=False
    )

    opportunity_df.to_csv(
        REPORTS_DIR / "market_opportunity_report.csv",
        index=False
    )

    print("\n--- CSV EXPORT COMPLETED ---")

    print("Exported Files:")

    for file in REPORTS_DIR.glob("*.csv"):
        print(file.name)


if __name__ == "__main__":

    df = load_sensor_data()

    df = clean_sensor_data(df)

    perform_eda(df)

    risk_df = analyze_spoilage_risk(df)

    opportunity_df = analyze_market_opportunity(df)

    export_analytics_outputs(
        df,
        risk_df,
        opportunity_df
    )

    print("\n--- ANALYTICS EXECUTION COMPLETED ---")
