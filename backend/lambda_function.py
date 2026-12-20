import json
import os
import urllib.request
from datetime import datetime, timedelta
from decimal import Decimal
import boto3

dynamodb = boto3.resource("dynamodb")
table = dynamodb.Table("FogModeTrips")
sns = boto3.client("sns")
SNS_TOPIC_ARN = os.environ["SNS_TOPIC_ARN"]

STATION_COORDS = {
    "HYD": (17.3850, 78.4867),  # Hyderabad
    "DEL": (28.6139, 77.2090),  # New Delhi
    "BEN": (12.9716, 77.5946),  # Bengaluru
    "MUM": (19.0760, 72.8777),  # Mumbai
}

SCHEDULES = {
    "HYD_TO_BEN": [
        {"train_no": "12785", "name": "Kacheguda–Bengaluru SF", "departure": "2026-12-20T07:30:00"},
        {"train_no": "20703", "name": "Vande Bharat Express",   "departure": "2026-12-20T09:15:00"},
        {"train_no": "12628", "name": "Karnataka Express",      "departure": "2026-12-20T11:00:00"},
    ]
}

def get_live_visibility(station_code: str) -> int:
    try:
        lat, lon = STATION_COORDS.get(station_code, (25.4484, 78.5685))
        url = f"https://api.open-meteo.com/v1/forecast?latitude={lat}&longitude={lon}&current=visibility"
        with urllib.request.urlopen(url, timeout=4) as resp:
            data = json.loads(resp.read())
        return int(data["current"]["visibility"])
    except Exception:
        return 300

def calculate_staleness_penalty(now: datetime, last_ping: datetime, visibility_meters: int) -> float:
    mins_silent = max(0.0, (now - last_ping).total_seconds() / 60.0)
    if mins_silent <= 15:
        return 0.0
    fog_multiplier = 0.75 if visibility_meters < 500 else 0.4
    return min((mins_silent - 15) * fog_multiplier, 45.0)

def find_next_train(route_key: str, earliest_catchable: datetime):
    for train in SCHEDULES.get(route_key, []):
        if datetime.fromisoformat(train["departure"]) >= earliest_catchable:
            return train
    return None

def evaluate_single_trip(trip, delay_mins, last_ping, now, visibility):
    sched_arrival = datetime.fromisoformat(trip["leg1_sched_arrival"])
    sched_departure = datetime.fromisoformat(trip["leg2_sched_departure"])
    new_eta = sched_arrival + timedelta(minutes=delay_mins)
    staleness_penalty = calculate_staleness_penalty(now, last_ping, visibility)

    raw_gap = (sched_departure - new_eta).total_seconds() / 60.0
    effective_buffer = raw_gap - float(trip["platform_buffer_mins"]) - staleness_penalty

    prev_status = trip["status"]
    if effective_buffer < 0:
        new_status = "MISSED"
    elif effective_buffer <= 15:
        new_status = "AT_RISK"
    elif prev_status == "AT_RISK" and effective_buffer < 22:
        new_status = "AT_RISK"
    else:
        new_status = "SAFE"

    should_alert = new_status in ("AT_RISK", "MISSED") and new_status != trip["last_alerted_status"]
    backup_train = None
    if new_status in ("AT_RISK", "MISSED"):
        earliest_catchable = new_eta + timedelta(minutes=int(trip["platform_buffer_mins"]))
        route_key = f"{trip['transfer_station']}_TO_{trip['destination']}"
        backup_train = find_next_train(route_key, earliest_catchable)

    if should_alert:
        action_line = (
            "Connection likely MISSED. Rebook onto the backup train below."
            if new_status == "MISSED"
            else "Connection AT RISK. Prepare for a fast platform transfer or backup option."
        )
        backup_section = (
            f"  Train   : {backup_train['train_no']} - {backup_train['name']}\n"
            f"  Departs : {backup_train['departure'][11:16]} from {trip['transfer_station']}\n"
            f"  To      : {trip['destination']}"
            if backup_train else "  No later trains found today."
        )
        msg = (
            f"================================================\n"
            f"  FOG MODE ALERT: CONNECTION {new_status}\n"
            f"================================================\n\n"
            f"{action_line}\n\n"
            f"JOURNEY DETAILS\n"
            f"------------------------------------------------\n"
            f"  Leg 1 (Incoming) : Train {trip['leg1_train']} (Sched. {trip['leg1_sched_arrival'][11:16]})\n"
            f"  Leg 2 (Connect)  : Train {trip['leg2_train']} (Departs {trip['leg2_sched_departure'][11:16]})\n"
            f"  Transfer Hub     : {trip['transfer_station']} -> {trip['destination']}\n\n"
            f"LIVE RISK BREAKDOWN\n"
            f"------------------------------------------------\n"
            f"  Updated ETA       : {new_eta.strftime('%H:%M')} (+{delay_mins}m delay)\n"
            f"  Platform Buffer   : -{trip['platform_buffer_mins']}m\n"
            f"  Staleness Penalty : -{round(staleness_penalty, 1)}m (Visibility: {visibility}m)\n"
            f"  Effective Buffer  : {round(effective_buffer, 1)}m remaining\n\n"
            f"RECOMMENDED BACKUP TRAIN\n"
            f"------------------------------------------------\n"
            f"{backup_section}\n\n"
            f"================================================\n"
            f"Powered by AWS Lambda | DynamoDB | EventBridge | SNS\n"
        )
        sns.publish(
            TopicArn=SNS_TOPIC_ARN,
            Subject=f"Fog Mode [{new_status}]: Train {trip['leg1_train']} -> {trip['leg2_train']} at {trip['transfer_station']}",
            Message=msg,
        )
        trip["last_alerted_status"] = new_status

    trip["status"] = new_status
    trip["effective_buffer_mins"] = Decimal(str(round(effective_buffer, 1)))
    table.put_item(Item=trip)
    return {
        "trip_id": trip["trip_id"],
        "status": new_status,
        "alert_sent": should_alert,
        "new_eta": new_eta.strftime("%H:%M"),
        "visibility_meters": visibility,
        "staleness_penalty_mins": round(staleness_penalty, 1),
        "effective_buffer_mins": round(effective_buffer, 1),
        "backup_train": backup_train,
        "dynamodb_item": trip,
    }

def lambda_handler(event, context):
    headers = {"Content-Type": "application/json"}

    try:
        # 1. EventBridge Scheduled Trigger
        if event.get("source") == "aws.events":
            items = table.scan().get("Items", [])
            now = datetime.utcnow()
            for trip in items:
                vis = get_live_visibility(trip["transfer_station"])
                evaluate_single_trip(trip, int(trip.get("current_delay_mins", 0)), now, now, vis)
            return {"statusCode": 200, "headers": headers, "body": json.dumps({"scanned_trips": len(items)})}

        # 2. HTTP API / Function URL / Direct Test
        body = json.loads(event["body"]) if "body" in event and isinstance(event["body"], str) else event

        if body.get("action") == "reset":
            table.delete_item(Key={"trip_id": body["trip_id"]})
            return {"statusCode": 200, "headers": headers, "body": json.dumps({"reset": True})}

        trip_id = body["trip_id"]
        now = datetime.fromisoformat(body.get("simulated_now", datetime.utcnow().isoformat()))
        delay_mins = int(body.get("current_delay_mins", 0))
        last_ping = datetime.fromisoformat(body.get("last_ping_time", now.isoformat()))

        resp = table.get_item(Key={"trip_id": trip_id})
        trip = resp.get("Item") or {
            "trip_id": trip_id,
            "leg1_train": body["leg1_train"],
            "leg1_sched_arrival": body["leg1_sched_arrival"],
            "leg2_train": body["leg2_train"],
            "leg2_sched_departure": body["leg2_sched_departure"],
            "transfer_station": body["transfer_station"],
            "destination": body["destination"],
            "platform_buffer_mins": int(body.get("platform_buffer_mins", 15)),
            "status": "SAFE",
            "last_alerted_status": "SAFE",
        }

        visibility = int(body.get("visibility_meters") or get_live_visibility(trip["transfer_station"]))
        result = evaluate_single_trip(trip, delay_mins, last_ping, now, visibility)
        return {"statusCode": 200, "headers": headers, "body": json.dumps(result, default=float)}

    except Exception as e:
        return {"statusCode": 500, "headers": headers, "body": json.dumps({"error": str(e)})}