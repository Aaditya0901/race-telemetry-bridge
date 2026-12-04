"""Read-only dashboard for the race telemetry prototype.

Run with: py -m streamlit run dashboard.py
Uses an AWS CLI profile for DynamoDB reads; device private keys are not needed.
"""

import sqlite3
from pathlib import Path

import boto3
import pandas as pd
import streamlit as st
from boto3.dynamodb.conditions import Key
from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError, ProfileNotFound


st.set_page_config(page_title="Race Telemetry Bridge", page_icon="🏁", layout="wide")
st.markdown(
    """<style>
    .stApp {background: #0b101b; color: #e8edf5;}
    [data-testid="stMetric"] {background: #172131; border: 1px solid #34435b;
      border-radius: 12px; padding: 16px;}
    h1, h2, h3 {letter-spacing: .02em;}
    </style>""",
    unsafe_allow_html=True,
)


def read_edge(db_path):
    """Read an existing SQLite database without creating or modifying it."""
    path = Path(db_path).expanduser().resolve()
    if not path.is_file():
        raise FileNotFoundError(f"Edge database not found: {path}")
    with sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=2) as db:
        total, pending, latest = db.execute(
            "SELECT COUNT(*), COALESCE(SUM(CASE WHEN sent=0 THEN 1 ELSE 0 END), 0), "
            "MAX(seq) FROM readings"
        ).fetchone()
        recent = db.execute("SELECT seq, sent FROM readings ORDER BY seq DESC LIMIT 200").fetchall()
    return int(total), int(pending), latest, recent


@st.cache_data(ttl=600, show_spinner=False)
def table_for_stack(profile, region, stack):
    session = boto3.Session(profile_name=profile, region_name=region)
    response = session.client("cloudformation").describe_stack_resource(
        StackName=stack, LogicalResourceId="Readings"
    )
    return response["StackResourceDetail"]["PhysicalResourceId"]


def read_cloud(profile, region, table_name, car_id, max_seq):
    session = boto3.Session(profile_name=profile, region_name=region)
    condition = Key("car_id").eq(car_id)
    if max_seq is not None:
        condition &= Key("seq").lte(max_seq)
    result = session.resource("dynamodb").Table(table_name).query(
        KeyConditionExpression=condition,
        ScanIndexForward=False,
        Limit=200,
        ConsistentRead=True,
    )
    # The dashboard intentionally shows a bounded recent window, not a table-wide count.
    return result.get("Items", [])


st.title("🏁 Race Telemetry Bridge")
st.caption("Simulated car readings · SQLite edge queue · AWS IoT Core → Lambda → DynamoDB")

with st.sidebar:
    st.header("Data sources")
    profile = st.text_input("AWS CLI profile", value="race-telemetry")
    region = st.text_input("AWS region", value="ap-southeast-2")
    stack = st.text_input("CloudFormation stack", value="race-telemetry")
    car_id = st.text_input("Car ID", value="formula-student-01")
    db_path = st.text_input("Edge SQLite file", value="edge-aws.sqlite3")
    auto = st.toggle("Refresh every 10 seconds", value=False)
    st.caption("Cloud reads use your AWS CLI profile. The dashboard does not need device certificates.")
    st.button("Refresh now")


@st.fragment(run_every="10s" if auto else None)
def render():
    try:
        total, pending, latest, local_recent = read_edge(db_path)
    except (FileNotFoundError, sqlite3.Error, OSError) as exc:
        st.error(f"Cannot read the local SQLite file: {exc}")
        st.info("Start the dashboard from your project folder, or enter the full path to edge-aws.sqlite3.")
        return

    cloud_error = None
    items = []
    try:
        name = table_for_stack(profile, region, stack)
        items = read_cloud(profile, region, name, car_id, latest)
    except (BotoCoreError, ClientError, NoCredentialsError, ProfileNotFound, ValueError) as exc:
        cloud_error = str(exc)

    cloud_seq = {int(item["seq"]) for item in items if "seq" in item}
    local_seq = {int(seq) for seq, _ in local_recent}
    missing = sorted(local_seq - cloud_seq) if not cloud_error else []

    a, b, c, d = st.columns(4)
    a.metric("Generated on edge", total)
    b.metric("Pending in SQLite", pending)
    c.metric("Stored in cloud · recent window", len(items) if not cloud_error else "—")
    d.metric("Missing from cloud · recent window", len(missing) if not cloud_error else "—")

    if cloud_error:
        st.warning(f"AWS data unavailable: {cloud_error}")
        st.caption("Check `aws sts get-caller-identity --profile race-telemetry` in a terminal, then refresh.")
        return

    st.caption(
        "Cloud comparison covers at most the latest 200 edge sequence numbers, not the whole history. "
        "A pending reading can appear as missing until Lambda stores it. "
        "MQTT acknowledgement alone does not establish DynamoDB delivery."
    )
    if missing:
        st.warning("Edge sequences absent from this cloud window: " + ", ".join(map(str, missing[:30])))
    elif local_recent:
        st.success("All edge readings in the recent window appear in DynamoDB.")

    if not items:
        st.info("No readings found in the cloud for this car and sequence range.")
        return

    frames = []
    for item in items:
        try:
            frames.append({
                "seq": int(item["seq"]),
                "timestamp": str(item["timestamp"]),
                "lap": int(item["lap"]),
                "speed_kmh": float(item["speed_kmh"]),
                "battery_temp_c": float(item["battery_temp_c"]),
            })
        except (KeyError, TypeError, ValueError):
            continue
    if not frames:
        st.info("Cloud items exist, but none have the telemetry fields needed for charts.")
        return
    frame = pd.DataFrame(frames).sort_values("seq")
    left, right = st.columns(2)
    with left:
        st.subheader("Speed")
        st.line_chart(frame, x="seq", y="speed_kmh", x_label="Sequence", y_label="km/h", color="#55c7ff")
    with right:
        st.subheader("Battery temperature")
        st.line_chart(frame, x="seq", y="battery_temp_c", x_label="Sequence", y_label="°C", color="#ff9d59")
    st.subheader("Recent cloud readings")
    st.dataframe(frame.sort_values("seq", ascending=False), hide_index=True, width="stretch")


render()
