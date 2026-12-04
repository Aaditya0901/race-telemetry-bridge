# Race Telemetry Bridge

A simulated race car sends telemetry through an edge gateway. The gateway saves every reading in SQLite before attempting to send it. For AWS uploads, a background worker handles MQTT so connection failures do not stop telemetry generation. An uplink outage leaves data queued; recovery drains the queue in sequence order. AWS IoT Core routes received messages to Lambda, which validates and stores them in DynamoDB. Duplicate sequence numbers are rejected at the database.

**Status (28 November 2026):** The AWS stack is deployed in `ap-southeast-2`. The Windows gateway published through an X.509 device certificate to AWS IoT Core; Lambda stored the readings in DynamoDB. A physical Wi-Fi interruption was tested. The gateway kept generating readings, its local queue grew to 28, and it uploaded the backlog after reconnection. The run ended with zero pending readings. A consistent DynamoDB scan found no missing sequence numbers in the 60-reading outage run (87–146). An earlier 50-reading run (37–86) also had no missing sequence numbers. These checks show delivery for the tested runs, not a general reliability guarantee. A read-only local dashboard is included; Greengrass deployment is outside this prototype.

## Local demo (Python 3.10+)

From the extracted project folder:

```bash
py .\gateway.py --count 30 --interval 0 --offline-at 10 --offline-count 10
py .\report.py
```

You should see a queue build during readings 11–20, followed by replay when the uplink returns. `report.py` compares generated readings with the local receiver. Delete `edge.sqlite3` and `received.jsonl` to start a fresh run. To simulate an outage at the end, use `--offline-at 25 --offline-count 5`; the final retry still runs after generation, so use AWS transport with an actual failed connection to test persistence across process restarts. A failed upload remains pending and can be retried with `--count 0`.

## AWS setup

1. Configure AWS CLI credentials locally, choose a region, and set a budget alert in your AWS account. Do not commit keys or certificates.
2. Deploy the stack, if it is not already deployed: `aws cloudformation deploy --stack-name race-telemetry --template-file template.yaml --capabilities CAPABILITY_IAM --region ap-southeast-2 --profile race-telemetry`.
3. In AWS IoT Core, create one **thing** and an X.509 certificate for `formula-student-01`. Attach a narrowly scoped IoT policy allowing `iot:Connect` for only that client ID and `iot:Publish` for only the topic in the stack output. Download the root CA and obtain the account's IoT data endpoint. Follow the AWS IoT Core device connection guide for certificate activation and policy attachment.
4. Install dependencies in a virtual environment: `python -m venv .venv`, activate it, then `pip install -r requirements.txt`.
5. Run `py .\gateway.py --transport aws --endpoint YOUR_ENDPOINT --cert PATH_TO_DEVICE_CERT --key PATH_TO_PRIVATE_KEY --ca PATH_TO_ROOT_CA --db .\edge-aws.sqlite3 --count 30 --offline-at 999 --offline-count 0`. Keep device keys outside this project folder. AWS uploads run in the background; `sent=async` on a generation line only means the worker will attempt delivery, while `Uploaded N` reports successful MQTT acknowledgements. `ONLINE` describes the simulation flag, not actual Wi-Fi connectivity.
6. Inspect the DynamoDB table named in the stack output and the Lambda log group. Keep the certificate private and delete the stack when done to stop ongoing resource use.

The local `report.py` reports what the local receiver observed; it does **not** measure AWS delivery. For cloud verification, query DynamoDB after the run and compare stored sequence numbers against SQLite's generated sequence numbers. MQTT QoS 1 acknowledges broker receipt, not successful Lambda/DynamoDB processing. The IoT rule has no error action yet, so operational monitoring and dead-letter handling remain future work.

## Dashboard (Windows PowerShell)

In the project folder, install the optional dashboard dependencies and start the local server:

```powershell
py -m pip install -r .\requirements-dashboard.txt
py -m streamlit run .\dashboard.py
```

Open the localhost address printed in the terminal (Streamlit normally opens it in a browser). The defaults use the `race-telemetry` AWS CLI profile, `ap-southeast-2`, the `race-telemetry` stack, `formula-student-01`, and `edge-aws.sqlite3` in the current folder. Change those values in the sidebar if yours differ. If the AWS profile session expired, sign in with `aws login --profile race-telemetry --region ap-southeast-2` in a terminal and refresh. Keep the gateway in another terminal to see queue changes while it runs. The refresh toggle polls every 10 seconds only while the page is open; leave it off when you do not need live updates. Cloud queries and logs may incur AWS usage.

The dashboard reads existing SQLite data and makes read-only DynamoDB queries; it cannot publish or modify readings. It shows at most the latest 200 edge sequences and cloud items for the selected car and range, rather than the entire table. The cloud window and local pending count can briefly differ during ingestion. The local server runs on your computer; no EC2 instance or public hosting is required. Do not share the localhost service or AWS credentials publicly.

### Reproduce and check a Wi-Fi interruption (PowerShell)

With `$endpoint`, `$cert`, `$privateKey`, and `$ca` set to your own endpoint and local file paths, run:

```powershell
py -u .\gateway.py --transport aws --endpoint $endpoint --cert $cert --key $privateKey --ca $ca --db .\edge-aws.sqlite3 --count 60 --interval 1 --offline-at 999 --offline-count 0 --flush-timeout 60 | Tee-Object -FilePath .\wifi-outage.log
```

Turn off Wi-Fi after a few readings, leave it off for about 25–30 seconds, and reconnect while the process is running. Observe a growing `queued=` count, connection errors, `Uploaded N` after reconnection, and the final pending count. Keep the same SQLite file for retries. To verify an expected range of sequences in DynamoDB, substitute its bounds for `87..146` below; use a separate check for each run:

```powershell
$table = aws cloudformation describe-stack-resource --stack-name race-telemetry --logical-resource-id Readings --query 'StackResourceDetail.PhysicalResourceId' --output text --region ap-southeast-2 --profile race-telemetry
$rows = aws dynamodb scan --table-name $table --projection-expression seq --output json --consistent-read --region ap-southeast-2 --profile race-telemetry --no-cli-pager | ConvertFrom-Json
$seqs = @($rows.Items | ForEach-Object { [int]$_.seq.N })
$missing = @(87..146 | Where-Object { $_ -notin $seqs })
"Missing from 87..146=$($missing -join ',')"
```

The sample scan assumes the table fits in one AWS CLI paginated result, as it did for this test. For a larger dataset, paginate and filter by `car_id` before making claims about completeness.

## Design decisions and limitations

- Sequence numbers identify replayed or missing readings. DynamoDB conditionally rejects duplicates, so retrying a published message does not create another row.
- The edge marks a reading sent after MQTT publish acknowledgement. A process crash between acknowledgement and the SQLite update can resend it; the cloud deduplicates by `(car_id, seq)`.
- The AWS uploader can start while offline. The producer continues persisting readings if the uploader fails to connect or a publish stalls. At the end, it waits up to `--flush-timeout` seconds (default 30), then exits with any unsent readings in SQLite. Run again with `--count 0 --db PATH_TO_SAME_DB` after reconnection to retry them. Do not delete the database before verifying cloud delivery.
- Outages from `--offline-at` simulate an unavailable uplink by skipping publishing. They do not physically disconnect networking.
- Telemetry values are synthetic and have no claim to race vehicle fidelity.
- This is a learning prototype. It does not control a vehicle or implement a safety system.

## Possible extensions

1. Add an automated verifier that compares SQLite's generated readings with DynamoDB for the same `car_id`.
2. Add an IoT rule error action, monitoring, and alerting for failures after broker acknowledgement.
3. Package the gateway as an AWS IoT Greengrass component on a supported Linux edge device, if needed.
