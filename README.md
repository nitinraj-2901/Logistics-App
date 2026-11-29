# Soft Courier — Configure 2026 (Condense + Kafka)

## Quick start (only two terminal commands)

From the **project root** (the folder containing the main `package.json`):

```bash
npm install
npm run dev
```

`npm install` automatically installs the root, backend and frontend dependencies. `npm run dev` starts both the API (port 4000) and Vite UI (port 5173). Open http://localhost:5173. You still need to create `backend/.env` and enter your team's real Condense Kafka credentials for Kafka streaming; the app can start without them, but the Kafka status will remain disconnected.

## Deploy to Render as ONE web service

You do not need separate frontend and backend Render URLs. The Express backend serves the built React frontend, and the browser sends `/api` and Socket.IO requests to the same origin.

In Render, create one **Web Service** from this repository:
- Root Directory: `.` (the project root)
- Build Command: `npm install && npm run build`
- Start Command: `npm start`
- Environment: `NODE_ENV=production`
- Add the Condense Kafka environment variables listed in `backend/.env.example` directly in Render's Environment settings. Do not upload or commit `.env`.

Render supplies `PORT` automatically. The frontend and API will share the same Render URL, e.g. `https://your-service.onrender.com`. Keep the service type as Web Service, not Static Site.


Soft Courier is a synthetic fleet-tracking and last-mile operations demo. The React frontend is reused from the team's earlier prototype and disclosed as reused frontend code. This package contains a newly written backend for the hackathon build window. It sends synthetic GPS telemetry to the team's Condense-managed Kafka cluster and consumes the processed output topic. **Speed classification, geofence/alert processing and event routing must be configured and deployed inside the team's Condense workspace.**

## Rulebook alignment
- Mobility use case: fleet tracking / logistics and last-mile operations.
- Sandbox only: all vehicle positions and delivery records are synthetic; no real vehicles or infrastructure are controlled.
- Condense is the streaming backbone: the backend is only a synthetic event source and dashboard edge; the Condense pipeline ingests, transforms/routes and emits processed events.
- Team prefix: every topic and consumer group must start with the exact prefix assigned to your team.
- Build rule: do not submit a prebuilt or lightly modified backend. This backend was newly generated for the active hackathon build window; preserve real commits and disclose AI assistance and the reused frontend.

## 1. Get the team Kafka details
From the Configure 2026 team channel / Kafka management portal, obtain:
- assigned team prefix;
- bootstrap broker address;
- team Kafka username and password / credentials;
- the exact SASL/security settings shown by the portal.

Do not use Confluent Cloud. Do not invent a prefix. Never share credentials or put them in GitHub.

## 2. Create topics in the team's Kafka portal
Create exactly these topics, using your assigned prefix:
- `<TEAM_PREFIX>.gps-raw` — raw synthetic GPS events from Soft Courier;
- `<TEAM_PREFIX>.gps-processed` — Condense output after transformation.

The consumer group is `<TEAM_PREFIX>.routepulse-ui`. It must also start with your team prefix. Follow the portal's limits for partitions, retention and message size.

## 3. Configure the backend
Install Node.js LTS. In the extracted project root:

```bash
npm install
```

Copy the example environment file:

PowerShell:
```powershell
Copy-Item backend/.env.example backend/.env
```

Fill `backend/.env` with the real team values from the portal. Replace every `YOUR_...` placeholder. Keep `TEAM_PREFIX` exact. The topic names and consumer group must begin with that prefix. If the portal specifies a different SASL mechanism or TLS setting, use the portal's values.

## 4. Build the actual Condense pipeline (required)
In the assigned team workspace:

1. Open **Connectors** and choose the prebuilt **Apache Kafka Input** connector.
2. Configure it to consume `<TEAM_PREFIX>.gps-raw`. Use the exact bootstrap/authentication fields required by the connector's ENVs tab. Deploy it.
3. Open the Pipeline editor and click **Add Transform**.
4. Add a **Split** transform. Configure a rule using `speedKph` (numeric) greater than `60` to route overspeed events to an alert branch; route all other events to the normal branch. Keep the original fields in the output mapping. If the UI's comparator names differ, choose the numeric greater-than equivalent.
5. Add the prebuilt **Geofence** transform if available in the workspace. Configure a small demo geofence around the synthetic fleet's demo area (center near latitude `28.6139`, longitude `77.2090`). Map the GPS position fields as required by the connector's configuration UI. This provides a second real-time mobility transform.
6. Add a prebuilt **Apache Kafka Output** connector. Configure its output topic as `<TEAM_PREFIX>.gps-processed` (or configure each split branch to publish to this same processed topic if the UI supports one output mapping). Deploy the pipeline.
7. Check the Pipeline canvas: the Kafka input, transforms and Kafka output must be deployed and connected by matching topic names. Inspect node status, throughput and logs.

Important: connector names and required ENVs are shown by the actual workspace catalog. Use those displayed fields; do not guess credential field names. If the Split/Geofence configuration differs or the Geofence transform is unavailable, ask `#condense-help` for the hackathon workspace's supported transform and map the actual input/output topic names. Do not claim a transform is running until the workspace shows it deployed and receiving records.

## 5. Start Soft Courier
From project root:

```bash
npm run dev
```

Frontend: http://localhost:5173  
Backend health: http://localhost:4000/api/health  
Kafka status: http://localhost:4000/api/kafka/status

Expected Kafka status once credentials are correct:
- `connected: true`
- `rawTopic` = your prefixed `gps-raw` topic
- `processedTopic` = your prefixed `gps-processed` topic

The backend publishes synthetic GPS events every 2.5 seconds to the raw topic. Condense must read them, apply the deployed transforms, and publish the resulting JSON records to the processed topic. The backend consumer reads that output and forwards updates to the React dashboard through Socket.IO.

## 6. End-to-end verification
1. Start Soft Courier and check `/api/kafka/status`.
2. In the Kafka portal, inspect `<TEAM_PREFIX>.gps-raw`; messages should appear every 2.5 seconds for moving vehicles.
3. In Condense, check the Kafka Input connector's message throughput and transform logs/metrics.
4. Inspect `<TEAM_PREFIX>.gps-processed`; processed messages should appear only after the Condense output connector is deployed and connected.
5. Check `/api/kafka/status` and the frontend dashboard. Vehicle values should update when processed output events arrive.
6. Temporarily set one synthetic vehicle speed above 60 in the source generator only if needed to demonstrate the Split alert branch. Do not publish uncontrolled load.

## Architecture
Synthetic GPS generator (new backend) -> team-prefixed raw Kafka topic -> Condense Kafka Input -> Split / Geofence transforms and alert routing -> Condense Kafka Output -> team-prefixed processed topic -> new backend Kafka consumer -> Socket.IO -> reused React dashboard.

## Important limitations / demo honesty
- GPS and delivery data are synthetic. The dashboard is a prototype, not a production fleet control system.
- The Condense transforms do not exist merely because this README describes them; deploy and verify them in the assigned workspace.
- If the Condense output schema does not contain `vehicleId`, `position.lat`, `position.lng`, `speedKph`, `status`, `riskLevel`, or `alertType`, adapt the mapping or backend consumer to the actual output schema.
- Kafka credentials are never included. Do not commit `backend/.env`.
- Use retry/reconnection handling and keep resource usage within the shared cluster limits.

## Submission checklist
Include the Condense pipeline link or judge-access instructions, architecture diagram, 5-minute demo video, public GitHub URL and exact commit SHA, setup/configuration instructions, synthetic data generator details, limitations, reused frontend disclosure, AI tool disclosure, outside-help disclosure, and a permissive LICENSE. Remove secrets from all Git history before making the repository public.
