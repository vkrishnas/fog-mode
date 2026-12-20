# Fog Mode — Uncertainty-Aware Winter Train Connection Guardian

A serverless AWS application that protects multi-leg train connections during winter fog by treating **missing/silent tracking feeds as active risk**, dynamically adjusting transfer buffers using live visibility data, and sending deduplicated backup-train alerts via Amazon SNS.

- **Live Demo (AWS Amplify):** [https://fog-mode-hrhugs.amplify.app/](https://fog-mode-hrhugs.amplify.app/)

---

## The Problem
During winter fog, live train tracking feeds frequently freeze for 30–60 minutes. Standard delay apps assume *"no new update = no new delay"* and stay silent until a late ping arrives—leaving passengers stranded at transfer stations with no time to rebook.

## Solution
1. **Staleness Penalty (Uncertainty Modeling):** If a train's feed goes silent past a 15-minute grace period, Fog Mode subtracts a time penalty from the passenger's transfer buffer—scaled by live visibility from **Open-Meteo**.
2. **Personalized Platform Buffers:** Accounts for luggage/traveler speed (10, 15, or 25 min platform-change times).
3. **Anti-Spam Alerting:** Tracks `last_alerted_status` in DynamoDB so background 5-minute EventBridge checks only trigger Amazon SNS emails when risk escalates (`SAFE → AT_RISK` or `AT_RISK → MISSED`).
4. **Actionable Rebooking:** Automatically surfaces the next viable backup train when a connection flips to `MISSED`.

---

## Serverless Architecture

```mermaid
flowchart LR
    EB[Amazon EventBridge<br/>5-min Schedule] --> L[AWS Lambda<br/>Python Risk Engine]
    UI[Web Dashboard<br/>AWS Amplify] -->|Function URL| L
    L <-->|Live Visibility| OM[Open-Meteo API]
    L <-->|Trip State &<br/>Alert Dedup| DDB[(Amazon DynamoDB<br/>FogModeTrips)]
    L -->|Escalation Alerts| SNS[Amazon SNS<br/>Email Notification]
```

---

## Core Math

### 1. Effective Transfer Buffer
```text
Updated_ETA      = Scheduled_Arrival + Current_Delay
Raw_Gap          = Connecting_Departure - Updated_ETA
Effective_Buffer = Raw_Gap - Platform_Walk - Staleness_Penalty
```
* **SAFE:** `> 15 min`
* **AT RISK:** `0 to 15 min`
* **MISSED:** `< 0 min`

### 2. Fog Uncertainty (Staleness Penalty)
* **0–15 min silent:** `0 min` penalty (normal gap between stations)
* **Dense Fog (`< 500 m` visibility):** `(Silent_Mins - 15) × 0.75 min`
* **Clearer (`≥ 500 m` visibility):** `(Silent_Mins - 15) × 0.40 min`
* **Cap:** `45 min` maximum penalty

---

## Tech Stack
* **Compute:** AWS Lambda (Python)
* **Scheduling:** Amazon EventBridge (5-minute cron rule)
* **Database:** Amazon DynamoDB (`FogModeTrips`)
* **Notifications:** Amazon SNS
* **Hosting & UI:** AWS Amplify, HTML5, Tailwind CSS
* **External Data:** Open-Meteo Weather API (live station visibility)

---

## AI Tools Disclosure
Google Gemini was used as an assistant for frontend UI layout (HTML/Tailwind CSS), copy refinement, and README formatting.