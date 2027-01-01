# ◈ KMon — Terminal Kafka Client & Monitor

![Node.js](https://img.shields.io/badge/Node.js-22%2B-339933?logo=node.js&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-blue)

**KMon** is a lightweight, interactive terminal app for **Apache Kafka**.  
Connect to any Kafka cluster, browse topics and partitions, inspect messages in syntax-highlighted JSON, send test messages, and monitor consumer lag and cluster health — all from one clean split-screen terminal interface.

---

## ✨ Why KMon?

- **No heavy setup or browser UI needed** — runs directly in your terminal.
- **Safe message viewing** — peek into topics without affecting your production consumer group offsets.
- **Rich JSON Inspector** — view message metadata, headers, and formatted JSON side-by-side or top-to-bottom.
- **Live Monitoring** — watch real-time message rates (`In/s`, `Out/s`), consumer lag, catch-up **ETA**, and cluster health.
- **Consumer Group Diagnosis** — automatically detects operational issues (stuck rebalances, empty groups with lag, too many/few consumers, stale members, uneven assignment, stalled offsets) with fix suggestions.
- **Multi-Cluster Switching** — switch clusters anytime with `w` or `Ctrl+K`, with environment badges (`LOCAL`, `DEV`, `STAGING`, `PROD`) and **Read-Only (`[RO]`)** protection for production.

---

## 🚀 Download & Run

### 1. Prerequisites
- **[Node.js](https://nodejs.org/) v22 or higher** (`node -v` to check)
- Access to a running Apache Kafka broker (e.g. `localhost:9092`)

### 2. Install & Start
```bash
git clone <your-repo-url>
cd KMon
npm install
npm start
```

### 3. (Optional) Use `kmon` Anywhere or Jump to a Cluster
```bash
npm link
kmon
# Or launch directly into a saved cluster profile:
kmon --cluster prod
```

---

## 📖 How to Use

### Step 1: Connect to Kafka
1. Start KMon (`npm start`). **`1. Connect to Kafka`** is selected by default.
2. Press **`Enter`** (or `→`) to open the right panel.
3. Press **`n`** for **Quick Connect**, enter your broker address (e.g. `localhost:9092` or `192.168.1.10:9092`), and follow the prompts.
4. Choose **Yes** when asked to save the profile for next time.
5. Once connected, you will see a green **`● Connected`** badge in the top bar.

> **Tip:** Use **`2. Manage Connections`** anytime to add, edit, test, or set a default cluster profile.

---

### Step 2: Browse Topics & View Messages
1. Press **`4`** (or select **`4. Topics & Messages`**).
2. Use `↑` / `↓` to highlight a topic:
   - Press **`Enter`** to view its partitions, leaders, replicas, ISR, and message counts.
   - Press **`m`** to open the **Message Viewer** directly.
3. In the Message Viewer:
   - Use **`↑` / `↓`** to select any message row — its **Metadata**, **Headers**, and **JSON Payload** appear immediately below.
   - Press **`Enter`** to scroll inside a long JSON payload (`Esc` returns to the table).
   - Press **`f`** to search messages by text, or filter specifically with `key:<text>`, `header:<text>`, or `value:<text>`.
   - Press **`o`** to toggle sort order (**Ascending ▲ / Descending ▼**) and **`c`** to change the sort column (`time`, `offset`, `key`, `part`, `size`).
   - Press **`g`** to jump to a specific offset, **`p`** to filter by partition, or **`t`** to **Live Tail** incoming messages.

---

### Step 3: Send Test Messages
1. Press **`5`** (**`Producer`**).
2. Press **`s`** to send a single message (topic, optional key/partition, JSON payload) or **`b`** to send messages in bulk from a text file (one message per line).

---

### Step 4: Monitor Consumer Lag, Cluster Health & Diagnostics
- **`7. Consumer Groups`**: See every consumer group's **Total Lag**, **Consume Rate (`msg/s`)**, and **Estimated Catch-Up Time (`ETA`)**. Press **`Enter`** on a group to break down lag by topic and partition, or **`x`** to reset offsets.
- **`8. Monitoring`**: Live auto-refreshing **Admin Dashboard** showing cluster health (`HEALTHY` / `DEGRADED` / `CRITICAL`), controller status, online brokers, under-replicated & offline partitions, total messages, **`In/s` & `Out/s` throughput**, and lag trends (`↑` / `↓` / `→`).
- **`10. Group Diagnosis`**: Automatically scans all consumer groups for 10 common issues (`TOO_MANY_CONSUMERS`, `TOO_FEW_CONSUMERS`, `STALE_MEMBERS`, `REBALANCE_STUCK`, `EMPTY_WITH_LAG`, `LAG_INCREASING`, `UNEVEN_ASSIGNMENT`, `FREQUENT_REBALANCING`, `OFFSET_NOT_COMMITTING`, `CONSUMER_INACTIVE`) and displays actionable fix suggestions.

---

### Step 5: Switch Clusters & Customize Settings
- Press **`w`** or **`Ctrl+K`** from anywhere in KMon to open the **Multi-Cluster Switcher Modal** and jump between saved profiles (`[LOCAL]`, `[DEV]`, `[STAGING]`, `[PROD]`). Profiles marked **Read-Only (`[RO]`)** automatically block writes and deletes.
- Press **`9`** (**`Configuration`**) to customize fetch limits, refresh intervals, JSON formatting, timestamp format, default layout, and startup auto-connect. Settings are saved automatically to `~/.kmon/config.json`.

---

## 📸 Screenshots

### 1. Connect & Navigation Overview
![KMon Connect Screen](docs/screenshots/01-connect.png)

### 2. Admin Dashboard & Live Throughput
![KMon Admin Dashboard](docs/screenshots/02-admin-dashboard.png)

### 3. Topics & Partition Details
![KMon Topics and Partitions](docs/screenshots/03-topics-partitions.png)

### 4. JSON Message Viewer (Grouped View)
![KMon Message Viewer](docs/screenshots/04-message-viewer.png)

### 5. Consumer Groups, Lag & ETA
![KMon Consumer Groups Lag](docs/screenshots/05-consumer-groups-lag.png)

### 6. Configuration & Confirmation Modal
![KMon Configuration Modal](docs/screenshots/06-configuration-modal.png)

### 7. Multi-Cluster Switcher (`w` / `Ctrl+K`)
![KMon Multi-Cluster Switcher](docs/screenshots/07-multi-cluster-switcher.png)

### 8. Consumer Group Diagnosis & Fix Suggestions
![KMon Consumer Group Diagnosis](docs/screenshots/08-group-diagnosis.png)

---

## ⌨️ Quick Shortcuts

| Context | Key | Action |
| :--- | :--- | :--- |
| **Navigation** | `↑` / `↓` | Move up/down |
| | `Enter` / `→` | Open / select |
| | `←` / `Esc` | Go back / cancel prompt |
| | `Tab` | Switch between Menu and Right Panel |
| | `w` / `Ctrl+K` | Open Multi-Cluster Switcher Modal |
| | `1` – `9` | Jump to a menu section |
| | `0` / `q` | Exit KMon (with confirmation) |
| **Message Viewer** | `Enter` | Scroll inside JSON detail (`Esc` to exit scroll) |
| | `[` / `]` | Quick-scroll JSON detail |
| | `o` / `c` | Sort Asc/Desc / Change sort column |
| | `f` / `p` / `g` | Filter / Partition / Go to offset |
| | `j` / `v` | Toggle JSON style / Toggle layout |
| | `t` / `r` / `s` | Live Tail / Refresh / Send message |

---

## 🛠️ Troubleshooting

- **Cannot connect to broker**: Check that your Kafka broker is running and reachable on the host/port you entered (e.g., `localhost:9092`), and verify SSL/SASL settings if your cluster requires authentication.
- **Text looks too small**: KMon runs inside your terminal emulator — use **`Ctrl` + `+`** (or **`Ctrl` + `Shift` + `+`**) to zoom in and **`Ctrl` + `-`** to zoom out.
- **Cancel any input prompt**: Press **`Esc`** at any time to cancel a bottom prompt or confirmation modal.
