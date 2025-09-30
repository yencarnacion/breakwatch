# breakwatch (Databento + Web UI) + News

**What it does**
- Streams Databento and raises an alert **immediately when any watched ticker prints a new Low‑Of‑Day (LOD) or High‑Of‑Day (HOD)**.
- Serves a small web UI (**port 8088 by default**) that plays a **configurable MP3** and lists alerts with **ET time**, **ticker**, **company**, and **price**.
- **NEW:** Each alert card shows the **latest 5 headlines** (Polygon + FMP, deduped). Click any headline to open it in a new tab.
- **NEW:** A **More news →** link opens a full page (`/news`) showing headlines for the **alert day + prior trading day**.

---

## Quick start

1. `cp env.example .env` and set:
   - `DATABENTO_API_KEY` (required for streaming)
   - `POLYGON_API_KEY` (recommended for news)
   - `FMP_API_KEY` (optional top‑up for news)
2. Put a sound at `web/sounds/hey.mp3` or change `sound_file` in `watchlist.yaml`.
3. `go mod tidy`
4. **Live**:  
   ```bash
   go run .
