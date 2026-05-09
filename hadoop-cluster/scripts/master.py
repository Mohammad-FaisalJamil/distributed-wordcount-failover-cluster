import os, sys, time, socket, requests
from collections import Counter

# ── CONFIG ────────────────────────────────────────────────────────────────
DATA_FILE    = "/data/data.csv"
WORKERS      = {
    "worker1": "http://worker1:5000",
    "worker2": "http://worker2:5000",
    "worker3": "http://worker3:5000",
}
WORKER_NAMES = list(WORKERS.keys())   # fixed order for ring: [w1, w2, w3]
RETRY_LIMIT  = 10
RETRY_DELAY  = 3
# ──────────────────────────────────────────────────────────────────────────


def banner(title):
    print("\n" + "═" * 58)
    print(f"  {title}")
    print("═" * 58)


# ── PHASE 0: health check ─────────────────────────────────────────────────
def check_worker_health():
    banner("PHASE 0 — HEALTH CHECK  (Circular Failover Enabled)")
    alive = {}
    dead  = {}

    for name, url in WORKERS.items():
        success = False
        for attempt in range(1, RETRY_LIMIT + 1):
            try:
                r = requests.get(f"{url}/health", timeout=3)
                if r.status_code == 200:
                    alive[name] = url
                    print(f"  ✅  {name} is UP   ({url})")
                    success = True
                    break
            except requests.exceptions.ConnectionError:
                pass
            print(f"  ⏳  {name} attempt {attempt}/{RETRY_LIMIT} — retrying in {RETRY_DELAY}s...")
            time.sleep(RETRY_DELAY)

        if not success:
            dead[name] = url
            print(f"  ❌  {name} is DOWN")

    if not alive:
        print("\n  💀  ALL workers are down. Cannot proceed.")
        sys.exit(1)

    print(f"\n  🟢  Alive : {list(alive.keys())}")
    print(f"  🔴  Dead  : {list(dead.keys()) if dead else 'None'}")
    return alive, dead


# ── PHASE 1: read + split ─────────────────────────────────────────────────
def read_and_split(filepath, num_chunks):
    banner("PHASE 1 — READ & SPLIT FILE")
    if not os.path.exists(filepath):
        print(f"  ❌ File not found: {filepath}")
        sys.exit(1)

    with open(filepath, "r", encoding="utf-8", errors="replace") as f:
        lines = f.readlines()

    header    = lines[0]
    data_rows = lines[1:]
    total     = len(data_rows)
    size      = total // num_chunks
    remainder = total  % num_chunks

    print(f"  📂  File         : {filepath}")
    print(f"  📊  Total rows   : {total}")
    print(f"  ✂️   Chunks       : {num_chunks}  (~{size} rows each)")

    chunks, start = [], 0
    for i in range(num_chunks):
        end = start + size + (remainder if i == num_chunks - 1 else 0)
        chunks.append(data_rows[start:end])
        start = end

    return header, chunks


# ── HELPER: send one chunk to one worker ──────────────────────────────────
def send_chunk(worker_name, worker_url, chunk_id, header, chunk_lines):
    payload = header + "".join(chunk_lines)
    try:
        r = requests.post(
            f"{worker_url}/receive_chunk",
            json={"chunk_id": chunk_id, "chunk_data": payload},
            timeout=30
        )
        result = r.json()
        print(f"  ✅  {worker_name} accepted chunk #{chunk_id}"
              f"  ({result['total_words']:,} words mapped)")
        return True
    except Exception as e:
        print(f"  ❌  {worker_name} FAILED — {e}")
        return False


# ── PHASE 2: circular failover distributor ───────────────────────────────
def distribute_with_circular_failover(header, chunks, alive, dead):
    banner("PHASE 2 — MAP  (Circular Failover Distribution)")

    # Print the ring so it's clear in the logs
    ring_display = " → ".join(WORKER_NAMES) + " → (back to worker1)"
    print(f"  🔁  Failover ring : {ring_display}\n")

    chunk_assignment = {}   # chunk_id → worker_name that handled it

    for i, chunk_lines in enumerate(chunks):
        chunk_id      = i + 1
        original_name = WORKER_NAMES[i]

        print(f"  📦  Chunk #{chunk_id}  |  original owner → {original_name}"
              f"  |  {len(chunk_lines)} rows")

        # Build the priority list for this chunk:
        # start at the original worker, go around the ring
        ring_order = []
        start_idx  = WORKER_NAMES.index(original_name)
        for offset in range(len(WORKER_NAMES)):
            candidate = WORKER_NAMES[(start_idx + offset) % len(WORKER_NAMES)]
            ring_order.append(candidate)

        # ring_order for chunk owned by worker2 → [worker2, worker3, worker1]
        print(f"         Failover order  : {' → '.join(ring_order)}")

        assigned = False
        for attempt_num, candidate in enumerate(ring_order):
            if candidate not in alive:
                reason = "DOWN"
                print(f"         ⛔  {candidate} is {reason} — skipping")
                continue

            if attempt_num == 0:
                print(f"         📤  Sending to {candidate} (primary)...")
            else:
                print(f"         🔄  Failing over to {candidate} (circular fallback #{attempt_num})...")

            ok = send_chunk(candidate, alive[candidate],
                            chunk_id, header, chunk_lines)
            if ok:
                chunk_assignment[chunk_id] = candidate
                assigned = True
                break

        if not assigned:
            print(f"         💀  Chunk #{chunk_id} LOST — no alive worker in ring!")
            chunk_assignment[chunk_id] = None

        print()   # blank line between chunks

    # ── Assignment summary table ──────────────────────────────────────────
    print("  " + "─" * 52)
    print(f"  {'Chunk':<8} {'Original Owner':<18} {'Handled By':<18} {'Note'}")
    print("  " + "─" * 52)
    for cid, handled_by in chunk_assignment.items():
        original = WORKER_NAMES[cid - 1]
        if handled_by is None:
            note = "💀 LOST"
            handled_by_str = "NONE"
        elif handled_by != original:
            note = f"🔄 failed over from {original}"
            handled_by_str = handled_by
        else:
            note = "✅ normal"
            handled_by_str = handled_by
        print(f"  #{cid:<7} {original:<18} {handled_by_str:<18} {note}")
    print("  " + "─" * 52)

    return chunk_assignment


# ── PHASE 3: reduce ────────────────────────────────────────────────────────
def reduce_results(alive):
    banner("PHASE 3 — REDUCE  (collect results from alive workers)")
    global_counts = Counter()
    total_words   = 0

    for name, url in alive.items():
        try:
            r    = requests.get(f"{url}/get_result", timeout=10)
            data = r.json()

            if data.get("status") == "no_data":
                print(f"  ⚠️   {name} has no data")
                continue

            global_counts += Counter(data["word_counts"])
            total_words   += data["total_words"]

            print(f"\n  📥  {name}")
            print(f"       Words in chunk  : {data['total_words']:>8,}")
            print(f"       Unique in chunk : {data['unique_words']:>8,}")

        except Exception as e:
            print(f"  ❌  Could not reach {name}: {e}")

    return global_counts, total_words


# ── DISPLAY FINAL ──────────────────────────────────────────────────────────
def display_final(global_counts, total_words, alive, dead):
    banner("FINAL REDUCED RESULT")
    print(f"  📊  Total words processed         : {total_words:,}")
    print(f"  📚  Total unique words (global)   : {len(global_counts):,}")
    print(f"  🟢  Workers that contributed      : {list(alive.keys())}")
    if dead:
        print(f"  🔴  Workers that were DOWN        : {list(dead.keys())}")

    top20 = global_counts.most_common(20)
    print(f"\n  🏆  Top 20 most frequent words:")
    print(f"  {'Rank':<6} {'Word':<20} {'Count':>8}")
    print(f"  {'─'*6} {'─'*20} {'─'*8}")
    for rank, (word, count) in enumerate(top20, 1):
        bar = "█" * min(count // 500, 30)
        print(f"  {rank:<6} {word:<20} {count:>8,}  {bar}")

    banner("CLUSTER JOB COMPLETE ✅")
    print("  Master node staying alive...\n")


# ── MAIN ──────────────────────────────────────────────────────────────────
def main():
    hostname = socket.gethostname()
    ip       = socket.gethostbyname(hostname)
    banner(f"HADOOP-LIKE MASTER NODE  |  {hostname}  |  {ip}")

    alive, dead            = check_worker_health()
    header, chunks         = read_and_split(DATA_FILE, num_chunks=len(WORKERS))
    chunk_assignment       = distribute_with_circular_failover(header, chunks, alive, dead)

    print("\n  ⏳  Waiting 3s for workers to finish mapping...")
    time.sleep(3)

    global_counts, total_words = reduce_results(alive)
    display_final(global_counts, total_words, alive, dead)

    while True:
        time.sleep(60)


if __name__ == "__main__":
    main()