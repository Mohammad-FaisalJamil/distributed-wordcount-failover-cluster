import sys
import socket
from collections import Counter
from flask import Flask, request, jsonify
import re

app = Flask(__name__)

worker_name   = sys.argv[1] if len(sys.argv) > 1 else "worker_unknown"
stored_result = {}   # holds the word count after MAP phase

# ─────────────────────────────────────────────
#  HEALTH CHECK
# ─────────────────────────────────────────────
@app.route("/health", methods=["GET"])
def health():
    return jsonify({"status": "alive", "worker": worker_name}), 200


# ─────────────────────────────────────────────
#  MAP PHASE  —  receive chunk, run word count
# ─────────────────────────────────────────────
@app.route("/receive_chunk", methods=["POST"])
def receive_chunk():
    global stored_result

    data       = request.get_json()
    chunk_id   = data.get("chunk_id")
    chunk_data = data.get("chunk_data", "")

    print(f"\n[{worker_name.upper()}] 📥 Chunk #{chunk_id} received")
    print(f"[{worker_name.upper()}] ✂️  Running MAP (word count)...")

    # ── MAP: tokenise and count every word ──
    words       = re.findall(r"[a-zA-Z]+", chunk_data.lower())
    word_counts = dict(Counter(words))

    stored_result = {
        "chunk_id"   : chunk_id,
        "word_counts": word_counts,
        "total_words": len(words),
        "unique_words": len(word_counts),
    }

    # top-5 preview in the log
    top5 = sorted(word_counts.items(), key=lambda x: x[1], reverse=True)[:5]
    print(f"[{worker_name.upper()}] ✅ MAP complete")
    print(f"[{worker_name.upper()}]    Total words  : {len(words)}")
    print(f"[{worker_name.upper()}]    Unique words : {len(word_counts)}")
    print(f"[{worker_name.upper()}]    Top-5        : {top5}")

    return jsonify({
        "status"     : "mapped",
        "worker"     : worker_name,
        "chunk_id"   : chunk_id,
        "total_words": len(words),
    }), 200


# ─────────────────────────────────────────────
#  REDUCE PHASE  —  master asks for results
# ─────────────────────────────────────────────
@app.route("/get_result", methods=["GET"])
def get_result():
    if not stored_result:
        return jsonify({"status": "no_data", "worker": worker_name}), 404

    print(f"[{worker_name.upper()}] 📤 Sending MAP result to Master (REDUCE phase)")
    return jsonify({
        "status" : "ok",
        "worker" : worker_name,
        **stored_result
    }), 200


# ─────────────────────────────────────────────
if __name__ == "__main__":
    hostname = socket.gethostname()
    ip       = socket.gethostbyname(hostname)
    print(f"\n[{worker_name.upper()}] 🚀 Worker starting | {hostname} | {ip} | port 5000\n")
    app.run(host="0.0.0.0", port=5000, debug=False)