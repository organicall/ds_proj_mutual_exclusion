import re
import matplotlib.pyplot as plt
from matplotlib.animation import FuncAnimation

# --- Step 1: Read and parse the log ---
with open("protocol.log") as f:
    lines = f.readlines()

event_pattern = re.compile(r"\[P(\d+) @ ([\d.]+)s\] (.*)")
events = []

for line in lines:
    match = event_pattern.match(line.strip())
    if not match:
        continue
    pid, time, msg = match.groups()
    pid = int(pid)
    time = float(time)
    events.append((time, pid, msg))

events.sort(key=lambda x: x[0])  # sort by time

# --- Step 2: Simulation state tracking ---
processes = sorted(set(pid for _, pid, _ in events))
num_procs = len(processes)

current_token_holder = None
current_session = None
in_cs = {pid: False for pid in processes}

# --- Step 3: Set up the figure ---
fig, ax = plt.subplots(figsize=(8, 4))
bars = ax.bar(range(num_procs), [0]*num_procs, color="lightgray")
ax.set_xticks(range(num_procs))
ax.set_xticklabels([f"P{p}" for p in processes])
ax.set_ylim(0, 1)
token_text = ax.text(0.5, 1.05, "Token holder: None", ha="center", transform=ax.transAxes)
session_text = ax.text(0.5, 1.12, "Session: None", ha="center", transform=ax.transAxes)
ax.set_title("MPI Mutual Exclusion Visualization (Token Passing)")

# --- Step 4: Animation update function ---
def update(frame):
    global current_token_holder, current_session

    time, pid, msg = events[frame]
    changed = False

    # Token transfer events
    if "Got the token!" in msg:
        current_token_holder = pid
        session_match = re.search(r"SESSION (\d+)", msg)
        if session_match:
            current_session = int(session_match.group(1))
        changed = True
    elif "Passing token to P" in msg:
        m = re.search(r"P(\d+)", msg)
        if m:
            current_token_holder = int(m.group(1))
        changed = True
    elif "Declaring SESSION" in msg:
        session_match = re.search(r"SESSION (\d+)", msg)
        if session_match:
            current_session = int(session_match.group(1))
        changed = True
    elif "ENTERED CS" in msg:
        in_cs[pid] = True
        changed = True
    elif "EXITED CS" in msg:
        in_cs[pid] = False
        changed = True

    # Update visuals
    if changed:
        for i, p in enumerate(processes):
            if in_cs[p]:
                bars[i].set_color("limegreen")  # In CS
            else:
                bars[i].set_color("lightgray")

            if p == current_token_holder:
                bars[i].set_edgecolor("gold")
                bars[i].set_linewidth(3)
            else:
                bars[i].set_edgecolor("black")
                bars[i].set_linewidth(1)

        token_text.set_text(f"Token holder: P{current_token_holder if current_token_holder is not None else '-'}")
        session_text.set_text(f"Session: {current_session if current_session else '-'}")

    return bars, token_text, session_text

# --- Step 5: Animate ---
ani = FuncAnimation(fig, update, frames=len(events), interval=200, repeat=False)
plt.tight_layout()
plt.show()
